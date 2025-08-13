use crate::actor::{Actor, ActorHandle, Message};
use crate::error::{Error, Result};
use crate::saver::LinkDb;
use async_trait::async_trait;
use regex::Regex;
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tokio::time::{interval, Duration};
use tracing::{debug, info};
use url::Url;

pub struct LinkFilter {
    allow_patterns: Vec<Regex>,
    deny_patterns: Vec<Regex>,
}

impl LinkFilter {
    pub fn new(allow: Vec<String>, deny: Vec<String>) -> Result<Self> {
        let allow_patterns = allow
            .into_iter()
            .map(|p| Regex::new(&p).map_err(|e| Error::Parse(e.to_string())))
            .collect::<Result<Vec<_>>>()?;

        let deny_patterns = deny
            .into_iter()
            .map(|p| Regex::new(&p).map_err(|e| Error::Parse(e.to_string())))
            .collect::<Result<Vec<_>>>()?;

        Ok(Self {
            allow_patterns,
            deny_patterns,
        })
    }

    pub fn should_crawl(&self, url: &str) -> bool {
        for deny in &self.deny_patterns {
            if deny.is_match(url) {
                return false;
            }
        }

        if self.allow_patterns.is_empty() {
            return true;
        }

        for allow in &self.allow_patterns {
            if allow.is_match(url) {
                return true;
            }
        }

        false
    }
}

pub struct Linker {
    link_db: Arc<LinkDb>,
    filter: LinkFilter,
    visited: Arc<RwLock<HashSet<String>>>,
    crawler: ActorHandle,
    interval_secs: u64,
}

impl Linker {
    pub fn new(link_db: Arc<LinkDb>, filter: LinkFilter, crawler: ActorHandle, interval_secs: u64) -> Self {
        Self {
            link_db,
            filter,
            visited: Arc::new(RwLock::new(HashSet::new())),
            crawler,
            interval_secs,
        }
    }

    async fn select_urls(&self, limit: usize) -> Result<Vec<String>> {
        let all_links = self.link_db.get_all_links().await?;
        let visited = self.visited.read().await;
        
        let mut selected = Vec::new();
        for link in all_links {
            if visited.contains(&link) {
                continue;
            }
            
            if self.filter.should_crawl(&link) {
                selected.push(link);
                if selected.len() >= limit {
                    break;
                }
            }
        }
        
        debug!("Selected {} URLs for crawling", selected.len());
        Ok(selected)
    }

    async fn mark_visited(&self, urls: &[String]) {
        let mut visited = self.visited.write().await;
        for url in urls {
            visited.insert(url.clone());
        }
    }


    pub fn normalize_url(url: &str, base_url: Option<&str>) -> Result<String> {
        let parsed = if let Some(base) = base_url {
            let base = Url::parse(base)?;
            base.join(url)?
        } else {
            Url::parse(url)?
        };
        
        Ok(parsed.to_string())
    }
}

#[async_trait]
impl Actor for Linker {
    async fn run(&self, mut rx: mpsc::Receiver<Message>, _tx: mpsc::Sender<Message>) {
        let mut interval = interval(Duration::from_secs(self.interval_secs));
        
        loop {
            tokio::select! {
                Some(msg) = rx.recv() => {
                    match msg {
                        Message::Stop => {
                            debug!("Linker received stop signal");
                            break;
                        }
                        _ => {}
                    }
                }
                _ = interval.tick() => {
                    match self.select_urls(10).await {
                        Ok(urls) if !urls.is_empty() => {
                            info!("Linker selected {} URLs", urls.len());
                            self.mark_visited(&urls).await;
                            if let Err(e) = self.crawler.send(Message::Links(urls)).await {
                                tracing::error!("Failed to send links to crawler: {}", e);
                            }
                        }
                        Ok(_) => {
                            debug!("No new URLs to crawl");
                        }
                        Err(e) => {
                            tracing::error!("Error selecting URLs: {}", e);
                        }
                    }
                }
            }
        }
    }

    fn name(&self) -> &str {
        "Linker"
    }
}