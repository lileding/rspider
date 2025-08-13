use crate::actor::{Actor, ActorHandle, Link, Message};
use crate::error::Result;
use crate::linkdb::LinkDb;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{debug, info};
use url::Url;

pub struct Linker {
    link_db: Arc<LinkDb>,
    crawler: ActorHandle,
    link_select_interval: u64,  // How often to select links (seconds)
    link_crawl_interval: u64,   // Cooldown period for re-crawling (seconds)
}

impl Linker {
    pub fn new(link_db: Arc<LinkDb>, crawler: ActorHandle, link_select_interval: u64, link_crawl_interval: u64) -> Self {
        Self {
            link_db,
            crawler,
            link_select_interval,
            link_crawl_interval,
        }
    }

    async fn select_links(&self, limit: usize) -> Result<Vec<Link>> {
        let urls = self.link_db.get_uncrawled_links(self.link_crawl_interval).await?;
        
        let mut selected = Vec::new();
        let now = chrono::Utc::now().timestamp();
        
        for url in urls.into_iter().take(limit) {
            // Create Link with updated last_crawled
            selected.push(Link {
                url: url.clone(),
                discovered_at: now,  // Will be ignored by LinkDb if already exists
                last_crawled: Some(now),
            });
            
            // Mark as crawled immediately to avoid duplicate selection
            if let Err(e) = self.link_db.save_link(&Link {
                url,
                discovered_at: now,
                last_crawled: Some(now),
            }).await {
                tracing::error!("Failed to mark link as crawled: {}", e);
            }
        }
        
        debug!("Selected {} links for crawling", selected.len());
        Ok(selected)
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
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        let mut interval = interval(Duration::from_secs(self.link_select_interval));
        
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
                    match self.select_links(10).await {
                        Ok(links) if !links.is_empty() => {
                            info!("Linker selected {} links", links.len());
                            if let Err(e) = self.crawler.send(Message::Links(links)).await {
                                tracing::error!("Failed to send links to crawler: {}", e);
                            }
                        }
                        Ok(_) => {
                            debug!("No links ready for crawling");
                        }
                        Err(e) => {
                            tracing::error!("Error selecting links: {}", e);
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