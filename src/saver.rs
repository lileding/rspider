use crate::actor::{Actor, ActorSystem, Message};
use crate::config::Config;
use crate::error::{Error, Result};
use crate::linkdb::LinkDb;
use crate::pagedb::PageDb;
use async_trait::async_trait;
use regex::Regex;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, error};

#[derive(Debug, Clone)]
pub struct Link {
    pub url: String,
    pub discovered_at: i64,  // Unix timestamp
    pub last_crawled: Option<i64>,  // Unix timestamp when last crawled
}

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

    pub fn is_valid_link(&self, url: &str) -> bool {
        // First check deny patterns
        for deny in &self.deny_patterns {
            if deny.is_match(url) {
                return false;
            }
        }

        // If no allow patterns, accept everything not denied
        if self.allow_patterns.is_empty() {
            return true;
        }

        // Check allow patterns
        for allow in &self.allow_patterns {
            if allow.is_match(url) {
                return true;
            }
        }

        false
    }
}

pub struct Saver {
    actor_system: Arc<ActorSystem>,
    config: Config,
    link_db: Arc<LinkDb>,
    page_db: Arc<PageDb>,
    link_filter: LinkFilter,
}

impl Saver {
    pub fn new(actor_system: Arc<ActorSystem>, config: Config) -> Result<Self> {
        let link_db = Arc::new(LinkDb::new(&config.save_path)?);
        let page_db = Arc::new(PageDb::new(&config.save_path)?);
        let link_filter = LinkFilter::new(config.link.allow.clone(), config.link.deny.clone())?;
        
        Ok(Self { 
            actor_system, 
            config,
            link_db, 
            page_db, 
            link_filter 
        })
    }

    async fn handle_link(&self, url: &str) -> Result<()> {
        // Handle forced injection of links (like seed URLs)
        let now = chrono::Utc::now().timestamp();
        let link = Link {
            url: url.to_string(),
            discovered_at: now,
            last_crawled: None,
        };
        self.link_db.save_link(&link).await?;
        debug!("Saved injected link: {}", url);
        Ok(())
    }
    
    async fn handle_page(&self, page_data: &crate::pagedb::PageData) -> Result<()> {
        // Update last_crawled in LinkDb for this URL
        let link = Link {
            url: page_data.url.clone(),
            discovered_at: page_data.last_crawled,  // This will be ignored in save_link if URL already exists
            last_crawled: Some(page_data.last_crawled),
        };
        self.link_db.save_link(&link).await?;
        
        // Save extracted links to LinkDb (from extractor)
        if !page_data.links.is_empty() {
            let now = chrono::Utc::now().timestamp();
            let new_links: Vec<Link> = page_data.links.iter().map(|url| {
                Link {
                    url: url.clone(),
                    discovered_at: now,
                    last_crawled: None,
                }
            }).collect();
            self.link_db.save_links(new_links).await?;
            debug!("Saved {} new links from {}", page_data.links.len(), page_data.url);
        }
        
        // Save or update the page
        self.page_db.save_or_update_page(page_data).await?;
        
        Ok(())
    }
}

#[async_trait]
impl Actor for Saver {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        loop {
            match rx.recv().await {
                Some(Message::Stop) => {
                    debug!("Saver received stop signal");
                    break;
                }
                Some(Message::Link(url)) => {
                    debug!("Handling link injection: {}", url);
                    if let Err(e) = self.handle_link(&url).await {
                        error!("Failed to handle link: {}", e);
                    }
                }
                Some(Message::Page(page_data)) => {
                    debug!("Handling page for {} (HTTP {})", page_data.url, page_data.http_code);
                    if let Err(e) = self.handle_page(&page_data).await {
                        error!("Failed to handle page for {}: {}", page_data.url, e);
                    }
                }
                None => break,
            }
        }
    }

    fn name(&self) -> &str {
        "Saver"
    }
}
