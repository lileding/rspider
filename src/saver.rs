use actix::prelude::*;
use crate::config::Config;
use crate::error::{Error, Result};
use crate::linkdb::LinkDb;
use crate::messages::{InjectLink, PageData};
use crate::pagedb::PageDb;
use regex::Regex;
use std::sync::Arc;
use tracing::{debug, error, info};

#[derive(Debug, Clone)]
pub struct Link {
    pub url: String,
    pub discovered_at: i64,
    pub last_crawled: Option<i64>,
}

struct LinkFilter {
    allow_patterns: Vec<Regex>,
    deny_patterns: Vec<Regex>,
}

impl LinkFilter {
    fn new(allow: Vec<String>, deny: Vec<String>) -> Result<Self> {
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

    fn is_valid_link(&self, url: &str) -> bool {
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
    link_db: Arc<LinkDb>,
    page_db: Arc<PageDb>,
    link_filter: Arc<LinkFilter>,
}

impl Saver {
    pub fn new(config: Config) -> Result<Self> {
        let link_db = Arc::new(LinkDb::new(&config.save_path)?);
        let page_db = Arc::new(PageDb::new(&config.save_path)?);
        let link_filter = Arc::new(LinkFilter::new(config.link.allow, config.link.deny)?);
        
        Ok(Self {
            link_db,
            page_db,
            link_filter,
        })
    }
}

impl Actor for Saver {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        info!("Saver actor started");
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        info!("Saver actor stopped");
    }
}

// Handler for InjectLink messages (seed URLs)
impl Handler<InjectLink> for Saver {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: InjectLink, _ctx: &mut Self::Context) -> Self::Result {
        let link_db = self.link_db.clone();
        
        Box::pin(
            async move {
                info!("Injecting seed URL: {}", msg.0);
                let now = chrono::Utc::now().timestamp();
                let link = Link {
                    url: msg.0.clone(),
                    discovered_at: now,
                    last_crawled: None,
                };
                if let Err(e) = link_db.save_link(&link).await {
                    error!("Failed to save injected link {}: {}", msg.0, e);
                } else {
                    debug!("Saved injected link: {}", msg.0);
                }
            }
            .into_actor(self),
        )
    }
}

// Handler for PageData messages
impl Handler<PageData> for Saver {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: PageData, _ctx: &mut Self::Context) -> Self::Result {
        let link_db = self.link_db.clone();
        let page_db = self.page_db.clone();
        let link_filter = self.link_filter.clone();

        Box::pin(
            async move {
                info!("Saving page: {} (HTTP {})", msg.url, msg.http_code);
                
                // Update last_crawled in LinkDb
                let link = Link {
                    url: msg.url.clone(),
                    discovered_at: msg.last_crawled,
                    last_crawled: Some(msg.last_crawled),
                };
                if let Err(e) = link_db.save_link(&link).await {
                    error!("Failed to update link {}: {}", msg.url, e);
                }

                // Save extracted links
                if !msg.links.is_empty() {
                    let now = chrono::Utc::now().timestamp();
                    let new_links: Vec<Link> = msg.links
                        .iter()
                        .filter(|url| link_filter.is_valid_link(url))
                        .map(|url| Link {
                            url: url.clone(),
                            discovered_at: now,
                            last_crawled: None,
                        })
                        .collect();
                    
                    if !new_links.is_empty() {
                        if let Err(e) = link_db.save_links(new_links.clone()).await {
                            error!("Failed to save links from {}: {}", msg.url, e);
                        } else {
                            info!("Saved {} valid links (from {} total) from {}", 
                                new_links.len(), msg.links.len(), msg.url);
                        }
                    } else if msg.links.len() > 0 {
                        debug!("All {} links from {} were filtered out", msg.links.len(), msg.url);
                    }
                }

                // Convert message PageData to database PageData
                let db_page_data = crate::pagedb::PageData {
                    url: msg.url.clone(),
                    http_code: msg.http_code,
                    content: msg.content.clone(),
                    last_crawled: msg.last_crawled,
                    last_updated: msg.last_updated,
                    fields: msg.fields.clone(),
                    links: msg.links.clone(),
                };

                // Save page
                if let Err(e) = page_db.save_or_update_page(&db_page_data).await {
                    error!("Failed to save page {}: {}", msg.url, e);
                }
            }
            .into_actor(self),
        )
    }
}
