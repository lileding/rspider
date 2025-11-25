use actix::prelude::*;
use crate::config::Config;
use crate::error::{Error, Result};
use crate::linkdb::{self, LinkDb};
use crate::messages::{InjectLink, PageView, PageStruct};
use crate::pagedb::{self, PageDb};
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
    link_db: Arc<dyn LinkDb>,
    page_db: Arc<dyn PageDb>,
    link_filter: Arc<LinkFilter>,
}

impl Saver {
    pub fn new(config: Config) -> Result<Self> {
        let backend = &config.storage.backend;
        let link_db = linkdb::new(backend, &config.save_path)?;
        let page_db = pagedb::new(backend, &config.save_path)?;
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
    type Result = ResponseFuture<()>;

    fn handle(&mut self, msg: InjectLink, _ctx: &mut Self::Context) -> Self::Result {
        let link_db = self.link_db.clone();
        
        Box::pin(async move {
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
        })
    }
}

// Handler for PageView messages (from Crawler)
impl Handler<PageView> for Saver {
    type Result = ResponseFuture<()>;

    fn handle(&mut self, msg: PageView, _ctx: &mut Self::Context) -> Self::Result {
        let link_db = self.link_db.clone();
        let page_db = self.page_db.clone();

        Box::pin(async move {
            info!("Saving page view: {} (HTTP {})", msg.url, msg.http_code);

            // Update link's last_crawled timestamp
            let link = Link {
                url: msg.url.clone(),
                discovered_at: msg.last_crawled, // This will be ignored in save_link
                last_crawled: Some(msg.last_crawled),
            };
            if let Err(e) = link_db.save_link(&link).await {
                error!("Failed to update link {}: {}", msg.url, e);
            }

            // Save page view to database
            if let Err(e) = page_db.save_page_view(&msg).await {
                error!("Failed to save page view {}: {}", msg.url, e);
            }
        })
    }
}

// Handler for PageStruct messages (from Extractor)
impl Handler<PageStruct> for Saver {
    type Result = ResponseFuture<()>;

    fn handle(&mut self, msg: PageStruct, _ctx: &mut Self::Context) -> Self::Result {
        let link_db = self.link_db.clone();
        let page_db = self.page_db.clone();
        let link_filter = self.link_filter.clone();

        Box::pin(async move {
            info!("Saving page struct: {} ({} fields, {} links)", msg.url, msg.fields.len(), msg.links.len());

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
                    if let Err(e) = link_db.save_links(new_links).await {
                        error!("Failed to save links from {}: {}", msg.url, e);
                    }
                }
            }

            // Update page fields
            if let Err(e) = page_db.update_page_fields(&msg).await {
                error!("Failed to update fields for {}: {}", msg.url, e);
            }
        })
    }
}
