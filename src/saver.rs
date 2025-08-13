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

    async fn handle_links(&self, links: Vec<crate::actor::Link>) -> Result<()> {
        self.link_db.save_links(links).await?;
        Ok(())
    }
    
    async fn handle_content(&self, page_data: &crate::pagedb::PageData) -> Result<()> {
        // Update last_crawled in LinkDb
        let link = crate::actor::Link {
            url: page_data.url.clone(),
            discovered_at: page_data.last_crawled,  // This will be ignored in save_link if URL already exists
            last_crawled: Some(page_data.last_crawled),
        };
        self.link_db.save_link(&link).await?;
        
        // Save or update the page
        self.page_db.save_or_update_page(page_data).await?;
        
        // Only extract links from successful pages
        if page_data.http_code >= 200 && page_data.http_code < 400 {
            // If this is new content (not just extracted fields), extract and save links
            if page_data.last_updated.is_none() || page_data.last_updated == Some(page_data.last_crawled) {
                let links = self.extract_links(&page_data.content, &page_data.url)?;
                let now = chrono::Utc::now().timestamp();
                let link_structs: Vec<crate::actor::Link> = links.into_iter().map(|url| {
                    crate::actor::Link {
                        url,
                        discovered_at: now,
                        last_crawled: None,
                    }
                }).collect();
                self.link_db.save_links(link_structs).await?;
            }
        }
        
        Ok(())
    }
    
    fn extract_links(&self, html: &str, base_url: &str) -> Result<Vec<String>> {
        use scraper::{Html, Selector};
        
        let document = Html::parse_document(html);
        let selector = Selector::parse("a[href]").map_err(|e| Error::Parse(e.to_string()))?;
        
        let mut links = Vec::new();
        for element in document.select(&selector) {
            if let Some(href) = element.value().attr("href") {
                if let Ok(normalized) = Self::normalize_url(href, Some(base_url)) {
                    // Only add links that pass the filter
                    if self.link_filter.is_valid_link(&normalized) {
                        links.push(normalized);
                    }
                }
            }
        }
        
        debug!("Extracted {} valid links from {}", links.len(), base_url);
        Ok(links)
    }
    
    fn normalize_url(url: &str, base_url: Option<&str>) -> Result<String> {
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
impl Actor for Saver {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        loop {
            match rx.recv().await {
                Some(Message::Stop) => {
                    debug!("Saver received stop signal");
                    break;
                }
                Some(Message::Links(links)) => {
                    debug!("Handling {} links", links.len());
                    if let Err(e) = self.handle_links(links).await {
                        error!("Failed to handle links: {}", e);
                    }
                }
                Some(Message::Content(page_data)) => {
                    debug!("Handling content for {} (HTTP {})", page_data.url, page_data.http_code);
                    if let Err(e) = self.handle_content(&page_data).await {
                        error!("Failed to handle content for {}: {}", page_data.url, e);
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