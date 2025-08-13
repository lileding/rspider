use crate::actor::{Actor, Message};
use crate::error::{Error, Result};
use crate::linker::Linker;
use crate::linkdb::LinkDb;
use crate::pagedb::PageDb;
use async_trait::async_trait;
use regex::Regex;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info, error};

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
    link_db: Arc<LinkDb>,
    page_db: Arc<PageDb>,
    link_filter: LinkFilter,
}

impl Saver {
    pub fn new(link_db: Arc<LinkDb>, page_db: Arc<PageDb>, link_filter: LinkFilter) -> Self {
        Self { link_db, page_db, link_filter }
    }

    async fn handle_links(&self, links: Vec<crate::actor::Link>) -> Result<()> {
        self.link_db.save_links(links).await?;
        Ok(())
    }
    
    async fn handle_content(&self, url: &str, last_crawled: i64, last_updated: Option<i64>, content: &str, fields: HashMap<String, Vec<String>>) -> Result<()> {
        // Update last_crawled in LinkDb
        let link = crate::actor::Link {
            url: url.to_string(),
            discovered_at: last_crawled,  // This will be ignored in save_link if URL already exists
            last_crawled: Some(last_crawled),
        };
        self.link_db.save_link(&link).await?;
        
        // Save or update the page
        self.page_db.save_or_update_page(url, last_crawled, last_updated, content, fields).await?;
        
        // If this is new content (not just extracted fields), extract and save links
        if last_updated.is_none() || last_updated == Some(last_crawled) {
            let links = self.extract_links(content, url)?;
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
        
        Ok(())
    }
    
    fn extract_links(&self, html: &str, base_url: &str) -> Result<Vec<String>> {
        use scraper::{Html, Selector};
        
        let document = Html::parse_document(html);
        let selector = Selector::parse("a[href]").map_err(|e| Error::Parse(e.to_string()))?;
        
        let mut links = Vec::new();
        for element in document.select(&selector) {
            if let Some(href) = element.value().attr("href") {
                if let Ok(normalized) = Linker::normalize_url(href, Some(base_url)) {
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
                Some(Message::Content { url, last_crawled, last_updated, content, fields }) => {
                    debug!("Handling content for {}", url);
                    if let Err(e) = self.handle_content(&url, last_crawled, last_updated, &content, fields).await {
                        error!("Failed to handle content for {}: {}", url, e);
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