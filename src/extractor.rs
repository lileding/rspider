use crate::actor::{Actor, ActorSystem, Message};
use crate::config::Config;
use crate::error::{Error, Result};
use async_trait::async_trait;
use regex::Regex;
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info, error};
use url::Url;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct XPathRule {
    pub name: String,
    pub xpath: String,
}

#[derive(Debug, Clone)]
pub struct ExtractorPattern {
    pub url_pattern: Regex,
    pub rules: Vec<XPathRule>,
}

pub struct Extractor {
    actor_system: Arc<ActorSystem>,
    config: Config,
    patterns: Vec<ExtractorPattern>,
}

impl Extractor {
    pub fn new(actor_system: Arc<ActorSystem>, config: Config) -> Result<Self> {
        let patterns = config.to_extractor_patterns()?;
        Ok(Self { 
            actor_system,
            config,
            patterns,
        })
    }

    async fn extract_page(&self, page_data: &crate::pagedb::PageData) -> Result<()> {
        info!("Extracting {}", page_data.url);
        
        // Only extract from successful pages
        if page_data.http_code < 200 || page_data.http_code >= 400 {
            debug!("Skipping extraction for {} (HTTP {})", page_data.url, page_data.http_code);
            // Send as-is to saver
            if let Err(e) = self.actor_system.send("Saver", Message::Page(page_data.clone())).await {
                error!("Failed to send page to Saver: {}", e);
            }
            return Ok(());
        }
        
        // Extract data and links from HTML
        let (fields, links) = {
            // Parse HTML once
            let document = Html::parse_document(&page_data.content);
            
            // Extract structured data based on patterns
            let fields = self.extract_structured_data(&document, &page_data.url)?;
            
            // Extract links from the same parsed document
            let links = self.extract_links(&document, &page_data.url)?;
            
            (fields, links)
        };  // document is dropped here before await
        
        debug!("Extracted {} links from {}", links.len(), page_data.url);
        
        // Merge with existing fields
        let mut merged_fields = page_data.fields.clone();
        for (k, v) in fields {
            merged_fields.insert(k, v);
        }
        
        // Send extracted data to saver
        let now = chrono::Utc::now().timestamp();
        let updated_page_data = crate::pagedb::PageData {
            url: page_data.url.clone(),
            http_code: page_data.http_code,
            last_crawled: page_data.last_crawled,
            last_updated: Some(now),  // Fields and links extracted
            content: page_data.content.clone(),
            fields: merged_fields,
            links,  // Include extracted links
        };
        
        if let Err(e) = self.actor_system.send("Saver", Message::Page(updated_page_data)).await {
            error!("Failed to send extracted data to Saver: {}", e);
        }
        
        Ok(())
    }

    fn extract_structured_data(&self, document: &Html, url: &str) -> Result<HashMap<String, Vec<String>>> {
        let mut fields = HashMap::new();
        
        for pattern in &self.patterns {
            if pattern.url_pattern.is_match(url) {
                debug!("URL {} matches pattern, extracting data", url);
                
                for rule in &pattern.rules {
                    let values = self.extract_by_xpath(document, &rule.xpath)?;
                    if !values.is_empty() {
                        fields.insert(rule.name.clone(), values);
                    }
                }
                break;
            }
        }
        
        Ok(fields)
    }

    fn extract_by_xpath(&self, document: &Html, xpath: &str) -> Result<Vec<String>> {
        let selector = Selector::parse(xpath).map_err(|e| Error::Parse(e.to_string()))?;
        
        let mut values = Vec::new();
        for element in document.select(&selector) {
            let text = element.text().collect::<String>().trim().to_string();
            if !text.is_empty() {
                values.push(text);
            }
        }
        
        Ok(values)
    }
    
    fn extract_links(&self, document: &Html, base_url: &str) -> Result<Vec<String>> {
        let selector = Selector::parse("a[href]").map_err(|e| Error::Parse(e.to_string()))?;
        
        let mut links = Vec::new();
        for element in document.select(&selector) {
            if let Some(href) = element.value().attr("href") {
                if let Ok(normalized) = Self::normalize_url(href, Some(base_url)) {
                    // Filter links based on config
                    if self.is_valid_link(&normalized) {
                        links.push(normalized);
                    }
                }
            }
        }
        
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
    
    fn is_valid_link(&self, url: &str) -> bool {
        // Check deny patterns first
        for deny_pattern in &self.config.link.deny {
            if let Ok(re) = Regex::new(deny_pattern) {
                if re.is_match(url) {
                    return false;
                }
            }
        }
        
        // If no allow patterns, accept everything not denied
        if self.config.link.allow.is_empty() {
            return true;
        }
        
        // Check allow patterns
        for allow_pattern in &self.config.link.allow {
            if let Ok(re) = Regex::new(allow_pattern) {
                if re.is_match(url) {
                    return true;
                }
            }
        }
        
        false
    }
}

#[async_trait]
impl Actor for Extractor {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        loop {
            match rx.recv().await {
                Some(Message::Stop) => {
                    debug!("Extractor received stop signal");
                    break;
                }
                Some(Message::Page(page_data)) => {
                    debug!("Extracting content for {}", page_data.url);
                    if let Err(e) = self.extract_page(&page_data).await {
                        error!("Failed to extract page {}: {}", page_data.url, e);
                    }
                }
                Some(_) => {}
                None => break,
            }
        }
    }

    fn name(&self) -> &str {
        "Extractor"
    }
}
