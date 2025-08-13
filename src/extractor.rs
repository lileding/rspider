use crate::actor::{Actor, ActorHandle, Message};
use crate::error::{Error, Result};
use crate::saver::PageDb;
use async_trait::async_trait;
use regex::Regex;
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use tokio::time::{interval, Duration};
use tracing::{debug, info, error};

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
    patterns: Vec<ExtractorPattern>,
    saver: ActorHandle,
    page_db: Arc<PageDb>,
    processed: Arc<RwLock<HashSet<String>>>,
    interval_secs: u64,
}

impl Extractor {
    pub fn new(patterns: Vec<ExtractorPattern>, saver: ActorHandle, page_db: Arc<PageDb>, interval_secs: u64) -> Self {
        Self { 
            patterns,
            saver,
            page_db,
            processed: Arc::new(RwLock::new(HashSet::new())),
            interval_secs,
        }
    }

    async fn process_unextracted_pages(&self) -> Result<()> {
        // Get all pages from database
        let all_urls = self.page_db.list_all_urls().await?;
        let processed = self.processed.read().await;
        
        for url in all_urls {
            if processed.contains(&url) {
                continue;
            }
            
            // Get page content
            if let Some(page_data) = self.page_db.get_page(&url).await? {
                // Check if already has extracted data (beyond just PAGE)
                let needs_extraction = page_data.fields.len() <= 1 && page_data.fields.contains_key("PAGE");
                
                if needs_extraction {
                    info!("Extracting data from {}", url);
                    
                    // Extract structured data based on patterns
                    let fields = self.extract_structured_data(&page_data.content, &url)?;
                    
                    // Send extracted data to saver
                    let msg = Message::Content {
                        url: url.clone(),
                        content: page_data.content,
                        fields,
                    };
                    
                    if let Err(e) = self.saver.send(msg).await {
                        error!("Failed to send extracted data to saver: {}", e);
                    }
                    
                    // Mark as processed
                    drop(processed);
                    self.processed.write().await.insert(url);
                    return Ok(());  // Process one at a time
                }
            }
        }
        
        Ok(())
    }

    fn extract_structured_data(&self, html: &str, url: &str) -> Result<HashMap<String, Vec<String>>> {
        let mut fields = HashMap::new();
        
        for pattern in &self.patterns {
            if pattern.url_pattern.is_match(url) {
                debug!("URL {} matches pattern, extracting data", url);
                let document = Html::parse_document(html);
                
                for rule in &pattern.rules {
                    let values = self.extract_by_xpath(&document, &rule.xpath)?;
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
}

#[async_trait]
impl Actor for Extractor {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        let mut extraction_interval = interval(Duration::from_secs(self.interval_secs));
        
        loop {
            tokio::select! {
                Some(msg) = rx.recv() => {
                    match msg {
                        Message::Stop => {
                            debug!("Extractor received stop signal");
                            break;
                        }
                        _ => {}
                    }
                }
                _ = extraction_interval.tick() => {
                    if let Err(e) = self.process_unextracted_pages().await {
                        error!("Error processing pages for extraction: {}", e);
                    }
                }
            }
        }
    }

    fn name(&self) -> &str {
        "Extractor"
    }
}