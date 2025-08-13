use crate::actor::{Actor, ActorHandle, Message};
use crate::error::{Error, Result};
use crate::linker::Linker;
use async_trait::async_trait;
use regex::Regex;
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tracing::debug;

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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExtractedData {
    pub url: String,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub data: HashMap<String, Vec<String>>,
}

impl Extractor {
    pub fn new(patterns: Vec<ExtractorPattern>, saver: ActorHandle) -> Self {
        Self { 
            patterns,
            saver,
        }
    }

    pub fn extract_links(&self, html: &str, base_url: &str) -> Result<Vec<String>> {
        let document = Html::parse_document(html);
        let selector = Selector::parse("a[href]").map_err(|e| Error::Parse(e.to_string()))?;
        
        let mut links = Vec::new();
        for element in document.select(&selector) {
            if let Some(href) = element.value().attr("href") {
                if let Ok(normalized) = Linker::normalize_url(href, Some(base_url)) {
                    links.push(normalized);
                }
            }
        }
        
        debug!("Extracted {} links from {}", links.len(), base_url);
        Ok(links)
    }

    pub fn extract_structured_data(&self, html: &str, url: &str) -> Result<ExtractedData> {
        let mut data = HashMap::new();
        
        for pattern in &self.patterns {
            if pattern.url_pattern.is_match(url) {
                debug!("URL {} matches pattern, extracting data", url);
                let document = Html::parse_document(html);
                
                for rule in &pattern.rules {
                    let values = self.extract_by_xpath(&document, &rule.xpath)?;
                    if !values.is_empty() {
                        data.insert(rule.name.clone(), values);
                    }
                }
                break;
            }
        }
        
        Ok(ExtractedData {
            url: url.to_string(),
            timestamp: chrono::Utc::now(),
            data,
        })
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
    async fn run(&self, mut rx: mpsc::Receiver<Message>, _tx: mpsc::Sender<Message>) {
        loop {
            match rx.recv().await {
                Some(Message::Stop) => {
                    debug!("Extractor received stop signal");
                    break;
                }
                Some(Message::WebPage { url, content }) => {
                    debug!("Extracting data from {}", url);
                    
                    if let Ok(links) = self.extract_links(&content, &url) {
                        let data = self.extract_structured_data(&content, &url).ok();
                        
                        if let Err(e) = self.saver.send(Message::ExtractedContent {
                            url: url.clone(),
                            content,
                            links,
                            data,
                        }).await {
                            tracing::error!("Failed to send message to saver: {}", e);
                        }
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