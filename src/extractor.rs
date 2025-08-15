use actix::prelude::*;
use crate::config::Config;
use crate::error::{Error, Result};
use crate::messages::PageData;
use regex::Regex;
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tracing::{debug, info};
use url::Url;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CssRule {
    pub name: String,
    pub selector: String,
    #[serde(default = "default_content_type")]
    pub content: String,  // "text" or "html", defaults to "text"
}

fn default_content_type() -> String {
    "text".to_string()
}

#[derive(Debug, Clone)]
pub struct ExtractorPattern {
    pub url_pattern: Regex,
    pub rules: Vec<CssRule>,
}

pub struct Extractor {
    patterns: Vec<ExtractorPattern>,
    saver: Addr<crate::saver::Saver>,
}

impl Extractor {
    pub fn new(config: Config, saver: Addr<crate::saver::Saver>) -> Result<Self> {
        let patterns = config.to_extractor_patterns()?;
        Ok(Self {
            patterns,
            saver,
        })
    }

    fn extract_structured_data(&self, document: &Html, url: &str) -> HashMap<String, Vec<String>> {
        let mut fields = HashMap::new();

        for pattern in &self.patterns {
            if pattern.url_pattern.is_match(url) {
                debug!("URL {} matches pattern, extracting data", url);

                for rule in &pattern.rules {
                    if let Ok(values) = self.extract_by_css_selector(document, &rule.selector, &rule.content) {
                        if !values.is_empty() {
                            fields.insert(rule.name.clone(), values);
                        }
                    }
                }
                break;
            }
        }

        fields
    }

    fn extract_by_css_selector(&self, document: &Html, css_selector: &str, content_type: &str) -> Result<Vec<String>> {
        let selector = Selector::parse(css_selector).map_err(|e| Error::Parse(e.to_string()))?;

        let mut values = Vec::new();
        for element in document.select(&selector) {
            let value = match content_type {
                "html" => {
                    // Get the inner HTML content of the element
                    element.html()
                },
                _ => {
                    // Default to "text" - get just the text content
                    element.text().collect::<String>()
                }
            };
            
            if !value.trim().is_empty() {
                values.push(value.trim().to_string());
            }
        }

        Ok(values)
    }

    fn extract_links(&self, document: &Html, base_url: &str) -> Vec<String> {
        let mut links = Vec::new();
        
        if let Ok(selector) = Selector::parse("a[href]") {
            for element in document.select(&selector) {
                if let Some(href) = element.value().attr("href") {
                    if let Ok(normalized) = Self::normalize_url(href, Some(base_url)) {
                        links.push(normalized);
                    }
                }
            }
        }

        links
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

impl Actor for Extractor {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        info!("Extractor actor started");
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        info!("Extractor actor stopped");
    }
}

impl Handler<PageData> for Extractor {
    type Result = ();

    fn handle(&mut self, mut msg: PageData, _ctx: &mut Self::Context) -> Self::Result {
        info!("Extracting {}", msg.url);

        // Only extract from successful pages
        if msg.http_code < 200 || msg.http_code >= 400 {
            debug!("Skipping extraction for {} (HTTP {})", msg.url, msg.http_code);
            // Send as-is to saver
            self.saver.do_send(msg);
            return;
        }

        // Parse HTML once
        let document = Html::parse_document(&msg.content);

        // Extract structured data
        let fields = self.extract_structured_data(&document, &msg.url);

        // Extract links
        let links = self.extract_links(&document, &msg.url);
        debug!("Extracted {} links from {}", links.len(), msg.url);

        // Update message with extracted data
        for (k, v) in fields {
            msg.fields.insert(k, v);
        }
        msg.links = links;
        msg.last_updated = Some(chrono::Utc::now().timestamp());

        // Send to saver
        self.saver.do_send(msg);
    }
}
