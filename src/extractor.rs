use actix::prelude::*;
use crate::config::Config;
use crate::error::{Error, Result};
use crate::messages::{PageContent, PageStruct};
use regex::Regex;
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tracing::{debug, error, info};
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

    // Extract structured data - returns HashMap<String, String> with JSON serialized values
    fn extract_structured_data(document: &Html, url: &str, patterns: &[ExtractorPattern]) -> HashMap<String, String> {
        let mut fields = HashMap::new();

        for pattern in patterns {
            if pattern.url_pattern.is_match(url) {
                debug!("URL {} matches pattern, extracting data", url);

                for rule in &pattern.rules {
                    if let Ok(values) = Self::extract_by_css_selector(document, &rule.selector, &rule.content) {
                        if !values.is_empty() {
                            // Serialize values to JSON string
                            if let Ok(json_value) = serde_json::to_string(&values) {
                                fields.insert(rule.name.clone(), json_value);
                            }
                        }
                    }
                }
                break;
            }
        }

        fields
    }

    // This is now a static method.
    fn extract_by_css_selector(document: &Html, css_selector: &str, content_type: &str) -> Result<Vec<String>> {
        let selector = Selector::parse(css_selector).map_err(|e| Error::Parse(e.to_string()))?;

        let mut values = Vec::new();
        for element in document.select(&selector) {
            let value = match content_type {
                "html" => element.html(),
                _ => element.text().collect::<String>(),
            };

            if !value.trim().is_empty() {
                values.push(value.trim().to_string());
            }
        }

        Ok(values)
    }

    // This is now a static method.
    fn extract_links(document: &Html, base_url: &str) -> Vec<String> {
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

    // This is now a static method.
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

impl Handler<PageContent> for Extractor {
    type Result = ResponseFuture<()>;

    fn handle(&mut self, msg: PageContent, _ctx: &mut Self::Context) -> Self::Result {
        let saver = self.saver.clone();
        let patterns = self.patterns.clone();

        Box::pin(async move {
            // Only extract from valid pages with content
            info!("Extracting {}", msg.url);
            let document = Html::parse_document(&msg.content);

            let fields = Self::extract_structured_data(&document, &msg.url, &patterns);
            let links = Self::extract_links(&document, &msg.url);
            debug!("Extracted {} links and {} fields from {}", links.len(), fields.len(), msg.url);

            // Create PageStruct message
            let page_struct = PageStruct {
                url: msg.url.clone(),
                links,
                fields,
            };

            // Send to saver
            if let Err(e) = saver.send(page_struct).await {
                error!("Failed to send page struct to saver: {}", e);
            }
        })
    }
}
