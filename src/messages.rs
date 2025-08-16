use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Message to crawl a single URL
#[derive(Message, Clone, Debug)]
#[rtype(result = "()")]
pub struct CrawlUrl(pub String);

/// Page view data - raw crawled content
#[derive(Message, Clone, Debug, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct PageView {
    pub url: String,
    pub last_crawled: i64,
    pub last_updated: Option<i64>,
    pub http_code: u16,
    pub content: Option<String>,
}

impl PageView {
    pub fn is_valid_page(&self) -> bool {
        self.http_code >= 200 && self.http_code < 400 && self.content.is_some()
    }
}

/// Page structure data - extracted links and fields
#[derive(Message, Clone, Debug, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct PageStruct {
    pub url: String,
    pub links: Vec<String>,
    pub fields: HashMap<String, String>,
}

/// Complete page data - combination of PageView and PageStruct
#[derive(Message, Clone, Debug, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct PageContent {
    pub url: String,
    pub last_crawled: i64,
    pub last_updated: Option<i64>,
    pub http_code: u16,
    pub content: String,
    pub fields: HashMap<String, String>,
}

/// Inject a link into the system (for seed URLs)
#[derive(Message, Clone, Debug)]
#[rtype(result = "()")]
pub struct InjectLink(pub String);

/// Request to select and process uncrawled links
#[derive(Message)]
#[rtype(result = "()")]
pub struct SelectLinks;

/// Request to select pages needing extraction
#[derive(Message)]
#[rtype(result = "()")]
pub struct SelectPages;

/// Request to select pages matching a regex pattern for extraction
#[derive(Message)]
#[rtype(result = "()")]
pub struct SelectPagesMatching(pub String);

/// Stop message for graceful shutdown
#[derive(Message)]
#[rtype(result = "()")]
pub struct Stop;
