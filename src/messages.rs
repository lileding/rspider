use actix::prelude::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Message to crawl a single URL
#[derive(Message, Clone, Debug)]
#[rtype(result = "()")]
pub struct CrawlUrl(pub String);

/// Page data with content and extracted information
#[derive(Message, Clone, Debug, Serialize, Deserialize)]
#[rtype(result = "()")]
pub struct PageData {
    pub url: String,
    pub http_code: u16,
    pub content: String,
    pub last_crawled: i64,
    pub last_updated: Option<i64>,
    pub fields: HashMap<String, Vec<String>>,
    pub links: Vec<String>,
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