use crate::actor::{Actor, Message};
use crate::error::{Error, Result};
use crate::extractor::ExtractedData;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info};

#[derive(Debug, Serialize, Deserialize)]
pub struct PageData {
    pub url: String,
    pub content: String,
    pub timestamp: chrono::DateTime<chrono::Utc>,
    pub extracted_data: Option<ExtractedData>,
}

pub struct LinkDb {
    db: sled::Db,
}

impl LinkDb {
    pub fn new(path: &str) -> Result<Self> {
        let db = sled::open(format!("{}/linkdb", path))?;
        Ok(Self { db })
    }

    pub async fn save_link(&self, url: &str) -> Result<()> {
        let key = url.as_bytes();
        let timestamp = chrono::Utc::now().timestamp_millis().to_le_bytes();
        self.db.insert(key, &timestamp)?;
        debug!("Saved link: {}", url);
        Ok(())
    }

    pub async fn save_links(&self, urls: Vec<String>) -> Result<()> {
        for url in urls {
            self.save_link(&url).await?;
        }
        Ok(())
    }

    pub async fn get_all_links(&self) -> Result<Vec<String>> {
        let mut links = Vec::new();
        for item in self.db.iter() {
            let (key, _value) = item?;
            if let Ok(url) = String::from_utf8(key.to_vec()) {
                links.push(url);
            }
        }
        Ok(links)
    }

    pub async fn exists(&self, url: &str) -> Result<bool> {
        Ok(self.db.contains_key(url.as_bytes())?)
    }
}

pub struct PageDb {
    db: sled::Db,
}

impl PageDb {
    pub fn new(path: &str) -> Result<Self> {
        let db = sled::open(format!("{}/pagedb", path))?;
        Ok(Self { db })
    }

    fn url_to_key(url: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(url.as_bytes());
        hex::encode(hasher.finalize())
    }

    pub async fn save_page(&self, url: &str, content: &str, extracted_data: Option<ExtractedData>) -> Result<()> {
        let page_data = PageData {
            url: url.to_string(),
            content: content.to_string(),
            timestamp: chrono::Utc::now(),
            extracted_data,
        };

        let key = Self::url_to_key(url);
        let value = serde_json::to_vec(&page_data).map_err(|e| Error::Parse(e.to_string()))?;
        self.db.insert(key.as_bytes(), value)?;
        info!("Saved page: {}", url);
        Ok(())
    }

    pub async fn get_page(&self, url: &str) -> Result<Option<PageData>> {
        let key = Self::url_to_key(url);
        match self.db.get(key.as_bytes())? {
            Some(value) => {
                let page_data = serde_json::from_slice(&value)
                    .map_err(|e| Error::Parse(e.to_string()))?;
                Ok(Some(page_data))
            }
            None => Ok(None),
        }
    }

    pub async fn list_all_urls(&self) -> Result<Vec<String>> {
        let mut urls = Vec::new();
        for item in self.db.iter() {
            let (_key, value) = item?;
            if let Ok(page_data) = serde_json::from_slice::<PageData>(&value) {
                urls.push(page_data.url);
            }
        }
        Ok(urls)
    }
}

pub struct Saver {
    link_db: Arc<LinkDb>,
    page_db: Arc<PageDb>,
}

impl Saver {
    pub fn new(link_db: Arc<LinkDb>, page_db: Arc<PageDb>) -> Self {
        Self { link_db, page_db }
    }

    pub async fn save(&self, url: &str, content: &str, links: Vec<String>, extracted_data: Option<ExtractedData>) -> Result<()> {
        self.page_db.save_page(url, content, extracted_data).await?;
        self.link_db.save_links(links).await?;
        Ok(())
    }
}

#[async_trait]
impl Actor for Saver {
    async fn run(&self, mut rx: mpsc::Receiver<Message>, _tx: mpsc::Sender<Message>) {
        loop {
            match rx.recv().await {
                Some(Message::Stop) => {
                    debug!("Saver received stop signal");
                    break;
                }
                Some(Message::ExtractedContent { url, content, links, data }) => {
                    debug!("Saving data for {}", url);
                    if let Err(e) = self.save(&url, &content, links, data).await {
                        tracing::error!("Failed to save data for {}: {}", url, e);
                    }
                }
                Some(_) => {}
                None => break,
            }
        }
    }

    fn name(&self) -> &str {
        "Saver"
    }
}