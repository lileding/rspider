use crate::actor::{Actor, ActorHandle, Message};
use crate::error::Result;
use async_trait::async_trait;
use reqwest::Client;
use std::collections::HashMap;
use tokio::sync::mpsc;
use tracing::{debug, error, info};

pub struct Crawler {
    client: Client,
    saver: ActorHandle,
}

impl Crawler {
    pub fn new(user_agent: String, saver: ActorHandle) -> Result<Self> {
        let client = Client::builder()
            .user_agent(&user_agent)
            .timeout(std::time::Duration::from_secs(30))
            .build()?;

        Ok(Self {
            client,
            saver,
        })
    }

    async fn crawl(&self, url: String) -> Result<Option<String>> {
        info!("Crawling: {}", url);
        let response = self.client.get(&url).send().await?;
        
        // Check if response is an error status code
        if !response.status().is_success() {
            info!("Skipping dead link {}: HTTP {}", url, response.status());
            return Ok(None);
        }
        
        let content = response.text().await?;
        Ok(Some(content))
    }
}

#[async_trait]
impl Actor for Crawler {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        loop {
            match rx.recv().await {
                Some(Message::Stop) => {
                    debug!("Crawler received stop signal");
                    break;
                }
                Some(Message::Links(links)) => {
                    for link in links {
                        debug!("Crawling URL: {}", link.url);
                        match self.crawl(link.url.clone()).await {
                            Ok(Some(content)) => {
                                let now = chrono::Utc::now().timestamp();
                                // Send content with empty fields - Saver will extract links
                                let msg = Message::Content {
                                    url: link.url.clone(),
                                    last_crawled: now,
                                    last_updated: Some(now),  // New content
                                    content,
                                    fields: HashMap::new(),
                                };
                                if let Err(e) = self.saver.send(msg).await {
                                    error!("Failed to send to saver: {}", e);
                                }
                            }
                            Ok(None) => {
                                // Dead link, already logged in crawl method
                            }
                            Err(e) => {
                                error!("Failed to crawl {}: {}", link.url, e);
                            }
                        }
                    }
                }
                Some(_) => {}
                None => break,
            }
        }
    }

    fn name(&self) -> &str {
        "Crawler"
    }
}
