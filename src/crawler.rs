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

    async fn crawl(&self, url: String) -> Result<(u16, String)> {
        info!("Crawling: {}", url);
        let response = self.client.get(&url).send().await?;
        
        let status_code = response.status().as_u16();
        let content = response.text().await?;
        
        Ok((status_code, content))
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
                            Ok((http_code, content)) => {
                                let now = chrono::Utc::now().timestamp();
                                // Always send to saver, regardless of HTTP status
                                let page_data = crate::pagedb::PageData {
                                    url: link.url.clone(),
                                    http_code,
                                    last_crawled: now,
                                    last_updated: Some(now),  // New content
                                    content,
                                    fields: HashMap::new(),
                                };
                                if let Err(e) = self.saver.send(Message::Content(page_data)).await {
                                    error!("Failed to send to saver: {}", e);
                                }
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
