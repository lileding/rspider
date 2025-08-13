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

    async fn crawl(&self, url: String) -> Result<String> {
        info!("Crawling: {}", url);
        let response = self.client.get(&url).send().await?;
        let content = response.text().await?;
        Ok(content)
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
                Some(Message::Links(urls)) => {
                    for url in urls {
                        debug!("Crawling URL: {}", url);
                        match self.crawl(url.clone()).await {
                            Ok(content) => {
                                // Send content with empty fields - Saver will extract links
                                let msg = Message::Content {
                                    url,
                                    content,
                                    fields: HashMap::new(),
                                };
                                if let Err(e) = self.saver.send(msg).await {
                                    error!("Failed to send to saver: {}", e);
                                }
                            }
                            Err(e) => {
                                error!("Failed to crawl {}: {}", url, e);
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
