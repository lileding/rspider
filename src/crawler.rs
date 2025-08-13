use crate::actor::{Actor, ActorHandle, Message};
use crate::error::Result;
use async_trait::async_trait;
use reqwest::Client;
use tokio::sync::mpsc;
use tracing::{debug, error, info};

pub struct Crawler {
    client: Client,
    extractor: ActorHandle,
}

impl Crawler {
    pub fn new(user_agent: String, extractor: ActorHandle) -> Result<Self> {
        let client = Client::builder()
            .user_agent(&user_agent)
            .timeout(std::time::Duration::from_secs(30))
            .build()?;

        Ok(Self {
            client,
            extractor,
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
    async fn run(&self, mut rx: mpsc::Receiver<Message>, _tx: mpsc::Sender<Message>) {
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
                                if let Err(e) = self.extractor.send(Message::WebPage { url, content }).await {
                                    error!("Failed to send to extractor: {}", e);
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