use actix::prelude::*;
use crate::config::Config;
use crate::error::Result;
use crate::messages::{CrawlUrl, PageData};
use reqwest::Client;
use std::collections::HashMap;
use tracing::{error, info};

pub struct Crawler {
    client: Client,
    saver: Addr<crate::saver::Saver>,
}

impl Crawler {
    pub fn new(config: Config, saver: Addr<crate::saver::Saver>) -> Result<Self> {
        let client = Client::builder()
            .user_agent(&config.user_agent)
            .timeout(std::time::Duration::from_secs(30))
            .build()?;

        Ok(Self { client, saver })
    }
}

impl Actor for Crawler {
    type Context = Context<Self>;

    fn started(&mut self, _ctx: &mut Self::Context) {
        info!("Crawler actor started");
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        info!("Crawler actor stopped");
    }
}

impl Handler<CrawlUrl> for Crawler {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: CrawlUrl, _ctx: &mut Self::Context) -> Self::Result {
        let client = self.client.clone();
        let saver = self.saver.clone();
        let url = msg.0;

        Box::pin(
            async move {
                info!("Crawling URL: {}", url);
                
                match client.get(&url).send().await {
                    Ok(response) => {
                        let http_code = response.status().as_u16();
                        match response.text().await {
                            Ok(content) => {
                                let now = chrono::Utc::now().timestamp();
                                let page_data = PageData {
                                    url: url.clone(),
                                    http_code,
                                    last_crawled: now,
                                    last_updated: None, // Not yet extracted
                                    content,
                                    fields: HashMap::new(),
                                    links: Vec::new(), // Will be filled by extractor
                                };
                                
                                // Send to saver
                                saver.do_send(page_data);
                            }
                            Err(e) => {
                                error!("Failed to get content from {}: {}", url, e);
                            }
                        }
                    }
                    Err(e) => {
                        error!("Failed to crawl {}: {}", url, e);
                    }
                }
            }
            .into_actor(self),
        )
    }
}