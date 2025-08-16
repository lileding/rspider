use actix::prelude::*;
use crate::config::Config;
use crate::error::Result;
use crate::messages::{CrawlUrl, PageView};
use reqwest::Client;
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
    type Result = ResponseFuture<()>;

    fn handle(&mut self, msg: CrawlUrl, _ctx: &mut Self::Context) -> Self::Result {
        let client = self.client.clone();
        let saver = self.saver.clone();
        let url = msg.0;

        Box::pin(async move {
            info!("Crawling URL: {}", url);
            let now = chrono::Utc::now().timestamp();

            let page_view = match client.get(&url).send().await {
                Ok(response) => {
                    let http_code = response.status().as_u16();
                    match response.text().await {
                        Ok(content) => PageView {
                            url: url.clone(),
                            http_code,
                            last_crawled: now,
                            last_updated: None,
                            content: Some(content),
                        },
                        Err(e) => {
                            error!("Failed to get content from {}: {}", url, e);
                            PageView {
                                url: url.clone(),
                                http_code: 0, // Content fetch error
                                last_crawled: now,
                                last_updated: None,
                                content: None,
                            }
                        }
                    }
                }
                Err(e) => {
                    error!("Failed to crawl {}: {}", url, e);
                    PageView {
                        url: url.clone(),
                        http_code: 999, // Network/timeout error
                        last_crawled: now,
                        last_updated: None,
                        content: None,
                    }
                }
            };

            if let Err(e) = saver.send(page_view).await {
                error!("Failed to send page view to saver: {}", e);
            }
        })
    }
}
