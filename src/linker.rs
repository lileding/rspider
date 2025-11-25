use actix::prelude::*;
use crate::config::Config;
use crate::linkdb::{self, LinkDb};
use crate::messages::{CrawlUrl, SelectLinks};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info};

pub struct Linker {
    config: Config,
    link_db: Arc<dyn LinkDb>,
    crawler: Addr<crate::crawler::Crawler>,
}

impl Linker {
    pub fn new(
        config: Config,
        crawler: Addr<crate::crawler::Crawler>,
    ) -> crate::error::Result<Self> {
        let link_db = linkdb::new(&config.storage.backend, &config.save_path)?;
        Ok(Self {
            config,
            link_db,
            crawler,
        })
    }
}

impl Actor for Linker {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        info!("Linker actor started");
        
        // Trigger initial link selection immediately
        ctx.address().do_send(SelectLinks);
        
        // Schedule periodic link selection
        ctx.run_interval(
            Duration::from_secs(self.config.link_select_interval),
            |_act, ctx| {
                ctx.address().do_send(SelectLinks);
            },
        );
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        info!("Linker actor stopped");
    }
}

// Handler for link selection (both periodic and manual)
impl Handler<SelectLinks> for Linker {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: SelectLinks, _ctx: &mut Self::Context) -> Self::Result {
        let link_db = self.link_db.clone();
        let crawler = self.crawler.clone();
        let crawl_interval = self.config.link_crawl_interval;
        let batch_size = self.config.link_batch_size;

        Box::pin(
            async move {
                match link_db.get_uncrawled_links(crawl_interval).await {
                    Ok(urls) => {
                        let selected_count = urls.len().min(batch_size);
                        if selected_count > 0 {
                            info!("Selecting {} links for crawling", selected_count);
                            
                            for url in urls.into_iter().take(batch_size) {
                                if let Err(e) = crawler.send(CrawlUrl(url)).await {
                                    error!("Failed to send URL to crawler: {}", e);
                                    // Stop this batch if crawler is not accepting messages
                                    break;
                                }
                            }
                        } else {
                            debug!("No links ready for crawling");
                        }
                    }
                    Err(e) => {
                        error!("Error selecting links: {}", e);
                    }
                }
            }
            .into_actor(self),
        )
    }
}