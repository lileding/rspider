use actix::prelude::*;
use crate::config::Config;
use crate::messages::{SelectPages, SelectPagesMatching};
use crate::pagedb::{self, PageDb};
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info};

pub struct Selector {
    config: Config,
    page_db: Arc<dyn PageDb>,
    extractor: Addr<crate::extractor::Extractor>,
}

impl Selector {
    pub fn new(
        config: Config,
        extractor: Addr<crate::extractor::Extractor>,
    ) -> crate::error::Result<Self> {
        let page_db = pagedb::new(&config.storage.backend, &config.save_path)?;
        Ok(Self {
            config,
            page_db,
            extractor,
        })
    }
}

impl Actor for Selector {
    type Context = Context<Self>;

    fn started(&mut self, ctx: &mut Self::Context) {
        info!("Selector actor started");
        
        // Trigger initial page selection immediately
        ctx.address().do_send(SelectPages);
        
        // Schedule periodic page selection
        ctx.run_interval(
            Duration::from_secs(self.config.page_select_interval),
            |_act, ctx| {
                ctx.address().do_send(SelectPages);
            },
        );
    }

    fn stopped(&mut self, _ctx: &mut Self::Context) {
        info!("Selector actor stopped");
    }
}

impl Selector {
    async fn send_pages_to_extractor(page_db: Arc<dyn PageDb>, extractor: Addr<crate::extractor::Extractor>, urls: Vec<String>) {
        if urls.is_empty() {
            debug!("No pages to extract");
            return;
        }

        info!("Sending {} pages for extraction", urls.len());
        for url in urls {
            match page_db.get_page_content(&url).await {
                Ok(Some(page_content)) => {
                    if let Err(e) = extractor.send(page_content).await {
                        error!("Failed to send page to extractor: {}", e);
                        // If we fail to send, we stop trying for this batch
                        // The page will be picked up in the next selection cycle
                        break;
                    }
                }
                Ok(None) => {
                    debug!("Could not find page data for {} in DB, it may have been deleted.", url);
                }
                Err(e) => {
                    error!("Could not fetch page data for {}: {}", url, e);
                }
            }
        }
    }
}

// Handler for page selection (both periodic and manual)
impl Handler<SelectPages> for Selector {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, _msg: SelectPages, _ctx: &mut Self::Context) -> Self::Result {
        let page_db = self.page_db.clone();
        let extractor = self.extractor.clone();
        let batch_size = self.config.page_batch_size;

        Box::pin(
            async move {
                match page_db.list_pages_needing_extraction(batch_size).await {
                    Ok(urls) => {
                        Self::send_pages_to_extractor(page_db, extractor, urls).await;
                    }
                    Err(e) => {
                        error!("Error selecting pages: {}", e);
                    }
                }
            }
            .into_actor(self),
        )
    }
}

// Handler for selecting pages matching a pattern
impl Handler<SelectPagesMatching> for Selector {
    type Result = ResponseActFuture<Self, ()>;

    fn handle(&mut self, msg: SelectPagesMatching, _ctx: &mut Self::Context) -> Self::Result {
        let page_db = self.page_db.clone();
        let extractor = self.extractor.clone();
        let pattern = msg.0;

        Box::pin(
            async move {
                info!("Selecting pages matching pattern: {}", pattern);
                match page_db.list_pages_matching_regex(&pattern).await {
                    Ok(urls) => {
                        Self::send_pages_to_extractor(page_db, extractor, urls).await;
                    }
                    Err(e) => {
                        error!("Error selecting pages by pattern: {}", e);
                    }
                }
            }
            .into_actor(self),
        )
   }
}
