use actix::prelude::*;
use crate::config::Config;
use crate::messages::{SelectPages, SelectPagesMatching, PageData};
use crate::pagedb::PageDb;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, error, info};

pub struct Selector {
    config: Config,
    page_db: Arc<PageDb>,
    extractor: Addr<crate::extractor::Extractor>,
}

impl Selector {
    pub fn new(
        config: Config,
        extractor: Addr<crate::extractor::Extractor>,
    ) -> crate::error::Result<Self> {
        let page_db = Arc::new(PageDb::new(&config.save_path)?);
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
    async fn send_pages_to_extractor(page_db: Arc<PageDb>, extractor: Addr<crate::extractor::Extractor>, urls: Vec<String>) {
        if !urls.is_empty() {
            info!("Sending {} pages for extraction", urls.len());
            
            for url in urls {
                if let Ok(Some(db_page_data)) = page_db.get_page(&url).await {
                    // Convert database PageData to message PageData
                    let msg_page_data = PageData {
                        url: db_page_data.url,
                        http_code: db_page_data.http_code,
                        content: db_page_data.content,
                        last_crawled: db_page_data.last_crawled,
                        last_updated: db_page_data.last_updated,
                        fields: db_page_data.fields,
                        links: db_page_data.links,
                    };
                    extractor.do_send(msg_page_data);
                } else {
                    debug!("Could not fetch page data for {}", url);
                }
            }
        } else {
            debug!("No pages to extract");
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