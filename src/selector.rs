use crate::actor::{Actor, ActorHandle, Message};
use crate::error::Result;
use crate::pagedb::PageDb;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{debug, error};

pub struct Selector {
    page_db: Arc<PageDb>,
    extractor: ActorHandle,
    page_select_interval: u64,  // How often to select pages (seconds)
}

impl Selector {
    pub fn new(page_db: Arc<PageDb>, extractor: ActorHandle, page_select_interval: u64) -> Self {
        Self {
            page_db,
            extractor,
            page_select_interval,
        }
    }

    async fn select_pages(&self) -> Result<()> {
        // Only select successful pages (200-399 status codes)
        let urls = self.page_db.list_successful_urls().await?;
        
        for url in urls {
            if let Some(page_data) = self.page_db.get_page(&url).await? {
                // Send page data to extractor
                if let Err(e) = self.extractor.send(Message::Content(page_data)).await {
                    error!("Failed to send page to extractor: {}", e);
                }
            }
        }
        
        Ok(())
    }
}

#[async_trait]
impl Actor for Selector {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        let mut interval = interval(Duration::from_secs(self.page_select_interval));
        
        loop {
            tokio::select! {
                Some(msg) = rx.recv() => {
                    match msg {
                        Message::Stop => {
                            debug!("Selector received stop signal");
                            break;
                        }
                        _ => {}
                    }
                }
                _ = interval.tick() => {
                    match self.select_pages().await {
                        Ok(_) => {
                            debug!("Selector processed pages");
                        }
                        Err(e) => {
                            error!("Error selecting pages: {}", e);
                        }
                    }
                }
            }
        }
    }

    fn name(&self) -> &str {
        "Selector"
    }
}