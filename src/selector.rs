use crate::actor::{Actor, ActorSystem, Message};
use crate::config::Config;
use crate::error::Result;
use crate::pagedb::PageDb;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{debug, error};

pub struct Selector {
    actor_system: Arc<ActorSystem>,
    config: Config,
    page_db: Arc<PageDb>,
}

impl Selector {
    pub fn new(actor_system: Arc<ActorSystem>, config: Config) -> Result<Self> {
        let page_db = Arc::new(PageDb::new(&config.save_path)?);
        Ok(Self {
            actor_system,
            config,
            page_db,
        })
    }

    async fn select_pages(&self) -> Result<()> {
        // Only select successful pages that need extraction
        // (last_updated is NULL or <= last_crawled)
        let urls = self.page_db.list_pages_needing_extraction().await?;
        
        debug!("Found {} pages needing extraction", urls.len());
        
        for url in urls {
            if let Some(page_data) = self.page_db.get_page(&url).await? {
                // Send page data to extractor
                if let Err(e) = self.actor_system.send("Extractor", Message::Content(page_data)).await {
                    error!("Failed to send page to Extractor: {}", e);
                }
            }
        }
        
        Ok(())
    }
}

#[async_trait]
impl Actor for Selector {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        let mut interval = interval(Duration::from_secs(self.config.page_select_interval));
        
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