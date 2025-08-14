use crate::actor::{Actor, ActorSystem, Message};
use crate::config::Config;
use crate::error::Result;
use crate::pagedb::PageDb;
use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{debug, info, error};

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

    async fn select_pages(&self, queue: &mut VecDeque<crate::pagedb::PageData>) -> Result<()> {
        // Only select successful pages that need extraction
        // (last_updated is NULL or <= last_crawled)
        let urls = self.page_db.list_pages_needing_extraction(self.config.page_batch_size).await?;
        
        if !urls.is_empty() {
            info!("Selected {} pages for extraction", urls.len());
        }
        
        for url in urls {
            if let Some(page_data) = self.page_db.get_page(&url).await? {
                queue.push_back(page_data);
            }
        }
        
        Ok(())
    }
}

#[async_trait]
impl Actor for Selector {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        let mut interval = interval(Duration::from_secs(self.config.page_select_interval));
        let mut queue: VecDeque<crate::pagedb::PageData> = VecDeque::new();
        
        loop {
            if queue.is_empty() {
                // Queue is empty, wait for Stop message or interval tick
                tokio::select! {
                    Some(msg) = rx.recv() => {
                        match msg {
                            Message::Stop => {
                                debug!("Selector received stop signal");
                                return;
                            }
                            _ => {}
                        }
                    }
                    _ = interval.tick() => {
                        // Select pages and add to queue
                        if let Err(e) = self.select_pages(&mut queue).await {
                            error!("Error selecting pages: {}", e);
                        }
                    }
                }
            } else {
                // Queue has pages, send them one by one
                while let Some(page_data) = queue.pop_front() {
                    // Try to send the page
                    tokio::select! {
                        Some(msg) = rx.recv() => {
                            match msg {
                                Message::Stop => {
                                    debug!("Selector received stop signal");
                                    return;
                                }
                                _ => {
                                    // Put the page back and handle the message
                                    queue.push_front(page_data);
                                }
                            }
                        }
                        result = self.actor_system.send("Extractor", Message::Page(page_data.clone())) => {
                            match result {
                                Ok(_) => {
                                    debug!("Sent page to Extractor: {}", page_data.url);
                                    // Successfully sent, continue to next page
                                }
                                Err(e) => {
                                    error!("Failed to send page to Extractor: {}", e);
                                    // Put it back for retry
                                    queue.push_front(page_data);
                                    break; // Exit inner loop to check for Stop message
                                }
                            }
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
