use crate::actor::{Actor, ActorSystem, Link, Message};
use crate::config::Config;
use crate::error::Result;
use crate::linkdb::LinkDb;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{debug, info};

pub struct Linker {
    actor_system: Arc<ActorSystem>,
    config: Config,
    link_db: Arc<LinkDb>,
}

impl Linker {
    pub fn new(actor_system: Arc<ActorSystem>, config: Config) -> Result<Self> {
        let link_db = Arc::new(LinkDb::new(&config.save_path)?);
        Ok(Self {
            actor_system,
            config,
            link_db,
        })
    }

    async fn select_links(&self, limit: usize) -> Result<Vec<Link>> {
        let urls = self.link_db.get_uncrawled_links(self.config.link_crawl_interval).await?;
        
        let mut selected = Vec::new();
        let now = chrono::Utc::now().timestamp();
        
        for url in urls.into_iter().take(limit) {
            selected.push(Link {
                url,
                discovered_at: now,  // Will be ignored by LinkDb if already exists
                last_crawled: None,  // Not crawled yet!
            });
        }
        
        debug!("Selected {} links for crawling", selected.len());
        Ok(selected)
    }


}

#[async_trait]
impl Actor for Linker {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        let mut interval = interval(Duration::from_secs(self.config.link_select_interval));
        
        loop {
            tokio::select! {
                Some(msg) = rx.recv() => {
                    match msg {
                        Message::Stop => {
                            debug!("Linker received stop signal");
                            break;
                        }
                        _ => {}
                    }
                }
                _ = interval.tick() => {
                    match self.select_links(self.config.link_batch_size).await {
                        Ok(links) if !links.is_empty() => {
                            info!("Linker selected {} links", links.len());
                            if let Err(e) = self.actor_system.send("Crawler", Message::Links(links)).await {
                                tracing::error!("Failed to send links to Crawler: {}", e);
                            }
                        }
                        Ok(_) => {
                            debug!("No links ready for crawling");
                        }
                        Err(e) => {
                            tracing::error!("Error selecting links: {}", e);
                        }
                    }
                }
            }
        }
    }

    fn name(&self) -> &str {
        "Linker"
    }
}