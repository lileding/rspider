use crate::actor::{Actor, ActorSystem, Message};
use crate::config::Config;
use crate::error::Result;
use crate::linkdb::LinkDb;
use async_trait::async_trait;
use std::collections::VecDeque;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{interval, Duration};
use tracing::{debug, info, error};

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

    async fn select_links(&self, queue: &mut VecDeque<String>) -> Result<()> {
        let urls = self.link_db.get_uncrawled_links(self.config.link_crawl_interval).await?;
        
        let selected_count = urls.len().min(self.config.link_batch_size);
        if selected_count > 0 {
            info!("Selected {} links for crawling", selected_count);
        }
        
        for url in urls.into_iter().take(self.config.link_batch_size) {
            queue.push_back(url);
        }
        
        Ok(())
    }

}

#[async_trait]
impl Actor for Linker {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        let mut interval = interval(Duration::from_secs(self.config.link_select_interval));
        let mut queue: VecDeque<String> = VecDeque::new();
        
        loop {
            if queue.is_empty() {
                // Queue is empty, wait for Stop message or interval tick
                tokio::select! {
                    Some(msg) = rx.recv() => {
                        match msg {
                            Message::Stop => {
                                debug!("Linker received stop signal");
                                return;
                            }
                            _ => {}
                        }
                    }
                    _ = interval.tick() => {
                        // Select links and add to queue
                        if let Err(e) = self.select_links(&mut queue).await {
                            error!("Error selecting links: {}", e);
                        }
                    }
                }
            } else {
                // Queue has links, send them one by one
                while let Some(url) = queue.pop_front() {
                    // Try to send the link
                    tokio::select! {
                        Some(msg) = rx.recv() => {
                            match msg {
                                Message::Stop => {
                                    debug!("Linker received stop signal");
                                    return;
                                }
                                _ => {
                                    // Put the url back and handle the message
                                    queue.push_front(url);
                                }
                            }
                        }
                        result = self.actor_system.send("Crawler", Message::Link(url.clone())) => {
                            match result {
                                Ok(_) => {
                                    debug!("Sent link to Crawler: {}", url);
                                    // Successfully sent, continue to next link
                                }
                                Err(e) => {
                                    error!("Failed to send link to Crawler: {}", e);
                                    // Put it back for retry
                                    queue.push_front(url);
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
        "Linker"
    }
}