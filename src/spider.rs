use crate::actor::{Actor, ActorSystem, Message};
use crate::config::Config;
use crate::crawler::Crawler;
use crate::error::Result;
use crate::extractor::Extractor;
use crate::linker::Linker;
use crate::linkdb::LinkDb;
use crate::pagedb::PageDb;
use crate::saver::{LinkFilter, Saver};
use crate::selector::Selector;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info};

pub struct Spider {
    config: Config,
    save_path: String,
    actor_system: Option<ActorSystem>,
}

impl Spider {
    pub fn new(config: Config, save_path: String) -> Self {
        Self {
            config,
            save_path,
            actor_system: None,
        }
    }

    async fn initialize(&mut self) -> Result<()> {
        info!("Initializing Spider service");
        
        // Initialize databases
        let link_db = Arc::new(LinkDb::new(&self.save_path)?);
        let page_db = Arc::new(PageDb::new(&self.save_path)?);
        
        // Save seed URLs
        info!("Saving {} seed URLs", self.config.seed_urls.len());
        let now = chrono::Utc::now().timestamp();
        let seed_links: Vec<crate::actor::Link> = self.config.seed_urls.iter().map(|url| {
            crate::actor::Link {
                url: url.clone(),
                discovered_at: now,
                last_crawled: None,
            }
        }).collect();
        link_db.save_links(seed_links.clone()).await?;
        
        // Create actor system
        let mut actor_system = ActorSystem::new();
        
        // Create link filter
        let link_filter = LinkFilter::new(
            self.config.link.allow.clone(),
            self.config.link.deny.clone(),
        )?;
        
        // Create and spawn actors with dependencies
        let saver = Saver::new(link_db.clone(), page_db.clone(), link_filter);
        let saver_handle = actor_system.spawn(Arc::new(saver), 100);
        
        let crawler = Crawler::new(self.config.user_agent.clone(), saver_handle.clone())?;
        let crawler_handle = actor_system.spawn(Arc::new(crawler), 100);
        
        let extractor = Extractor::new(
            self.config.to_extractor_patterns()?, 
            saver_handle.clone(),
        );
        let extractor_handle = actor_system.spawn(Arc::new(extractor), 100);
        
        let selector = Selector::new(
            page_db.clone(),
            extractor_handle,
            self.config.page_select_interval,
        );
        let _selector_handle = actor_system.spawn(Arc::new(selector), 100);
        
        let linker = Linker::new(
            link_db.clone(), 
            crawler_handle.clone(), 
            self.config.link_select_interval,
            self.config.link_crawl_interval
        );
        let _linker_handle = actor_system.spawn(Arc::new(linker), 100);
        
        // Send initial seed URLs to crawler
        crawler_handle.send(Message::Links(seed_links)).await?;
        
        self.actor_system = Some(actor_system);
        
        info!("Spider initialized. All actors are running.");
        Ok(())
    }

    async fn shutdown(&mut self) -> Result<()> {
        info!("Shutting down Spider service");
        if let Some(mut actor_system) = self.actor_system.take() {
            actor_system.stop_all().await?;
        }
        info!("Spider shut down");
        Ok(())
    }
}

#[async_trait]
impl Actor for Spider {
    async fn run(&self, mut rx: mpsc::Receiver<Message>) {
        // We need to use interior mutability here since Actor trait requires &self
        let mut spider = Spider::new(self.config.clone(), self.save_path.clone());
        if let Err(e) = spider.initialize().await {
            tracing::error!("Failed to initialize spider: {}", e);
            return;
        }
        
        // Wait for stop message
        loop {
            match rx.recv().await {
                Some(Message::Stop) => {
                    debug!("Spider received stop signal");
                    break;
                }
                Some(_) => {}
                None => break,
            }
        }
        
        if let Err(e) = spider.shutdown().await {
            tracing::error!("Error during spider shutdown: {}", e);
        }
    }

    fn name(&self) -> &str {
        "Spider"
    }
}