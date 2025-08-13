use crate::error::Result;
use async_trait::async_trait;
use std::sync::Arc;
use tokio::sync::mpsc;
use tracing::{debug, info};

#[derive(Debug, Clone)]
pub struct Link {
    pub url: String,
    pub discovered_at: i64,  // Unix timestamp
    pub last_crawled: Option<i64>,  // Unix timestamp when last crawled
}

#[derive(Debug, Clone)]
pub enum Message {
    Stop,
    Links(Vec<Link>),
    Content {
        url: String,
        last_crawled: i64,  // Unix timestamp
        last_updated: Option<i64>,  // Unix timestamp when content was last updated
        content: String,
        fields: std::collections::HashMap<String, Vec<String>>,
    },
}

#[async_trait]
pub trait Actor: Send + Sync {
    async fn run(&self, rx: mpsc::Receiver<Message>);
    fn name(&self) -> &str;
}

#[derive(Clone)]
pub struct ActorHandle {
    pub name: String,
    pub tx: mpsc::Sender<Message>,
}

impl ActorHandle {
    pub fn new(name: String, tx: mpsc::Sender<Message>) -> Self {
        Self { name, tx }
    }

    pub async fn send(&self, msg: Message) -> Result<()> {
        debug!("Sending {:?} to {}", msg, self.name);
        self.tx.send(msg).await.map_err(|e| {
            crate::error::Error::Network(format!("Failed to send message to {}: {}", self.name, e))
        })?;
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        info!("Stopping actor: {}", self.name);
        self.send(Message::Stop).await
    }
}

pub struct ActorSystem {
    actors: Vec<ActorHandle>,
}

impl ActorSystem {
    pub fn new() -> Self {
        Self {
            actors: Vec::new(),
        }
    }

    pub fn spawn<A: Actor + 'static>(
        &mut self,
        actor: Arc<A>,
        buffer_size: usize,
    ) -> ActorHandle {
        let (tx, rx) = mpsc::channel(buffer_size);
        let name = actor.name().to_string();
        
        let actor_clone = actor.clone();
        tokio::spawn(async move {
            info!("Starting actor: {}", actor_clone.name());
            actor_clone.run(rx).await;
            info!("Actor {} stopped", actor_clone.name());
        });

        let handle = ActorHandle::new(name.clone(), tx);
        self.actors.push(handle.clone());
        handle
    }

    pub async fn stop_all(&mut self) -> Result<()> {
        info!("Stopping all actors");
        for actor in &self.actors {
            actor.stop().await.ok();
        }
        self.actors.clear();
        Ok(())
    }
}