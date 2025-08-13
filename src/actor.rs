use crate::error::Result;
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex, RwLock};
use tokio::task::JoinHandle;
use tracing::{debug, info, error};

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
    Content(crate::pagedb::PageData),
}

#[async_trait]
pub trait Actor: Send + Sync {
    async fn run(&self, rx: mpsc::Receiver<Message>);
    fn name(&self) -> &str;
}

struct ActorEntry {
    tx: mpsc::Sender<Message>,
    join_handle: JoinHandle<()>,
}

pub struct ActorSystem {
    actors: RwLock<HashMap<String, Vec<ActorEntry>>>,
    round_robin: Mutex<HashMap<String, usize>>,
}

impl ActorSystem {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            actors: RwLock::new(HashMap::new()),
            round_robin: Mutex::new(HashMap::new()),
        })
    }

    pub async fn run(self: &Arc<Self>, actor: impl Actor + 'static, buffer_size: usize) {
        let actor = Arc::new(actor);
        let name = actor.name().to_string();
        let (tx, rx) = mpsc::channel(buffer_size);
        
        // Spawn the actor task
        let actor_clone = actor.clone();
        let join_handle = tokio::spawn(async move {
            info!("Actor {} started", actor_clone.name());
            actor_clone.run(rx).await;
            info!("Actor {} stopped", actor_clone.name());
        });

        // Register the actor
        let entry = ActorEntry {
            tx,
            join_handle,
        };

        let mut actors = self.actors.write().await;
        actors.entry(name.clone()).or_insert_with(Vec::new).push(entry);

        debug!("Registered actor: {}", name);
    }

    pub async fn send(&self, target: &str, msg: Message) -> Result<()> {
        // Wait until at least one actor with the target name exists
        loop {
            let actors = self.actors.read().await;
            if let Some(actor_list) = actors.get(target) {
                if !actor_list.is_empty() {
                    // Select actor using round-robin
                    let mut round_robin = self.round_robin.lock().await;
                    let index = round_robin.entry(target.to_string()).or_insert(0);
                    let selected_index = *index % actor_list.len();
                    *index = (*index + 1) % actor_list.len();
                    
                    let selected_actor = &actor_list[selected_index];
                    let tx = selected_actor.tx.clone();
                    drop(actors); // Release read lock before sending
                    drop(round_robin); // Release mutex before sending
                    
                    tx.send(msg).await?;
                    debug!("Sent message to {} (instance {})", target, selected_index);
                    return Ok(());
                }
            }
            drop(actors);
            
            // Wait a bit before checking again
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            debug!("Waiting for actor {} to be available", target);
        }
    }

    pub async fn stop(&self) -> Result<()> {
        info!("Stopping all actors");
        
        // Send stop message to all actors
        let actors = self.actors.read().await;
        for (name, actor_list) in actors.iter() {
            for (i, entry) in actor_list.iter().enumerate() {
                if let Err(e) = entry.tx.send(Message::Stop).await {
                    error!("Failed to send stop to {} instance {}: {}", name, i, e);
                }
            }
        }
        drop(actors);

        // Wait for all actors to complete
        let mut actors = self.actors.write().await;
        for (name, actor_list) in actors.drain() {
            for (i, entry) in actor_list.into_iter().enumerate() {
                debug!("Waiting for {} instance {} to stop", name, i);
                if let Err(e) = entry.join_handle.await {
                    error!("Actor {} instance {} panicked: {}", name, i, e);
                }
            }
        }

        info!("All actors stopped");
        Ok(())
    }
}