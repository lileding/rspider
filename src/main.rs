use clap::{Parser, Subcommand};
use rspider::{Config, Result};
use rspider::actor::{ActorSystem, Message};
use rspider::crawler::Crawler;
use rspider::extractor::Extractor;
use rspider::linker::Linker;
use rspider::linkdb::LinkDb;
use rspider::pagedb::PageDb;
use rspider::saver::Saver;
use rspider::selector::Selector;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process;
use tokio::signal;
use tracing::{debug, info, error};
use tracing_subscriber::fmt;
use tracing_subscriber::prelude::*;
use tracing_subscriber::EnvFilter;

const VERSION: &str = concat!(
    "v",
    env!("CARGO_PKG_VERSION_MAJOR"),
    ".",
    env!("CARGO_PKG_VERSION_MINOR"),
    ".",
    env!("CARGO_PKG_VERSION_PATCH"),
    "-",
    env!("RSPIDER_GIT_REV")
);

#[derive(Parser)]
#[command(name = "rspider")]
#[command(about = "A simple async web spider")]
#[command(version = VERSION)]
struct Cli {
    #[arg(short = 'r', long, default_value = "/")]
    root: String,

    #[arg(short = 'c', long, default_value = "etc/rspider.toml")]
    config: String,

    #[arg(short = 'l', long, default_value = "var/log/rspider.log")]
    log: String,

    #[arg(short = 'p', long, default_value = "run/rspider.pid")]
    pid: String,

    #[arg(short = 's', long, default_value = "var/lib/rspider")]
    save: String,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    Run,
    Stop,
    Links,
    Pages,
    View { url: String },
}

fn resolve_path(root: &Path, relative: &str) -> PathBuf {
    if relative.starts_with('/') {
        PathBuf::from(relative)
    } else {
        root.join(relative)
    }
}

fn setup_logging(log_path: &str, root: &Path) -> Result<()> {
    // Use RUST_LOG env var for filter, default to DEBUG if not set
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("DEBUG"));
    
    if log_path == "-" {
        tracing_subscriber::registry()
            .with(fmt::layer().with_writer(std::io::stderr))
            .with(filter)
            .init();
    } else {
        let log_file = resolve_path(root, log_path);
        if let Some(parent) = log_file.parent() {
            fs::create_dir_all(parent)?;
        }
        
        let file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_file)?;
            
        tracing_subscriber::registry()
            .with(fmt::layer().with_writer(file))
            .with(filter)
            .init();
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    
    let root = Path::new(&cli.root);
    
    setup_logging(&cli.log, root)?;
    
    let config_path = resolve_path(root, &cli.config);
    let pid_path = resolve_path(root, &cli.pid);
    let save_path = resolve_path(root, &cli.save);
    let log_path = resolve_path(root, &cli.log);

    match cli.command {
        Commands::Run => run_spider(config_path, pid_path, save_path, log_path).await,
        Commands::Stop => stop_spider(pid_path).await,
        Commands::Links => list_links(config_path, save_path).await,
        Commands::Pages => list_pages(config_path, save_path).await,
        Commands::View { url } => view_page(config_path, save_path, url).await,
    }
}

async fn run_spider(config_path: PathBuf, pidfile: PathBuf, save_path: PathBuf, log_path: PathBuf) -> Result<()> {
    info!("Loading config from: {:?}", config_path);
    let mut config = Config::from_file(config_path.to_str().unwrap())?;
    
    // Override config paths with CLI arguments if provided
    config.save_path = save_path.to_str().unwrap().to_string();
    config.pid_path = pidfile.to_str().unwrap().to_string();
    config.log_path = log_path.to_str().unwrap().to_string();
    
    debug!("Writing PID file: {:?}", pidfile);
    write_pidfile(&pidfile)?;
    
    debug!("Creating save directory: {:?}", save_path);
    fs::create_dir_all(&save_path)?;
    
    // Create actor system
    let actor_system = ActorSystem::new();
    
    // Prepare seed URLs
    info!("Preparing {} seed URLs", config.seed_urls.len());
    
    // Create and spawn actors
    match Saver::new(actor_system.clone(), config.clone()) {
        Ok(saver) => actor_system.run(saver, 100).await,
        Err(e) => error!("Failed to create Saver: {}", e),
    }
    
    match Crawler::new(actor_system.clone(), config.clone()) {
        Ok(crawler) => actor_system.run(crawler, 100).await,
        Err(e) => error!("Failed to create Crawler: {}", e),
    }
    
    match Extractor::new(actor_system.clone(), config.clone()) {
        Ok(extractor) => actor_system.run(extractor, 100).await,
        Err(e) => error!("Failed to create Extractor: {}", e),
    }
    match Extractor::new(actor_system.clone(), config.clone()) {
        Ok(extractor) => actor_system.run(extractor, 100).await,
        Err(e) => error!("Failed to create Extractor: {}", e),
    }
    match Extractor::new(actor_system.clone(), config.clone()) {
        Ok(extractor) => actor_system.run(extractor, 100).await,
        Err(e) => error!("Failed to create Extractor: {}", e),
    }
    match Extractor::new(actor_system.clone(), config.clone()) {
        Ok(extractor) => actor_system.run(extractor, 100).await,
        Err(e) => error!("Failed to create Extractor: {}", e),
    }
    
    match Selector::new(actor_system.clone(), config.clone()) {
        Ok(selector) => actor_system.run(selector, 100).await,
        Err(e) => error!("Failed to create Selector: {}", e),
    }
    
    match Linker::new(actor_system.clone(), config.clone()) {
        Ok(linker) => actor_system.run(linker, 100).await,
        Err(e) => error!("Failed to create Linker: {}", e),
    }
    
    // Send seed URLs to Saver for injection into LinkDb
    for url in config.seed_urls.iter() {
        actor_system.send("Saver", Message::Link(url.clone())).await?;
    }
    
    info!("All actors initialized and running. Press Ctrl+C to stop.");
    
    // Wait for SIGINT (Ctrl+C) or SIGTERM
    tokio::select! {
        _ = signal::ctrl_c() => {
            info!("Received SIGINT (Ctrl+C), stopping Spider");
        }
        _ = wait_for_sigterm() => {
            info!("Received SIGTERM, stopping Spider");
        }
    }
    
    // Stop all actors
    actor_system.stop().await?;
    
    // Give actors time to shut down cleanly
    tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
    
    remove_pidfile(&pidfile)?;
    Ok(())
}

#[cfg(unix)]
async fn wait_for_sigterm() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut sigterm = signal(SignalKind::terminate()).expect("Failed to register SIGTERM handler");
    sigterm.recv().await;
}

#[cfg(not(unix))]
async fn wait_for_sigterm() {
    // On Windows, we just wait forever since SIGTERM doesn't exist
    std::future::pending::<()>().await;
}

async fn stop_spider(pidfile: PathBuf) -> Result<()> {
    let pid_str = fs::read_to_string(&pidfile)?;
    let pid: u32 = pid_str.trim().parse()
        .map_err(|e| rspider::Error::Parse(format!("Invalid PID: {}", e)))?;
    
    #[cfg(unix)]
    {
        use nix::sys::signal::{self, Signal};
        use nix::unistd::Pid;
        
        let target_pid = Pid::from_raw(pid as i32);
        match signal::kill(target_pid, Signal::SIGTERM) {
            Ok(_) => info!("Sent SIGTERM to process {}", pid),
            Err(e) => {
                error!("Failed to send signal: {}", e);
                return Err(rspider::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("Failed to send signal: {}", e)
                )));
            }
        }
    }
    
    #[cfg(windows)]
    {
        use windows_sys::Win32::Foundation::{CloseHandle, HANDLE};
        use windows_sys::Win32::System::Threading::{OpenProcess, TerminateProcess, PROCESS_TERMINATE};
        
        unsafe {
            let handle = OpenProcess(PROCESS_TERMINATE, 0, pid);
            if handle == 0 {
                error!("Failed to open process {}", pid);
                return Err(rspider::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("Failed to open process {}", pid)
                )));
            }
            
            let result = TerminateProcess(handle, 1);
            CloseHandle(handle);
            
            if result == 0 {
                error!("Failed to terminate process {}", pid);
                return Err(rspider::Error::Io(std::io::Error::new(
                    std::io::ErrorKind::Other,
                    format!("Failed to terminate process {}", pid)
                )));
            }
            
            info!("Terminated process {}", pid);
        }
    }
    
    Ok(())
}

async fn list_links(_config_path: PathBuf, save_path: PathBuf) -> Result<()> {
    let link_db = LinkDb::new(save_path.to_str().unwrap())?;
    
    let links = link_db.get_all_links_with_info().await?;
    println!("Found {} links in database", links.len());
    println!();
    
    for link in links {
        let discovered = chrono::DateTime::from_timestamp(link.discovered_at, 0)
            .unwrap()
            .format("%Y-%m-%d %H:%M:%S");
        
        let last_crawled = match link.last_crawled {
            Some(ts) => chrono::DateTime::from_timestamp(ts, 0)
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S")
                .to_string(),
            None => "Never".to_string(),
        };
        
        println!("{} | Discovered: {} | Last Crawled: {}", 
            link.url, discovered, last_crawled);
    }
    
    Ok(())
}

async fn list_pages(_config_path: PathBuf, save_path: PathBuf) -> Result<()> {
    let page_db = PageDb::new(save_path.to_str().unwrap())?;
    
    let pages = page_db.list_all_pages_with_info().await?;
    println!("Found {} pages in database", pages.len());
    println!();
    
    for (url, http_code, last_crawled, last_updated) in pages {
        let crawled = chrono::DateTime::from_timestamp(last_crawled, 0)
            .unwrap()
            .format("%Y-%m-%d %H:%M:%S");
        
        let updated = match last_updated {
            Some(ts) => chrono::DateTime::from_timestamp(ts, 0)
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S")
                .to_string(),
            None => "Never".to_string(),
        };
        
        println!("{} | HTTP {} | Last Crawled: {} | Last Updated: {}", 
            url, http_code, crawled, updated);
    }
    
    Ok(())
}

async fn view_page(_config_path: PathBuf, save_path: PathBuf, url: String) -> Result<()> {
    let page_db = PageDb::new(save_path.to_str().unwrap())?;
    
    match page_db.get_page(&url).await? {
        Some(page_data) => {
            println!("URL: {}", page_data.url);
            println!("Last crawled: {}", chrono::DateTime::from_timestamp(page_data.last_crawled, 0).unwrap());
            if let Some(updated) = page_data.last_updated {
                println!("Last updated: {}", chrono::DateTime::from_timestamp(updated, 0).unwrap());
            }
            println!();
            
            // Print fields
            for (name, values) in page_data.fields {
                println!("{}: {:?}", name, values);
            }
            println!();
            
            // Print content
            println!("Content:");
            println!("{}", page_data.content);
        }
        None => {
            eprintln!("Page not found: {}", url);
        }
    }
    
    Ok(())
}

fn write_pidfile(pidfile: &Path) -> Result<()> {
    if let Some(parent) = pidfile.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut file = fs::File::create(pidfile)?;
    write!(file, "{}", process::id())?;
    Ok(())
}

fn remove_pidfile(pidfile: &Path) -> Result<()> {
    fs::remove_file(pidfile).ok();
    Ok(())
}
