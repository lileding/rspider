# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

RSpider is an async web crawler built in Rust using an actor-based architecture. It crawls websites, extracts structured data using CSS/XPath selectors, and stores pages and links in SQLite databases.

## Build and Development Commands

```bash
# Build the project
cargo build

# Run in development mode (logs to stderr, uses /tmp for storage)
./run-dev.sh

# Run with custom config
cargo run -- --root /path/to/root --config config.toml run

# Run tests
cargo test

# Check code without building
cargo check

# Format code
cargo fmt

# Run linter
cargo clippy

# Build release version
cargo build --release
```

## Architecture

### Actor System
The codebase implements an advanced actor model with:
- Name-based routing with round-robin load balancing
- Blocking send that waits for actors to be ready
- Support for multiple instances of the same actor type
- Natural backpressure through message processing

Key principles:
- Actors should NOT use `Arc<Mutex<>>` for internal state
- All actors take only `(actor_system, config)` as constructor arguments
- Each actor creates its own database connections internally
- Actors use queues for batch processing with configurable limits

### Core Actors

1. **Crawler** (`src/crawler.rs`): Fetches web pages, processes URLs one at a time
2. **Extractor** (`src/extractor.rs`): Extracts both links and structured data from HTML (single parse)
3. **Linker** (`src/linker.rs`): Periodically selects unvisited URLs from LinkDb, sends them one by one to Crawler using a queue
4. **Saver** (`src/saver.rs`): Persists pages and extracted links to databases, handles seed URL injection
5. **Selector** (`src/selector.rs`): Periodically selects pages needing extraction, sends them one by one to Extractor using a queue

### Message Types
- `Message::Stop`: Stops an actor
- `Message::Link(String)`: Single URL to crawl
- `Message::Page(PageData)`: Page with content, HTTP status, extracted data and links

### Message Flow
```
Linker -----(Link)-----> Crawler
  ^                         |
  |                    (Page with content)
  |                         v
(reads LinkDb)           Saver <---(Page with links)--- Extractor
                          |                                  ^
                    (writes to LinkDb & PageDb)         (Page)
                                                             |
                                                        Selector
                                                             |
                                                    (reads PageDb)
```

- Linker reads uncrawled URLs from LinkDb and sends Link messages to Crawler one by one
- Crawler fetches pages and sends Page messages to Saver
- Selector reads pages needing extraction from PageDb and sends Page messages to Extractor
- Extractor extracts both structured data and links, sends updated Page to Saver
- Saver writes pages to PageDb and extracted links to LinkDb
- Seed URLs are injected via Link messages to Saver

### Database Storage
- **LinkDb**: SQLite database storing discovered URLs with timestamps and crawl status
- **PageDb**: SQLite database storing crawled pages with HTTP status, content, and extracted fields
- Both databases use WAL mode for concurrent read access
- PageData includes a `links` field for passing extracted links (not stored in DB)

## Configuration

Configuration is in TOML format with:
- `seed_urls`: Initial URLs to crawl
- `user_agent`: HTTP user agent string
- `save_path`, `log_path`, `pid_path`: Storage paths (CLI can override)
- `link_select_interval`: How often Linker selects URLs (seconds)
- `link_crawl_interval`: Cooldown before re-crawling a URL (seconds)
- `link_batch_size`: Number of links to process at once
- `page_select_interval`: How often Selector selects pages (seconds)
- `page_batch_size`: Number of pages to process at once
- `link`: URL filtering rules (allow/deny regex patterns)
- `extractor.patterns`: Data extraction rules per URL pattern

## Important Implementation Details

- The Actor trait signature: `async fn run(&self, rx: mpsc::Receiver<Message>)`
- All actors take only `(actor_system: Arc<ActorSystem>, config: Config)` as constructor arguments
- Linker and Selector use internal queues for batch processing with configurable limits
- Extractor parses HTML once to extract both links and structured data
- Saver handles both Page messages (from Crawler/Extractor) and Link messages (seed URL injection)
- Link struct is defined in `saver.rs` as it's only used for database operations
- ActorSystem provides blocking `send()` that waits for target actor to be ready
- Queue-based actors (Linker, Selector) implement complex control flow:
  - Empty queue: wait for Stop or interval tick
  - Non-empty queue: pop and send items one by one

## Testing Focus Areas

When modifying the actor system:
1. Ensure actors remain immutable after creation
2. Verify message flow between actors
3. Check that queue-based batch processing works correctly
4. Test graceful shutdown with Stop messages
5. Verify database persistence and retrieval
6. Ensure single HTML parse in Extractor for both links and data
7. Test seed URL injection through Saver