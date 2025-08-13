# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

RSpider is an async web crawler built in Rust using an actor-based architecture. It crawls websites, extracts structured data using CSS/XPath selectors, and stores pages and links in embedded databases.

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
The codebase implements a single-threaded actor model where each actor:
- Runs in its own async task (single-threaded per actor)
- Communicates via message passing (mpsc channels)
- Has no return value from the `run` method
- Receives dependencies through constructor injection (immutable after creation)
- Implements natural backpressure through message processing

Key principles:
- Actors should NOT use `Arc<Mutex<>>` for internal state
- Use `RwLock` only when absolutely necessary for shared state
- No setter methods - dependencies passed at construction
- Each actor processes messages sequentially in its `run` method

### Core Actors

1. **Spider** (`src/spider.rs`): Orchestrates the entire crawling system
2. **Crawler** (`src/crawler.rs`): Fetches web pages, processes URLs one at a time (natural backpressure)
3. **Extractor** (`src/extractor.rs`): Extracts links and structured data from HTML
4. **Linker** (`src/linker.rs`): Periodically selects unvisited URLs from LinkDb and sends them to Crawler
5. **Saver** (`src/saver.rs`): Persists pages and links to embedded databases

### Message Flow
```
Linker -----(Links)-----> Crawler
  ^                          |
  |                     (WebPage)
  |                          v
(reads LinkDb)           Extractor
                             |
                    (ExtractedContent)
                             v
                          Saver
                             |
                    (writes to LinkDb & PageDb)
```

- Linker reads from LinkDb and sends Links messages to Crawler
- Crawler fetches pages and sends WebPage messages to Extractor
- Extractor extracts data/links and sends ExtractedContent to Saver
- Saver writes pages to PageDb and discovered links to LinkDb

### Database Storage
- **LinkDb**: Stores discovered URLs using sled key-value store
- **PageDb**: Stores crawled pages with extracted data, using SHA256 hashes as keys

## Configuration

Configuration is in TOML format with sections for:
- `seed_urls`: Initial URLs to crawl
- `user_agent`: HTTP user agent string
- `link`: URL filtering rules (allow/deny regex patterns)
- `extractor.patterns`: Data extraction rules per URL pattern

## Important Implementation Details

- The Actor trait signature: `async fn run(&self, rx: mpsc::Receiver<Message>, tx: mpsc::Sender<Message>)`
- Error handling in actors uses `tracing::error!` logging (no Result return)
- Crawler processes URLs directly from messages (no internal queue)
- All actors are wrapped in `Arc` for sharing across threads
- Use `tokio::select!` for concurrent message and timer handling in actors

## Testing Focus Areas

When modifying the actor system:
1. Ensure actors remain immutable after creation
2. Verify message flow between actors
3. Check that natural backpressure works (Crawler doesn't queue URLs)
4. Test graceful shutdown with Stop messages
5. Verify database persistence and retrieval