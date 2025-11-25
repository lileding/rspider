use std::fmt;

#[derive(Debug)]
pub enum Error {
    Network(String),
    Database(String),
    Parse(String),
    Config(String),
    Channel(String),
    Lock(String),
    Io(std::io::Error),
    Url(url::ParseError),
    Reqwest(reqwest::Error),
    Sqlite(rusqlite::Error),
    Json(serde_json::Error),
    Toml(toml::de::Error),
    Mailbox(actix::MailboxError),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Network(e) => write!(f, "Network error: {}", e),
            Error::Database(e) => write!(f, "Database error: {}", e),
            Error::Parse(e) => write!(f, "Parse error: {}", e),
            Error::Config(e) => write!(f, "Config error: {}", e),
            Error::Channel(e) => write!(f, "Channel error: {}", e),
            Error::Lock(e) => write!(f, "Lock error: {}", e),
            Error::Io(e) => write!(f, "IO error: {}", e),
            Error::Url(e) => write!(f, "URL error: {}", e),
            Error::Reqwest(e) => write!(f, "Request error: {}", e),
            Error::Sqlite(e) => write!(f, "SQLite error: {}", e),
            Error::Json(e) => write!(f, "JSON error: {}", e),
            Error::Toml(e) => write!(f, "TOML error: {}", e),
            Error::Mailbox(e) => write!(f, "Mailbox error: {}", e),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Error::Io(err)
    }
}

impl From<url::ParseError> for Error {
    fn from(err: url::ParseError) -> Self {
        Error::Url(err)
    }
}

impl From<reqwest::Error> for Error {
    fn from(err: reqwest::Error) -> Self {
        Error::Reqwest(err)
    }
}

impl From<rusqlite::Error> for Error {
    fn from(err: rusqlite::Error) -> Self {
        Error::Sqlite(err)
    }
}

impl From<serde_json::Error> for Error {
    fn from(err: serde_json::Error) -> Self {
        Error::Json(err)
    }
}

impl From<toml::de::Error> for Error {
    fn from(err: toml::de::Error) -> Self {
        Error::Toml(err)
    }
}

impl<T> From<tokio::sync::mpsc::error::SendError<T>> for Error {
    fn from(err: tokio::sync::mpsc::error::SendError<T>) -> Self {
        Error::Channel(format!("Failed to send message: {}", err))
    }
}

impl From<actix::MailboxError> for Error {
    fn from(err: actix::MailboxError) -> Self {
        Error::Mailbox(err)
    }
}

impl<T> From<std::sync::PoisonError<T>> for Error {
    fn from(err: std::sync::PoisonError<T>) -> Self {
        Error::Lock(err.to_string())
    }
}

pub type Result<T> = std::result::Result<T, Error>;