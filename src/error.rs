use std::fmt;

#[derive(Debug)]
pub enum Error {
    Network(String),
    Database(String),
    Parse(String),
    Config(String),
    Io(std::io::Error),
    Url(url::ParseError),
    Reqwest(reqwest::Error),
    Sled(sled::Error),
    Toml(toml::de::Error),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Network(e) => write!(f, "Network error: {}", e),
            Error::Database(e) => write!(f, "Database error: {}", e),
            Error::Parse(e) => write!(f, "Parse error: {}", e),
            Error::Config(e) => write!(f, "Config error: {}", e),
            Error::Io(e) => write!(f, "IO error: {}", e),
            Error::Url(e) => write!(f, "URL error: {}", e),
            Error::Reqwest(e) => write!(f, "Request error: {}", e),
            Error::Sled(e) => write!(f, "Sled error: {}", e),
            Error::Toml(e) => write!(f, "TOML error: {}", e),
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

impl From<sled::Error> for Error {
    fn from(err: sled::Error) -> Self {
        Error::Sled(err)
    }
}

impl From<toml::de::Error> for Error {
    fn from(err: toml::de::Error) -> Self {
        Error::Toml(err)
    }
}

pub type Result<T> = std::result::Result<T, Error>;