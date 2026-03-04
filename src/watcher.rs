use std::path::PathBuf;
use std::time::{Duration, Instant};

use thiserror::Error;

#[derive(Debug, Clone)]
pub struct WatchEvent {
    pub path: String,
    pub kind: WatchEventKind,
}

#[derive(Debug, Clone)]
pub enum WatchEventKind {
    Modified,
    Created,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    Connected,
    Degraded,
    Lost,
}

#[derive(Debug, Error)]
pub enum WatchError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("connection failed: {0}")]
    Connection(String),

    #[error("unsupported protocol: {0}")]
    UnsupportedProtocol(String),

    #[error("invalid url: {0}")]
    InvalidUrl(String),

    #[error("notify error: {0}")]
    Notify(String),

    #[error("ssh error: {0}")]
    Ssh(String),

    #[error("ftp error: {0}")]
    Ftp(String),

    #[error("http error: {0}")]
    Http(String),
}

#[derive(Debug, Clone)]
pub struct WatchOptions {
    pub debounce: Duration,
    pub poll_interval: Duration,
    pub loss_timeout: Duration,
    pub password: Option<String>,
    pub key_path: Option<PathBuf>,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            debounce: Duration::from_secs(2),
            poll_interval: Duration::from_secs(5),
            loss_timeout: Duration::from_secs(30),
            password: None,
            key_path: None,
        }
    }
}

pub trait PathWatcher {
    fn poll(&mut self) -> Result<Vec<WatchEvent>, WatchError>;
    fn read(&mut self, path: &str) -> Result<Vec<u8>, WatchError>;
    fn has_pending(&self) -> bool;
    fn connection_state(&self) -> ConnectionState;
}

pub(crate) struct PollingState {
    last_poll: Instant,
    poll_interval: Duration,
    loss_timeout: Duration,
    last_success: Instant,
    pending: Vec<WatchEvent>,
}

impl PollingState {
    pub(crate) fn new(options: &WatchOptions) -> Self {
        Self {
            last_poll: Instant::now() - options.poll_interval,
            poll_interval: options.poll_interval,
            loss_timeout: options.loss_timeout,
            last_success: Instant::now(),
            pending: Vec::new(),
        }
    }

    pub(crate) fn should_poll(&mut self) -> bool {
        if self.last_poll.elapsed() < self.poll_interval {
            return false;
        }
        self.last_poll = Instant::now();
        true
    }

    pub(crate) fn mark_success(&mut self) {
        self.last_success = Instant::now();
    }

    pub(crate) fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    pub(crate) fn connection_state(&self) -> ConnectionState {
        let elapsed = self.last_success.elapsed();
        if elapsed < self.poll_interval * 2 {
            ConnectionState::Connected
        } else if elapsed < self.loss_timeout {
            ConnectionState::Degraded
        } else {
            ConnectionState::Lost
        }
    }

    pub(crate) fn push(&mut self, event: WatchEvent) {
        self.pending.push(event);
    }

    pub(crate) fn take_pending(&mut self) -> Vec<WatchEvent> {
        std::mem::take(&mut self.pending)
    }
}
