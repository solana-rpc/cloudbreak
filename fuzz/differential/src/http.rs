//! JSON-RPC transport with a per-endpoint rate limit and a response size cap.

use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::Mutex;

/// What one endpoint answered.
#[derive(Clone, Debug)]
pub enum Reply {
    Json { status: u16, body: Value },
    NotJson { status: u16, snippet: String },
    TooLarge { read: usize },
    Timeout,
    Transport(String),
}

impl Reply {
    /// The JSON-RPC body, when the endpoint sent one.
    pub fn json(&self) -> Option<&Value> {
        match self {
            Reply::Json { body, .. } => Some(body),
            _ => None,
        }
    }
}

/// One endpoint, called at most `rate` times per second.
pub struct Endpoint {
    pub name: String,
    pub url: String,
    client: reqwest::Client,
    max_bytes: usize,
    gap: Duration,
    next: Mutex<Instant>,
}

impl Endpoint {
    pub fn new(name: &str, url: &str, rate: f64, timeout: Duration, max_bytes: usize) -> Self {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .expect("http client");
        Self {
            name: name.to_string(),
            url: url.to_string(),
            client,
            max_bytes,
            gap: Duration::from_secs_f64(1.0 / rate),
            next: Mutex::new(Instant::now()),
        }
    }

    async fn wait_turn(&self) {
        let at = {
            let mut next = self.next.lock().await;
            let at = (*next).max(Instant::now());
            *next = at + self.gap;
            at
        };
        tokio::time::sleep_until(at.into()).await;
    }

    /// Sends `body` and returns the reply and its latency in milliseconds.
    pub async fn send(&self, body: &Value) -> (Reply, u64) {
        self.wait_turn().await;
        let start = Instant::now();
        let reply = self.send_now(body).await;
        (reply, start.elapsed().as_millis() as u64)
    }

    async fn send_now(&self, body: &Value) -> Reply {
        let resp = match self.client.post(&self.url).json(body).send().await {
            Ok(r) => r,
            Err(e) if e.is_timeout() => return Reply::Timeout,
            Err(e) => return Reply::Transport(error_chain(&e)),
        };
        let status = resp.status().as_u16();
        let mut resp = resp;
        let mut buf = Vec::new();
        loop {
            match resp.chunk().await {
                Ok(Some(chunk)) => {
                    buf.extend_from_slice(&chunk);
                    if buf.len() > self.max_bytes {
                        return Reply::TooLarge { read: buf.len() };
                    }
                }
                Ok(None) => break,
                Err(e) if e.is_timeout() => return Reply::Timeout,
                Err(e) => return Reply::Transport(error_chain(&e)),
            }
        }
        match serde_json::from_slice(&buf) {
            Ok(body) => Reply::Json { status, body },
            Err(_) => Reply::NotJson {
                status,
                snippet: String::from_utf8_lossy(&buf[..buf.len().min(300)]).into(),
            },
        }
    }
}

fn error_chain(e: &dyn std::error::Error) -> String {
    let mut out = e.to_string();
    let mut src = e.source();
    while let Some(s) = src {
        out.push_str(": ");
        out.push_str(&s.to_string());
        src = s.source();
    }
    out
}
