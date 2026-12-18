use std::{
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Method, RequestBuilder, StatusCode, Url, redirect::Policy};
use serde::{Deserialize, de::DeserializeOwned};
use tokio::time::sleep;

use crate::models::Page;

#[derive(Deserialize)]
pub struct Token {
    pub access_token: String,
    pub expires_in: i64,
    pub refresh_token: Option<String>,
}

pub struct Spotify {
    http: Client,
    id: String,
    secret: String,
    history: Url,
    token_url: Url,
    rate_limit: Mutex<Instant>,
    stopping: AtomicBool,
}

impl Spotify {
    pub fn new(id: String, secret: String, timeout: Duration, agent: String) -> Result<Self> {
        Ok(Self {
            http: Client::builder()
                .timeout(timeout)
                .redirect(Policy::none())
                .user_agent(agent)
                .build()?,
            id,
            secret,
            history: Url::parse("https://api.spotify.com/v1/me/player/recently-played")?,
            token_url: Url::parse("https://accounts.spotify.com/api/token")?,
            rate_limit: Mutex::new(Instant::now()),
            stopping: AtomicBool::new(false),
        })
    }

    #[cfg(test)]
    pub fn use_mock(&mut self, host: &str) {
        self.history = Url::parse(&format!("{host}/v1/me/player/recently-played")).unwrap();
        self.token_url = Url::parse(&format!("{host}/api/token")).unwrap();
    }

    pub fn first_page(&self, cursor: Option<i64>) -> Url {
        let mut url = self.history.clone();
        url.query_pairs_mut().append_pair("limit", "50");
        if let Some(after) = cursor {
            url.query_pairs_mut()
                .append_pair("after", &after.to_string());
        }
        url
    }

    pub fn next_page(&self, link: &str) -> Result<Url> {
        let url = Url::parse(link)?;
        ensure!(
            url.origin() == self.history.origin()
                && url.path() == self.history.path()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none(),
            "unexpected history pagination URL"
        );
        Ok(url)
    }

    pub fn stop_refreshes(&self) {
        self.stopping.store(true, Ordering::Relaxed);
    }

    async fn wait_for_cooldown(&self) -> Result<()> {
        // Other requests can extend this shared deadline. Bound our total wait.
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let until = *self.rate_limit.lock().unwrap();
            let wait = until.saturating_duration_since(Instant::now());
            if wait.is_zero() {
                return Ok(());
            }
            ensure!(until <= deadline, "Spotify cooldown, retry next poll");
            sleep(wait + Duration::from_millis(rand::random_range(0..=200))).await;
        }
    }

    async fn send<T: DeserializeOwned>(&self, builder: RequestBuilder) -> Result<Option<T>> {
        let request = builder.build().ok().context("invalid Spotify request")?;
        let history = request.method() == Method::GET;
        let action = if history {
            "history request"
        } else {
            "token refresh"
        };
        // Only GETs are safe to retry after an ambiguous failure. A refresh
        // token may already have rotated if we lost the POST response.
        for attempt in 0..3 {
            self.wait_for_cooldown().await?;
            // Finish any refresh already sent, but never start a new rotation
            // during the shutdown grace period, including after a cooldown.
            ensure!(
                history || !self.stopping.load(Ordering::Relaxed),
                "token refresh deferred during shutdown"
            );
            let req = request
                .try_clone()
                .context("unrepeatable Spotify request")?;
            let response = self.http.execute(req).await;
            let failure = match response {
                Ok(r) if r.status() == StatusCode::TOO_MANY_REQUESTS => {
                    let delay =
                        retry_delay(r.headers().get("retry-after").and_then(|h| h.to_str().ok()));
                    let mut until = self.rate_limit.lock().unwrap();
                    *until = (*until).max(Instant::now() + delay);
                    continue;
                }
                Ok(r) if history && r.status() == StatusCode::UNAUTHORIZED => return Ok(None),
                Ok(r) if !r.status().is_success() => {
                    if !history || !r.status().is_server_error() || attempt == 2 {
                        bail!("Spotify {action} failed (HTTP {})", r.status());
                    }
                    None
                }
                Ok(r) => match r.bytes().await {
                    Ok(bytes) => {
                        let decoded = serde_json::from_slice(&bytes).ok().with_context(|| {
                            format!("Spotify {action} returned invalid JSON or fields")
                        })?;
                        return Ok(Some(decoded));
                    }
                    Err(e) => Some(e),
                },
                Err(e) => Some(e),
            };
            if let Some(error) = failure
                && (attempt == 2 || (!history && !error.is_connect()))
            {
                let reason = if error.is_timeout() {
                    "timed out"
                } else if error.is_connect() {
                    "could not connect"
                } else {
                    "connection or response body interrupted"
                };
                bail!("Spotify {action} {reason}");
            }
            sleep(Duration::from_secs(1 << attempt)).await;
        }
        bail!("Spotify rate limit exhausted")
    }

    pub async fn refresh(&self, refresh_token: &str) -> Result<Token> {
        let request = self
            .http
            .post(self.token_url.clone())
            .basic_auth(&self.id, Some(&self.secret))
            .form(&[
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token),
            ]);
        self.send(request).await?.context("missing token response")
    }

    // A 401 lets the caller refresh credentials and replay this page once.
    pub async fn page(&self, url: &Url, access: &str) -> Result<Option<Page>> {
        self.send(self.http.get(url.clone()).bearer_auth(access))
            .await
    }
}

fn retry_delay(header: Option<&str>) -> Duration {
    let seconds = header
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(5);
    Duration::from_secs(seconds.clamp(1, 600))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cooldown_bounds() {
        assert_eq!(retry_delay(Some("  24 ")).as_secs(), 24);
        assert_eq!(retry_delay(Some("0")).as_secs(), 1);
        assert_eq!(retry_delay(Some("4294967295")).as_secs(), 600);
        assert_eq!(retry_delay(Some("unknown")).as_secs(), 5);
    }
}
