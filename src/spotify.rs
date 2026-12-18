use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url, redirect::Policy};
use serde::Deserialize;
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

    async fn send(&self, request: RequestBuilder) -> Result<Response> {
        for attempt in 0..3 {
            // A different account can extend the shared cooldown while we sleep.
            loop {
                let wait = self
                    .rate_limit
                    .lock()
                    .unwrap()
                    .saturating_duration_since(Instant::now());
                if wait.is_zero() {
                    break;
                }
                ensure!(
                    wait <= Duration::from_secs(30),
                    "Spotify cooldown, retry next poll"
                );
                sleep(wait).await;
            }
            let response = request
                .try_clone()
                .context("unrepeatable Spotify request")?
                .send()
                .await;
            match response {
                Ok(r) if r.status() == StatusCode::TOO_MANY_REQUESTS => {
                    let seconds = r
                        .headers()
                        .get("retry-after")
                        .and_then(|h| h.to_str().ok())
                        .and_then(|s| s.parse::<u32>().ok())
                        .unwrap_or(5);
                    let retry = Instant::now() + Duration::from_secs(seconds.into());
                    let mut until = self.rate_limit.lock().unwrap();
                    *until = (*until).max(retry);
                }
                Ok(r) if r.status().is_server_error() => {
                    if attempt == 2 {
                        bail!("Spotify HTTP {}", r.status());
                    }
                    sleep(Duration::from_secs(1 << attempt)).await;
                }
                Ok(r) => return Ok(r),
                Err(e) => {
                    if attempt == 2 || !(e.is_timeout() || e.is_connect() || e.is_request()) {
                        return Err(e.without_url().into());
                    }
                    sleep(Duration::from_secs(1 << attempt)).await;
                }
            }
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
        let response = self.send(request).await?;
        ensure!(
            response.status().is_success(),
            "Spotify token refresh failed (HTTP {})",
            response.status()
        );
        response.json().await.ok().context("invalid token response")
    }

    // A 401 lets the caller refresh credentials and replay this page once.
    pub async fn page(&self, url: &Url, access: &str) -> Result<Option<Page>> {
        let response = self
            .send(self.http.get(url.clone()).bearer_auth(access))
            .await?;
        if response.status() == StatusCode::UNAUTHORIZED {
            return Ok(None);
        }
        ensure!(
            response.status().is_success(),
            "Spotify history request failed (HTTP {})",
            response.status()
        );
        response
            .json()
            .await
            .ok()
            .context("invalid history response")
    }
}
