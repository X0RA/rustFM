mod crypto;
mod logging;
mod models;
mod spotify;
mod store;
#[cfg(test)]
mod tests;
mod tracker;

use crate::{crypto::TokenCipher, spotify::Spotify, store::Store};
use anyhow::{Context, Result, ensure};
use std::{env, path::Path, time::Duration};
use tokio::time::{Instant, sleep, timeout_at};
use tracing::{error, info, warn};

fn required(key: &str) -> Result<String> {
    env::var(key)
        .ok()
        .filter(|s| !s.trim().is_empty())
        .with_context(|| format!("missing {key}"))
}

fn setting(key: &str, default: &str) -> String {
    env::var(key)
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default.to_owned())
}

fn positive(key: &str, default: u64) -> Result<u64> {
    let n = setting(key, &default.to_string())
        .parse::<u64>()
        .with_context(|| format!("invalid {key}"))?;
    ensure!(n > 0 && n <= u32::MAX.into(), "{key} out of range");
    Ok(n)
}

async fn shutdown() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {
            res=tokio::signal::ctrl_c()=>res?,
            _=term.recv()=>(),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let path = Path::new(".env");
    if path.try_exists()? {
        dotenvy::from_path(path).ok().context("cannot parse .env")?;
    }
    logging::init()?;
    if let Err(e) = start().await {
        error!(error = %e, "rustfm stopped  ·  {e}");
        std::process::exit(1);
    }
    Ok(())
}

async fn start() -> Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let delay = Duration::from_millis(positive("SONG_CHECK_INTERVAL_MS", 120000)?);
    let concurrency = positive("CONCURRENCY_LIMIT", 3)? as usize;
    let spotify = Spotify::new(
        required("SPOTIFY_CLIENT_ID")?,
        required("SPOTIFY_CLIENT_SECRET")?,
        Duration::from_millis(positive("SPOTIFY_REQUEST_TIMEOUT_MS", 10000)?),
        setting("USER_AGENT", concat!("rustfm/", env!("CARGO_PKG_VERSION"))),
    )?;
    let store = Store::connect(
        &required("MONGO_DB_URL")?,
        &required("MONGO_DB_NAME")?,
        &setting("MONGO_USERS_COLLECTION", "spotify_users"),
        &setting("MONGO_SONGS_COLLECTION", "spotify_songs"),
        TokenCipher::new(&setting("TOKEN_CRYPTO_KEY", "")),
    )
    .await?;
    logging::startup(store.songs.name(), delay, concurrency);
    let mut failures = tracker::Failures::default();
    let mut load_failure = None;
    let stop = shutdown();
    tokio::pin!(stop);
    let deadline = loop {
        let cycle = tracker::cycle(&store, &spotify, concurrency, &mut failures);
        tokio::pin!(cycle);
        tokio::select! {
            result = &mut cycle => {
                match result {
                    Ok(_) => {
                        if load_failure.take().is_some() { info!("Account loading recovered"); }
                    }
                    Err(err) => {
                        let reason = err.to_string();
                        if load_failure.as_ref() != Some(&reason) {
                            error!(error = %reason, "{reason}. Retrying next poll.");
                            load_failure = Some(reason);
                        }
                    }
                }
            }
            signal = &mut stop => {
                signal?;
                let deadline = Instant::now() + Duration::from_secs(30);
                spotify.stop_refreshes();
                info!("Finishing the current poll before shutdown");
                if timeout_at(deadline, cycle).await.is_err() {
                    warn!("Shutdown timed out. Unfinished polls will resume from saved plays.");
                }
                break deadline;
            }
        }
        tokio::select! {
            _ = sleep(delay) => (),
            signal = &mut stop => {
                signal?;
                break Instant::now() + Duration::from_secs(30);
            }
        }
    };
    if timeout_at(deadline, store::drain()).await.is_err() {
        warn!("Shutdown deadline reached with pending MongoDB operations");
    }
    info!("rustfm stopped");
    Ok(())
}
