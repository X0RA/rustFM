use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use std::{
    collections::{HashMap, HashSet},
    time::Instant,
};
use tracing::{debug, info, warn};

use crate::{
    logging::{self, short_id},
    spotify::Spotify,
    store::{Account, Store},
};

pub struct SyncResult {
    pub inserted: usize,
    pages: usize,
    latest: Option<i64>,
}

pub async fn poll(store: &Store, spotify: &Spotify, mut account: Account) -> Result<SyncResult> {
    if account.access.is_empty() || account.expires <= chrono::Utc::now().timestamp() + 600 {
        let token = spotify.refresh(&account.refresh).await?;
        store.save_token(&mut account, token).await?;
    }

    let latest = store.latest_play(&account.email).await?;
    // Spotify's after is exclusive. Replay the last millisecond in case a
    // previous write stopped partway through a group with equal timestamps.
    let mut url = spotify.first_page(latest.map(|at| at.saturating_sub(1)));
    let mut seen = HashSet::new();
    let mut pending = Vec::new();
    let mut retried = false;
    loop {
        ensure!(seen.insert(url.clone()), "repeated Spotify pagination URL");
        let page = match spotify.page(&url, &account.access).await? {
            Some(page) => page,
            None => {
                ensure!(!retried, "Spotify rejected refreshed credentials");
                retried = true;
                let token = spotify.refresh(&account.refresh).await?;
                store.save_token(&mut account, token).await?;
                spotify
                    .page(&url, &account.access)
                    .await?
                    .context("Spotify rejected refreshed credentials")?
            }
        };
        for play in page.items {
            let song = play.document(&account.email)?;
            let at = song.get_datetime("playedAt")?.timestamp_millis();
            if latest.is_none_or(|last| at >= last) {
                pending.push((at, song));
            }
        }
        let Some(next) = page.next else { break };
        url = spotify.next_page(&next)?;
    }
    // Never expose a newer timestamp before all older plays have been saved.
    // A page failure leaves the collection untouched. A write failure leaves
    // a chronological prefix that the next poll can resume from.
    pending.sort_by_key(|(at, _)| *at);
    let mut inserted = 0;
    for (_, song) in pending {
        if store.insert_play(song).await? {
            inserted += 1;
        }
    }
    Ok(SyncResult {
        inserted,
        pages: seen.len(),
        latest,
    })
}

#[derive(Default)]
pub struct Failures(HashMap<String, String>);

impl Failures {
    fn report(&mut self, previous: &Self, id: String, reason: String) {
        if previous.0.get(&id) != Some(&reason) {
            warn!(
                account = %id,
                error = %reason,
                "#{}  ·  {reason}  ·  retrying next poll", short_id(&id)
            );
        }
        self.0.insert(id, reason);
    }

    fn success(&self, id: &str, result: &SyncResult, collection: &str) {
        if self.0.contains_key(id) {
            info!(account = id, "#{}  ·  Account recovered", short_id(id));
        }
        let mode = if result.latest.is_none() {
            "Initial import"
        } else {
            "History synced"
        };
        let pages = result.pages;
        debug!(
            account = id,
            collection,
            pages,
            inserted = result.inserted,
            latest = result.latest,
            "#{}  ·  {mode}  ·  {pages} {}  ·  {} added",
            short_id(id),
            if pages == 1 { "page" } else { "pages" },
            result.inserted
        );
    }
}

pub async fn cycle(
    store: &Store,
    spotify: &Spotify,
    concurrency: usize,
    failures: &mut Failures,
) -> Result<()> {
    let start = Instant::now();
    let rows = store.accounts().await?;
    let total = rows.len();
    // Keep only the current cycle's failures. Removed accounts disappear
    // automatically and returning accounts can warn again.
    let previous = std::mem::take(failures);
    let mut results = stream::iter(rows)
        .map(|row| async move {
            let id = row
                .get_object_id("_id")
                .map(|id| id.to_hex())
                .unwrap_or_else(|_| row.get("_id").map(ToString::to_string).unwrap_or_default());
            let result = match Account::read(&row, &store.cipher) {
                Ok(account) => poll(store, spotify, account).await,
                Err(error) => Err(error),
            };
            (id, result)
        })
        .buffer_unordered(concurrency);
    let mut failed = 0;
    let mut inserted = 0;
    while let Some((id, result)) = results.next().await {
        match result {
            Ok(sync) => {
                inserted += sync.inserted;
                previous.success(&id, &sync, store.songs.name());
            }
            Err(error) => {
                failed += 1;
                // Driver errors can contain document values. Keep them out of logs.
                let reason = if error.is::<mongodb::error::Error>() {
                    "MongoDB operation failed".to_owned()
                } else {
                    error.to_string()
                };
                failures.report(&previous, id, reason);
            }
        }
    }
    logging::summary(total, failed, inserted, start.elapsed());
    Ok(())
}

#[cfg(test)]
mod log_tests {
    use super::*;
    use std::{io::Read, sync::Arc, time::Duration};

    fn sample(json: bool) -> String {
        let (mut read, write) = std::io::pipe().unwrap();
        let subscriber = logging::subscriber(tracing::Level::DEBUG, json, false, Arc::new(write));
        tracing::subscriber::with_default(subscriber, || {
            logging::startup("songs_test", Duration::from_secs(120), 3);
            let id = "0123456789abcdef01234567";
            let reason = "Spotify token refresh failed (HTTP 400)";
            let mut first = Failures::default();
            first.report(&Failures::default(), id.into(), reason.into());
            let mut second = Failures::default();
            second.report(&first, id.into(), reason.into());
            second.success(
                id,
                &SyncResult {
                    inserted: 50,
                    pages: 2,
                    latest: None,
                },
                "songs_test",
            );
            logging::summary(3, 2, 50, Duration::from_millis(5410));
        });
        let mut output = String::new();
        read.read_to_string(&mut output).unwrap();
        output
    }

    #[test]
    fn compact_text_deduplicates_failures_and_reports_recovery() {
        let text = sample(false);
        assert_eq!(text.lines().count(), 5, "{text}");
        assert!(text.contains("2m between polls"));
        assert_eq!(text.matches("HTTP 400").count(), 1);
        assert!(text.contains("#01234567  ·  Account recovered"));
        assert!(text.contains("Initial import  ·  2 pages  ·  50 added"));
        assert!(text.contains("50 new plays  ·  1/3 synced  ·  2 failed  ·  5.41s"));
        assert!(!text.contains("89abcdef"));
        assert!(!text.contains('\x1b'));
    }

    #[test]
    fn json_keeps_structured_fields() {
        let rows: Vec<_> = sample(true)
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .collect();
        assert_eq!(rows[1]["fields"]["account"], "0123456789abcdef01234567");
        assert_eq!(rows[3]["fields"]["pages"], 2);
        assert_eq!(rows[4]["fields"]["inserted"], 50);
        assert_eq!(rows[4]["fields"]["failed"], 2);
    }
}
