use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, stream};
use std::{
    collections::{HashMap, HashSet},
    time::Instant,
};
use tracing::{debug, info, warn};

use crate::{
    logging::{self, short_id},
    models::Play,
    spotify::Spotify,
    store::{Account, HistoryStore, Store},
};

// Revisit the last ten minutes so plays arriving out of order can still be inserted.
pub const OVERLAP_MS: i64 = 10 * 60 * 1000;
const MAX_PAGES: usize = 20;

#[derive(Default)]
pub struct SyncResult {
    pub inserted: usize,
    pub skipped: usize,
    pages: usize,
    latest: Option<i64>,
}

pub async fn poll(
    store: &impl HistoryStore,
    spotify: &Spotify,
    mut account: Account,
    progress: &mut SyncResult,
) -> Result<()> {
    let mut refreshed =
        account.access.is_empty() || account.expires <= chrono::Utc::now().timestamp() + 600;
    if refreshed {
        let token = spotify.refresh(&account.refresh).await?;
        store.save_token(&mut account, token).await?;
    }

    progress.latest = store.latest_play(&account.email).await?;
    let since = progress.latest.map(|at| at.saturating_sub(OVERLAP_MS));
    // Spotify's "after" is exclusive. Include the millisecond at the boundary.
    let mut url = spotify.first_page(since.map(|at| at.saturating_sub(1)));
    let mut seen = HashSet::new();
    let mut pending = Vec::new();
    loop {
        ensure!(
            seen.len() < MAX_PAGES,
            "Spotify history exceeded the {MAX_PAGES}-page limit"
        );
        ensure!(seen.insert(url.clone()), "repeated Spotify pagination URL");
        let page = match spotify.page(&url, &account.access).await? {
            Some(page) => page,
            None => {
                ensure!(!refreshed, "Spotify rejected refreshed credentials");
                refreshed = true;
                let token = spotify.refresh(&account.refresh).await?;
                store.save_token(&mut account, token).await?;
                spotify
                    .page(&url, &account.access)
                    .await?
                    .context("Spotify rejected refreshed credentials")?
            }
        };
        progress.pages += 1;
        if page.items.is_empty() {
            break;
        }
        for item in page.items {
            let Ok(play) = serde_json::from_value::<Play>(item) else {
                progress.skipped += 1;
                continue;
            };
            let at = play.played_at.timestamp_millis();
            if since.is_some_and(|lower| at < lower) {
                continue;
            }
            match play.document(&account.email) {
                Ok(song) => pending.push((at, song)),
                Err(_) => progress.skipped += 1,
            }
        }
        let Some(next) = page.next else { break };
        url = spotify.next_page(&next)?;
    }
    // Never save a newer timestamp before the older valid plays. Progress is
    // owned by the caller so a failed write cannot erase acknowledged counts.
    pending.sort_by_key(|(at, _)| *at);
    for (_, song) in pending {
        if store.insert_play(song).await? {
            progress.inserted += 1;
        }
    }
    Ok(())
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
) -> Result<usize> {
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
            let mut progress = SyncResult::default();
            let result = match Account::read(&row, &store.cipher) {
                Ok(account) => poll(store, spotify, account, &mut progress).await,
                Err(error) => Err(error),
            };
            (id, progress, result)
        })
        .buffer_unordered(concurrency);
    let mut failed = 0;
    let mut inserted = 0;
    while let Some((id, progress, result)) = results.next().await {
        inserted += progress.inserted;
        if progress.skipped > 0 {
            let skipped = progress.skipped;
            let noun = if skipped == 1 { "item" } else { "items" };
            warn!(
                account = %id,
                skipped,
                "#{}  ·  Skipped {skipped} malformed history {noun}", short_id(&id)
            );
        }
        match result {
            Ok(()) => previous.success(&id, &progress, store.songs.name()),
            Err(error) => {
                failed += 1;
                failures.report(&previous, id, error.to_string());
            }
        }
    }
    logging::summary(total, failed, inserted, start.elapsed());
    Ok(inserted)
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
                    skipped: 0,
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
