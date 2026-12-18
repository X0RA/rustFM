use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use mongodb::{
    Client, Collection, IndexModel,
    bson::{Bson, DateTime, Document, doc},
    error::{ErrorKind, WriteFailure},
    options::{ClientOptions, IndexOptions},
};
use std::{
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};

use crate::{crypto::TokenCipher, spotify::Token};

const DB_TIMEOUT: Duration = Duration::from_secs(20);
const READ_TIMEOUT: Duration = Duration::from_secs(15);
const SLOT_COUNT: u32 = 32;
static DB_SLOTS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(SLOT_COUNT as usize)));

// A timed-out join may still have a token write in flight. Once polling has
// stopped, acquiring every permit waits for those tasks to release theirs.
pub async fn drain() {
    let _permits = DB_SLOTS.clone().acquire_many_owned(SLOT_COUNT).await;
}

// Driver errors can contain credentials and document values. Only expose categories and codes.
fn database_error(error: mongodb::error::Error) -> String {
    let code = match error.kind.as_ref() {
        ErrorKind::Command(e) => e.code,
        ErrorKind::Write(WriteFailure::WriteError(e)) => e.code,
        ErrorKind::Write(WriteFailure::WriteConcernError(e)) => e.code,
        ErrorKind::Authentication { .. } => return "authentication failed".into(),
        ErrorKind::ServerSelection { .. } => return "server selection failed".into(),
        ErrorKind::Io(_) | ErrorKind::ConnectionPoolCleared { .. } => {
            return "connection interrupted".into();
        }
        ErrorKind::DnsResolve { .. } => return "DNS lookup failed".into(),
        ErrorKind::InvalidArgument { .. } => return "invalid configuration or argument".into(),
        _ => return "driver error".into(),
    };
    let category = match code {
        11000 | 11001 => "duplicate key or conflicting record ID",
        85 | 86 => "index conflict",
        13 | 18 => "access denied",
        50 | 262 => "operation timed out",
        _ => "command failed",
    };
    format!("{category} (code {code})")
}

async fn db_call<T: Send + 'static>(
    label: &'static str,
    task: impl Future<Output = mongodb::error::Result<T>> + Send + 'static,
) -> Result<T> {
    // The driver requires futures to be polled to completion. Time out the join,
    // leaving a bounded number of operations to finish even if the caller exits.
    let deadline = Instant::now() + DB_TIMEOUT;
    let permit = timeout_at(deadline, DB_SLOTS.clone().acquire_owned())
        .await
        .context("MongoDB busy: timed out waiting for a free operation slot")??;
    let handle = tokio::spawn(async move {
        let _permit = permit;
        task.await
    });
    timeout_at(deadline, handle)
        .await
        .with_context(|| format!("MongoDB {label} timed out"))?
        .ok()
        .context("MongoDB task failed")?
        .map_err(|err| anyhow::anyhow!("MongoDB {label}: {}", database_error(err)))
}

pub struct Store {
    pub users: Collection<Document>,
    pub songs: Collection<Document>,
    pub cipher: TokenCipher,
}

pub struct Account {
    pub email: String,
    pub access: String,
    pub refresh: String,
    pub expires: i64,
    original_refresh: String,
}

fn valid_token(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic())
}

impl Account {
    pub fn read(d: &Document, cipher: &TokenCipher) -> Result<Self> {
        let email = d.get_str("email")?;
        let tokens = d.get_document("spotifyTokens")?;
        let raw = tokens.get_str("refreshToken")?;
        let refresh = cipher.open(raw)?;
        ensure!(
            !email.trim().is_empty() && valid_token(&refresh),
            "invalid email or refresh token"
        );
        // A valid refresh token can replace a missing or corrupt access token.
        // Never silently downgrade an encrypted record to plaintext storage.
        let stored = tokens.get_str("accessToken").unwrap_or_default();
        ensure!(
            !stored.starts_with("gcm:") || cipher.enabled(),
            "encrypted tokens require TOKEN_CRYPTO_KEY"
        );
        let access = cipher
            .open(stored)
            .ok()
            .filter(|v| valid_token(v))
            .unwrap_or_default();
        // Legacy JS writers sometimes saved a fractional epoch time or null.
        let expires = match tokens.get("expiresAt") {
            Some(Bson::Int32(n)) => (*n).into(),
            Some(Bson::Int64(n)) => *n,
            Some(Bson::Double(n)) if n.is_finite() && n.abs() < (1_u64 << 53) as f64 => {
                n.floor() as i64
            }
            _ => 0,
        };
        Ok(Self {
            email: email.to_owned(),
            access,
            refresh,
            original_refresh: raw.to_owned(),
            expires,
        })
    }
}

impl Store {
    pub async fn connect(
        uri: &str,
        db: &str,
        users: &str,
        songs: &str,
        cipher: TokenCipher,
    ) -> Result<Self> {
        ensure!(
            users != songs,
            "users and songs collections must be different"
        );
        let uri = uri.to_owned();
        let mut options = db_call(
            "configuration",
            async move { ClientOptions::parse(uri).await },
        )
        .await?;
        options.server_selection_timeout = Some(Duration::from_secs(10));
        let db = Client::with_options(options)
            .map_err(|e| anyhow::anyhow!("MongoDB startup: {}", database_error(e)))?
            .database(db);
        let users = db.collection(users);
        let songs = db.collection(songs);
        let (users, songs) = db_call("index setup", async move {
            users
                .create_index(
                    IndexModel::builder()
                        .keys(doc! {"email":1})
                        .options(IndexOptions::builder().unique(true).build())
                        .build(),
                )
                .await?;
            songs
                .create_index(
                    IndexModel::builder()
                        .keys(doc! {"userEmail":1,"playedAt":-1})
                        .build(),
                )
                .await?;
            Ok((users, songs))
        })
        .await?;
        Ok(Self {
            users,
            songs,
            cipher,
        })
    }

    pub async fn accounts(&self) -> Result<Vec<Document>> {
        let users = self.users.clone();
        db_call("account lookup", async move {
            users
                .find(doc! {"spotifyTokens.refreshToken":{"$type":"string","$ne":""}})
                .max_time(READ_TIMEOUT)
                .projection(doc! {"email":1,"spotifyTokens":1})
                .await?
                .try_collect()
                .await
        })
        .await
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum PlayWrite {
    Inserted,
    Existing,
    Conflict,
    Invalid,
}

// Some legacy plays stored the same instant as an RFC 3339 string.
fn same_play(stored: &Document, incoming: &Document) -> bool {
    let at = match stored.get("playedAt") {
        Some(Bson::DateTime(t)) => t.timestamp_millis(),
        Some(Bson::String(s)) => match chrono::DateTime::parse_from_rfc3339(s) {
            Ok(t) => t.timestamp_millis(),
            Err(_) => return false,
        },
        _ => return false,
    };
    stored.get("userEmail") == incoming.get("userEmail")
        && stored.get_str("songId").unwrap_or_default()
            == incoming.get_str("songId").unwrap_or_default()
        && incoming
            .get_datetime("playedAt")
            .is_ok_and(|t| t.timestamp_millis() == at)
}

// Small boundary for testing the polling loop without a running database.
pub trait HistoryStore {
    async fn save_token(&self, account: &mut Account, token: Token) -> Result<()>;
    async fn insert_play(&self, song: Document) -> Result<PlayWrite>;
    async fn latest_play(&self, email: &str, through: Option<i64>) -> Result<Option<i64>>;
}

impl HistoryStore for Store {
    async fn save_token(&self, account: &mut Account, token: Token) -> Result<()> {
        ensure!(
            valid_token(&token.access_token) && token.expires_in > 0,
            "invalid access token response"
        );
        let expires = chrono::Utc::now()
            .timestamp()
            .checked_add(token.expires_in)
            .context("invalid token expiry")?;
        let mut update = doc! {
            "spotifyTokens.accessToken":self.cipher.seal(&token.access_token)?,
            "spotifyTokens.expiresAt":expires,
            "lastUpdated":DateTime::now()
        };
        let rotated = token.refresh_token.filter(|s| !s.is_empty());
        if let Some(value) = &rotated {
            ensure!(valid_token(value), "invalid refresh token response");
        }
        let new_raw = rotated
            .as_deref()
            .map(|value| self.cipher.seal(value))
            .transpose()?;
        if let Some(raw) = &new_raw {
            update.insert("spotifyTokens.refreshToken", raw);
        }
        // Don't overwrite credentials replaced by an external sign-in during this poll.
        let users = self.users.clone();
        let key =
            doc! {"email":&account.email,"spotifyTokens.refreshToken":&account.original_refresh};
        let result = db_call("token update", async move {
            users.update_one(key, doc! {"$set":update}).await
        })
        .await?;
        ensure!(
            result.matched_count == 1,
            "account credentials changed during refresh"
        );
        if let (Some(plain), Some(raw)) = (rotated, new_raw) {
            account.refresh = plain;
            account.original_refresh = raw;
        }
        account.access = token.access_token;
        account.expires = expires;
        Ok(())
    }

    async fn insert_play(&self, mut song: Document) -> Result<PlayWrite> {
        let id = song.remove("_id").context("missing play ID")?;
        // Match legacy null and absent local IDs without seeding songId:null during upsert.
        let mut key = doc! {"_id":id.clone(), "userEmail":song.get_str("userEmail")?,
        "playedAt":song.get_datetime("playedAt")?};
        if let Some(value) = song.get("songId") {
            key.insert("songId", value.clone());
        } else {
            key.insert(
                "$or",
                vec![
                    doc! {"songId":{"$exists":false}},
                    doc! {"songId":{"$type":"null"}},
                    doc! {"songId":""},
                ],
            );
        }
        let songs = self.songs.clone();
        db_call("play write", async move {
            let result = songs
                .update_one(key, doc! {"$setOnInsert":&song})
                .upsert(true)
                .await;
            let error = match result {
                Ok(r) if r.upserted_id.is_some() => return Ok(PlayWrite::Inserted),
                Ok(_) => return Ok(PlayWrite::Existing),
                Err(e) => e,
            };
            // Only skip known document-specific rejections. An ambiguous write
            // or a database outage must stop the batch before newer timestamps.
            let code = match error.kind.as_ref() {
                ErrorKind::Write(WriteFailure::WriteError(e)) => e.code,
                ErrorKind::Command(e) => e.code,
                _ => return Err(error),
            };
            match code {
                121 => Ok(PlayWrite::Invalid),
                11000 | 11001 => {
                    let existing = songs
                        .find_one(doc! {"_id":id})
                        .projection(doc! {"playedAt":1,"songId":1,"userEmail":1})
                        .max_time(READ_TIMEOUT)
                        .await?;
                    if existing.is_some_and(|row| same_play(&row, &song)) {
                        Ok(PlayWrite::Existing)
                    } else {
                        Ok(PlayWrite::Conflict)
                    }
                }
                _ => Err(error),
            }
        })
        .await
    }

    async fn latest_play(&self, email: &str, through: Option<i64>) -> Result<Option<i64>> {
        let songs = self.songs.clone();
        let mut dates = doc! {"$type":"date"};
        if let Some(limit) = through {
            dates.insert("$lte", DateTime::from_millis(limit));
        }
        let filter = doc! {"userEmail": email, "playedAt": dates};
        let last = db_call("latest play lookup", async move {
            songs
                .find_one(filter)
                .max_time(READ_TIMEOUT)
                .sort(doc! {"playedAt": -1})
                .projection(doc! {"playedAt": 1, "_id": 0})
                .await
        })
        .await?;
        last.map(|row| Ok(row.get_datetime("playedAt")?.timestamp_millis()))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn deadline_returns_without_cancelling_the_driver_task() {
        let (send, mut recv) = tokio::sync::oneshot::channel();
        let result = db_call("test", async move {
            tokio::time::sleep(DB_TIMEOUT + Duration::from_secs(1)).await;
            send.send(()).unwrap();
            Ok(())
        })
        .await;
        assert!(result.unwrap_err().to_string().contains("test timed out"));
        drain().await;
        recv.try_recv().unwrap();
    }
}
