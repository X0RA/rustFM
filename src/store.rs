use anyhow::{Context, Result, ensure};
use futures_util::TryStreamExt;
use mongodb::{
    Client, Collection, IndexModel,
    bson::{Bson, DateTime, Document, doc},
    options::{ClientOptions, IndexOptions},
};
use std::time::Duration;

use crate::{crypto::TokenCipher, spotify::Token};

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

// Bun writes JS numbers. Accept BSON int32, int64 and integral doubles.
fn integer(value: &Bson) -> Result<i64> {
    match value {
        Bson::Int32(n) => Ok((*n).into()),
        Bson::Int64(n) => Ok(*n),
        Bson::Double(n) if n.fract() == 0. && n.abs() < (1_u64 << 53) as f64 => Ok(*n as i64),
        _ => anyhow::bail!("invalid numeric timestamp"),
    }
}

impl Account {
    pub fn read(d: &Document, cipher: &TokenCipher) -> Result<Self> {
        let email = d.get_str("email")?;
        let tokens = d.get_document("spotifyTokens")?;
        let raw = tokens.get_str("refreshToken")?;
        let refresh = cipher.open(raw)?;
        ensure!(
            !email.trim().is_empty() && !refresh.trim().is_empty(),
            "empty account email or refresh token"
        );
        Ok(Self {
            email: email.to_owned(),
            access: cipher.open(tokens.get_str("accessToken").unwrap_or_default())?,
            refresh,
            original_refresh: raw.to_owned(),
            expires: tokens
                .get("expiresAt")
                .map(integer)
                .transpose()?
                .unwrap_or(0),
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
        let mut options = ClientOptions::parse(uri)
            .await
            .ok()
            .context("invalid MongoDB configuration")?;
        options.server_selection_timeout = Some(Duration::from_secs(10));
        let db = Client::with_options(options)?.database(db);
        let users = db.collection(users);
        let songs = db.collection(songs);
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
        Ok(Self {
            users,
            songs,
            cipher,
        })
    }

    pub async fn accounts(&self) -> Result<Vec<Document>> {
        Ok(self
            .users
            .find(doc! {"spotifyTokens.refreshToken":{"$type":"string","$ne":""}})
            .projection(doc! {"email":1,"spotifyTokens":1})
            .await?
            .try_collect()
            .await?)
    }

    pub async fn save_token(&self, account: &mut Account, token: Token) -> Result<()> {
        ensure!(
            !token.access_token.is_empty() && token.expires_in > 0,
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
        let new_raw = rotated
            .as_deref()
            .map(|value| self.cipher.seal(value))
            .transpose()?;
        if let Some(raw) = &new_raw {
            update.insert("spotifyTokens.refreshToken", raw);
        }
        // Don't overwrite credentials replaced by an external sign-in during this poll.
        let result = self.users.update_one(
            doc!{"email":&account.email,"spotifyTokens.refreshToken":&account.original_refresh},
            doc!{"$set":update}).await?;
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

    pub async fn insert_play(&self, mut song: Document) -> Result<bool> {
        let id = song.remove("_id").context("missing play ID")?;
        // A collision must fail the poll instead of silently discarding another play.
        let key = doc! {"_id":id, "userEmail":song.get_str("userEmail")?,
        "playedAt":song.get_datetime("playedAt")?, "songId":song.get("songId").cloned().unwrap_or(Bson::Null)};
        let result = self
            .songs
            .update_one(key, doc! {"$setOnInsert":song})
            .upsert(true)
            .await?;
        Ok(result.upserted_id.is_some())
    }

    pub async fn latest_play(&self, email: &str) -> Result<Option<i64>> {
        let last = self
            .songs
            .find_one(doc! {"userEmail": email, "playedAt": {"$type": "date"}})
            .sort(doc! {"playedAt": -1})
            .projection(doc! {"playedAt": 1, "_id": 0})
            .await?;
        last.map(|row| Ok(row.get_datetime("playedAt")?.timestamp_millis()))
            .transpose()
    }
}
