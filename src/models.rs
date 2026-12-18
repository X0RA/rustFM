use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use mongodb::bson::{self, Document, doc};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
pub struct Page {
    pub items: Vec<Play>,
    pub next: Option<String>,
}

#[derive(Deserialize)]
pub struct Play {
    pub played_at: String,
    pub track: Value,
    pub context: Option<Value>,
}

fn base36(mut n: u32) -> String {
    let mut digits = Vec::new();
    loop {
        digits.push(char::from_digit(n % 36, 36).unwrap());
        n /= 36;
        if n == 0 {
            return digits.into_iter().rev().collect();
        }
    }
}

// Match JS charCodeAt (UTF-16), signed bitwise overflow and Date.toISOString().
fn play_id(email: &str, id: &str, time: DateTime<Utc>) -> String {
    let iso = time.to_rfc3339_opts(SecondsFormat::Millis, true);
    let mut a = 0_i32;
    let mut b = 0_i32;
    for c in format!("{email}-{id}-{iso}").encode_utf16() {
        a = a.wrapping_mul(31).wrapping_add(c.into());
        b = b.wrapping_mul(127).wrapping_add(c.into());
    }
    base36(a.unsigned_abs()) + &base36(b.unsigned_abs())
}

fn fields(value: &Value, keys: &[&str]) -> Document {
    keys.iter()
        .filter_map(|&key| Some((key.to_owned(), bson::Bson::from(value[key].as_str()?))))
        .collect()
}

fn artists(value: &Value) -> Option<Vec<Document>> {
    Some(
        value
            .as_array()?
            .iter()
            .map(|a| fields(a, &["id", "name", "uri"]))
            .filter(|a| !a.is_empty())
            .collect(),
    )
}

impl Play {
    pub fn document(&self, email: &str) -> Result<Document> {
        let at = DateTime::parse_from_rfc3339(&self.played_at)
            .context("invalid played_at")?
            .with_timezone(&Utc);
        let t = &self.track;
        let album = &t["album"];
        let id = t["id"].as_str().filter(|s| !s.is_empty());
        ensure!(
            id.is_some() || t["is_local"] == true,
            "missing Spotify track ID"
        );
        // Local files can have a null Spotify ID. Bun interpolated it as "null".
        let mut song = doc! {
            "_id": play_id(email, id.unwrap_or("null"), at),
            "userEmail": email,
            "playedAt": bson::DateTime::from_millis(at.timestamp_millis()),
        };
        for (key, value) in [
            ("songId", &t["id"]),
            ("title", &t["name"]),
            ("uri", &t["uri"]),
            ("album", &album["name"]),
            ("albumId", &album["id"]),
            ("albumType", &album["album_type"]),
            ("albumUri", &album["uri"]),
            ("albumArt", &album["images"][0]["url"]),
            ("url", &t["external_urls"]["spotify"]),
            ("releaseDate", &album["release_date"]),
            ("releaseDatePrecision", &album["release_date_precision"]),
            ("isrc", &t["external_ids"]["isrc"]),
        ] {
            if let Some(s) = value.as_str() {
                song.insert(key, s);
            }
        }
        for (key, value) in [
            ("durationMs", &t["duration_ms"]),
            ("trackNumber", &t["track_number"]),
            ("discNumber", &t["disc_number"]),
            ("totalTracks", &album["total_tracks"]),
        ] {
            if let Some(n) = value.as_i64() {
                song.insert(key, n);
            }
        }
        for (key, value) in [("explicit", &t["explicit"]), ("isLocal", &t["is_local"])] {
            if let Some(b) = value.as_bool() {
                song.insert(key, b);
            }
        }
        if let Some(list) = artists(&t["artists"]) {
            let names: Vec<_> = list.iter().filter_map(|a| a.get_str("name").ok()).collect();
            song.insert("artist", names.join("; "));
            song.insert("artists", list);
        }
        if let Some(list) = artists(&album["artists"]) {
            song.insert("albumArtists", list);
        }
        if let Some(context) = &self.context {
            let context = fields(context, &["type", "uri"]);
            if !context.is_empty() {
                song.insert("context", context);
            }
        }
        Ok(song)
    }
}
