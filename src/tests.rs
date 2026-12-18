use futures_util::FutureExt;
use std::{panic::AssertUnwindSafe, time::Duration};

use anyhow::Result;
use mongodb::bson::{self, doc, oid::ObjectId};
use serde_json::{Value, json};
use wiremock::{
    Mock, MockServer, ResponseTemplate,
    matchers::{body_string_contains, header, method, path, query_param, query_param_is_missing},
};

use crate::{
    crypto::TokenCipher,
    models::Play,
    spotify::Spotify,
    store::{Account, HistoryStore, PlayWrite, Store},
    tracker::{OVERLAP_MS, SyncResult, cycle, poll},
};

const EMAIL: &str = "sample@example.test";
const HISTORY: &str = "/v1/me/player/recently-played";
const TIME: i64 = 1767261900123;

fn item(at: &str) -> Value {
    json!({"played_at":at, "track":{
        "id":"abc", "name":"Test song","duration_ms":193000,"explicit":false,
        "artists":[{"id":"one","name":"A"},{"id":"two","name":"B"}],
        "album":{"id":"album","name":"Album","release_date":"1990","release_date_precision":"year",
            "images":[{"url":"cover"}],"artists":[{"name":"A"}]},
        "external_ids":{"isrc":"test-code"},"external_urls":{"spotify":"test-url"}
    },"context":{"type":"playlist","uri":"spotify:playlist:test"}})
}

#[test]
fn compatible_play_ids_and_metadata() -> Result<()> {
    let play: Play = serde_json::from_value(item("2026-01-01T11:05:00.123+01:00"))?;
    let song = play.document(EMAIL)?;
    // Fixtures from the original Bun implementation, including a surrogate pair.
    assert_eq!(song.get_str("_id")?, "wh2l5ijx3iga");
    assert_eq!(
        play.document("J🎶@example.test")?.get_str("_id")?,
        "xxdw40315kts"
    );
    assert_eq!(song.get_datetime("playedAt")?.timestamp_millis(), TIME);
    assert_eq!(song.get_str("artist")?, "A; B");
    assert_eq!(song.get_array("artists")?.len(), 2);
    assert_eq!(song.get_str("albumArt")?, "cover");
    assert_eq!(song.get_i64("durationMs")?, 193000);
    assert!(!song.get_bool("explicit")?);
    assert_eq!(song.get_str("releaseDate")?, "1990");
    assert_eq!(song.get_str("releaseDatePrecision")?, "year");
    assert_eq!(song.get_str("isrc")?, "test-code");
    assert_eq!(song.get_document("context")?.get_str("type")?, "playlist");
    assert!(!song.contains_key("msPlayed"));
    Ok(())
}

#[test]
fn absent_metadata_is_not_inferred() -> Result<()> {
    let mut play: Play = serde_json::from_value(
        json!({"played_at":"2026-01-01T10:05:00Z","track":{"id":"abc"},"context":null}),
    )?;
    let song = play.document(EMAIL)?;
    assert_eq!(song.len(), 4);
    play.track = json!({"id":null,"is_local":true,"name":"demo"});
    assert!(play.document(EMAIL)?.get_bool("isLocal")?);
    play.track = Value::Null;
    assert!(play.document(EMAIL).is_err());
    assert!(serde_json::from_value::<Play>(item("bad")).is_err());
    Ok(())
}

#[test]
fn legacy_token_formats() -> Result<()> {
    let secret = TokenCipher::new("test-secret");
    let plain = TokenCipher::new("");
    let fixture =
        "gcm:010101010101010101010101:30e64a1c8b2e328d8b93:50237e4582846b38a9f46325ebdda5d1";
    assert_eq!(secret.open(fixture)?, "test-token");
    assert_eq!(secret.open(&secret.seal("token")?)?, "token");
    assert_eq!(secret.open("plaintext")?, "plaintext");
    assert_eq!(plain.seal("plaintext")?, "plaintext");
    assert!(plain.open(fixture).is_err());
    assert!(TokenCipher::new("wrong").open(fixture).is_err());
    assert!(secret.open("gcm:00:00:00").is_err());
    let account = Account::read(
        &doc! {"email":EMAIL,"spotifyTokens":{"refreshToken":fixture,"expiresAt":123_i32}},
        &secret,
    )?;
    assert_eq!(account.expires, 123);
    Ok(())
}

fn api(server: &MockServer) -> Result<Spotify> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut spotify = Spotify::new(
        "test".into(),
        "secret".into(),
        Duration::from_secs(3),
        "test".into(),
    )?;
    spotify.use_mock(&server.uri());
    Ok(spotify)
}

#[tokio::test]
async fn rate_limit_and_pagination_guards() -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    assert!(
        spotify
            .next_page("https://other.invalid/v1/me/player/recently-played")
            .is_err()
    );
    assert!(
        spotify
            .next_page(&format!("{}/other", server.uri()))
            .is_err()
    );
    assert!(
        spotify
            .next_page(&format!("{}{HISTORY}#fragment", server.uri()))
            .is_err()
    );
    let with_user = server.uri().replace("http://", "http://user:pass@");
    assert!(spotify.next_page(&format!("{with_user}{HISTORY}")).is_err());
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "0"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(query_param("limit", "50"))
        .and(query_param("after", TIME.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[],"next":null})))
        .expect(1)
        .mount(&server)
        .await;
    let page = spotify
        .page(&spotify.first_page(Some(TIME)), "test")
        .await?
        .unwrap();
    assert!(page.items.is_empty());
    Ok(())
}

// Catch assertion failures too, then drop only this test's randomly named database.
async fn database_test(test: impl AsyncFnOnce(&str, &str) -> Result<()>) -> Result<()> {
    let uri = std::env::var("TEST_MONGO_URL")?;
    let name = format!("rustfm_test_{}", ObjectId::new().to_hex());
    let client = mongodb::Client::with_uri_str(&uri).await?;
    let result = AssertUnwindSafe(test(&uri, &name)).catch_unwind().await;
    let cleanup = client.database(&name).drop().await;
    match result {
        Ok(outcome) => {
            cleanup?;
            outcome
        }
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

#[tokio::test]
#[ignore = "requires a disposable TEST_MONGO_URL"]
async fn mongodb_poll_round_trip() -> Result<()> {
    database_test(round_trip).await
}

async fn round_trip(uri: &str, name: &str) -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    let mut failures = crate::tracker::Failures::default();
    let db = Store::connect(uri, name, "users", "songs", TokenCipher::new("test-secret")).await?;
    db.users.insert_one(doc!{"email":EMAIL,"spotifyTokens":{"accessToken":"stale","refreshToken":"original","expiresAt":4102444800_i64},"lastPlayedAtCursor":TIME+999999}).await?;
    db.users
        .insert_one(doc! {"email":"unregistered@example.test"})
        .await?;
    assert_eq!(db.accounts().await?.len(), 1);
    // Another collection with the same users and a later play is independent.
    let original = Store::connect(
        uri,
        name,
        "users",
        "spotify_songs",
        TokenCipher::new("test-secret"),
    )
    .await?;
    original
        .songs
        .insert_one(doc! {"userEmail": EMAIL, "playedAt":bson::DateTime::from_millis(TIME+999999)})
        .await?;
    assert_eq!(
        original.latest_play(EMAIL, None).await?,
        Some(TIME + 999999)
    );
    assert_eq!(db.latest_play(EMAIL, None).await?, None);
    Mock::given(path(HISTORY))
        .and(header("Authorization", "Bearer stale"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/api/token"))
        .and(body_string_contains("refresh_token=original"))
        .and(header("Authorization", "Basic dGVzdDpzZWNyZXQ="))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"access_token":"valid","refresh_token":"rotated","expires_in":3600}),
        ))
        .expect(1)
        .mount(&server)
        .await;
    let play = item("2026-01-01T10:05:00.123Z");
    let newer = item("2026-01-01T10:09:00.123Z");
    let next = format!("{}{HISTORY}?page=2", server.uri());
    Mock::given(path(HISTORY))
        .and(header("Authorization", "Bearer valid"))
        .and(query_param("limit", "50"))
        .and(query_param_is_missing("after"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"items":[newer],"next":next})),
        )
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(403))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[play,play]})))
        .expect(1)
        .mount(&server)
        .await;
    let account = Account::read(&db.accounts().await?[0], &db.cipher)?;
    assert!(
        poll(&db, &spotify, account, &mut SyncResult::default())
            .await
            .is_err()
    );
    assert_eq!(db.songs.count_documents(doc! {}).await?, 0);
    let row = &db.accounts().await?[0];
    let account = Account::read(row, &db.cipher)?;
    assert_eq!(db.latest_play(EMAIL, None).await?, None);
    assert_eq!(account.refresh, "rotated");
    assert_eq!(account.access, "valid");
    assert!(
        row.get_document("spotifyTokens")?
            .get_str("refreshToken")?
            .starts_with("gcm:")
    );
    cycle(&db, &spotify, 2, &mut failures).await?;
    assert_eq!(db.songs.count_documents(doc! {}).await?, 2);
    assert_eq!(db.latest_play(EMAIL, None).await?, Some(TIME + 240000));
    assert_eq!(
        original.latest_play(EMAIL, None).await?,
        Some(TIME + 999999)
    );
    let user = db.users.find_one(doc! {"email": EMAIL}).await?.unwrap();
    assert_eq!(user.get_i64("lastPlayedAtCursor")?, TIME + 999999);
    server.verify().await;
    server.reset().await;

    // A conflicting ID must not block later plays. Removing the conflict
    // within the overlap lets the next poll fill the gap without overwriting.
    let first = item("2026-01-01T10:12:00.123Z");
    let mut conflict = first.clone();
    conflict["track"]["id"] = json!("second");
    let last = item("2026-01-01T10:15:00.123Z");
    let song = serde_json::from_value::<Play>(conflict.clone())?.document(EMAIL)?;
    let key = song.get_str("_id")?;
    db.songs.insert_one(doc! {"_id":key,"userEmail":"unrelated", "playedAt":bson::DateTime::from_millis(TIME+999999)}).await?;
    for after in [TIME + 240000, TIME + 600000] {
        Mock::given(query_param("after", (after - OVERLAP_MS - 1).to_string()))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"items":[last,first,conflict]})),
            )
            .expect(1)
            .mount(&server)
            .await;
    }
    assert_eq!(cycle(&db, &spotify, 2, &mut failures).await?, 2);
    assert_eq!(db.insert_play(song.clone()).await?, PlayWrite::Conflict);
    assert_eq!(db.latest_play(EMAIL, None).await?, Some(TIME + 600000));
    assert_eq!(
        db.songs
            .find_one(doc! {"_id":key})
            .await?
            .unwrap()
            .get_str("userEmail")?,
        "unrelated"
    );
    db.songs.delete_one(doc! {"_id":key}).await?;
    db.songs
        .update_one(
            doc! {"playedAt":bson::DateTime::from_millis(TIME+420000)},
            doc! {"$set":{"title":"Already saved"}},
        )
        .await?;
    assert_eq!(cycle(&db, &spotify, 2, &mut failures).await?, 1);
    assert_eq!(db.songs.count_documents(doc! {}).await?, 5);
    assert_eq!(
        db.songs
            .count_documents(doc! {"title":"Already saved"})
            .await?,
        1
    );
    assert_eq!(db.latest_play(EMAIL, None).await?, Some(TIME + 600000));
    // Local files must omit songId on new writes, and match older null fields.
    let mut local = item("2026-01-01T10:20:00.000Z");
    local["track"] = json!({"is_local":true,"id":null,"name":"demo"});
    let local_song = serde_json::from_value::<Play>(local.clone())?.document(EMAIL)?;
    let filter = doc! {"_id":local_song.get_str("_id")?};
    assert_eq!(
        db.insert_play(local_song.clone()).await?,
        PlayWrite::Inserted
    );
    assert!(
        !db.songs
            .find_one(filter.clone())
            .await?
            .unwrap()
            .contains_key("songId")
    );
    db.songs
        .update_one(filter, doc! {"$set":{"songId":null}})
        .await?;
    local["track"]["id"] = json!("");
    let empty_id = serde_json::from_value::<Play>(local)?.document(EMAIL)?;
    assert_eq!(local_song, empty_id);
    assert_eq!(db.insert_play(empty_id).await?, PlayWrite::Existing);

    // A concurrent sign-in must win over a stale refresh.
    let mut stale = Account::read(&db.accounts().await?[0], &db.cipher)?;
    db.users
        .update_one(
            doc! {"email":EMAIL},
            doc! {"$set":{"spotifyTokens.refreshToken":"replacement"}},
        )
        .await?;
    assert!(
        db.save_token(
            &mut stale,
            crate::spotify::Token {
                access_token: "ignored".into(),
                refresh_token: Some("stale".into()),
                expires_in: 3600
            }
        )
        .await
        .is_err()
    );
    assert_eq!(
        Account::read(&db.accounts().await?[0], &db.cipher)?.refresh,
        "replacement"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable TEST_MONGO_URL"]
async fn discovers_accounts_and_retries_without_restart() -> Result<()> {
    database_test(discovery).await
}

async fn discovery(uri: &str, name: &str) -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    let mut failures = crate::tracker::Failures::default();
    let db = Store::connect(uri, name, "users", "songs", TokenCipher::new("")).await?;
    cycle(&db, &spotify, 2, &mut failures).await?;
    db.users.insert_many([
        doc!{"email":EMAIL,"spotifyTokens":{"refreshToken":"expired","expiresAt":0}},
        doc!{"email":"b@example.test","spotifyTokens":{"refreshToken":"other","accessToken":"valid","expiresAt":4102444800_i64}},
    ]).await?;
    Mock::given(path("/api/token"))
        .and(body_string_contains("refresh_token=expired"))
        .respond_with(ResponseTemplate::new(400))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/api/token"))
        .and(body_string_contains("refresh_token=expired"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"access_token":"valid","expires_in":3600})),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path(HISTORY))
        .and(header("Authorization", "Bearer valid"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"items":[item("2026-01-01T10:05:00.123Z")]})),
        )
        .expect(3)
        .mount(&server)
        .await;
    cycle(&db, &spotify, 2, &mut failures).await?;
    assert_eq!(
        db.songs
            .count_documents(doc! {"userEmail":"b@example.test"})
            .await?,
        1
    );
    assert_eq!(db.songs.count_documents(doc! {"userEmail":EMAIL}).await?, 0);
    cycle(&db, &spotify, 2, &mut failures).await?;
    assert_eq!(db.songs.count_documents(doc! {}).await?, 2);
    let row = db.users.find_one(doc! {"email":EMAIL}).await?.unwrap();
    let account = Account::read(&row, &db.cipher)?;
    assert_eq!(account.refresh, "expired");
    assert_eq!(account.access, "valid");
    assert_eq!(db.latest_play(EMAIL, None).await?, Some(TIME));
    assert!(!row.contains_key("lastPlayedAtCursor"));
    Ok(())
}

#[derive(Default)]
struct MemoryStore {
    latest: Option<i64>,
    plays: std::cell::RefCell<Vec<bson::Document>>,
    fail_at: Option<usize>,
}

impl HistoryStore for MemoryStore {
    async fn save_token(&self, account: &mut Account, token: crate::spotify::Token) -> Result<()> {
        account.access = token.access_token;
        Ok(())
    }

    async fn insert_play(&self, song: bson::Document) -> Result<PlayWrite> {
        anyhow::ensure!(
            self.fail_at != Some(self.plays.borrow().len()),
            "simulated timeout"
        );
        self.plays.borrow_mut().push(song);
        Ok(PlayWrite::Inserted)
    }

    async fn latest_play(&self, _: &str, through: Option<i64>) -> Result<Option<i64>> {
        Ok(self
            .latest
            .filter(|at| through.is_none_or(|limit| *at <= limit)))
    }
}

fn fixture() -> Result<Account> {
    Account::read(
        &doc! {"email":EMAIL,"spotifyTokens":{"refreshToken":"valid","accessToken":"access","expiresAt":4102444800_i64}},
        &TokenCipher::new(""),
    )
}

#[test]
fn legacy_token_recovery() -> Result<()> {
    let cipher = TokenCipher::new("secret");
    for (expires, expected) in [(bson::Bson::Null, 0), (bson::Bson::Double(123.5), 123)] {
        for bad in ["bad\r\nheader", "gcm:invalid"] {
            let record = doc! {"email":EMAIL,"spotifyTokens":{"accessToken":bad,"refreshToken":"valid","expiresAt":expires.clone()}};
            let account = Account::read(&record, &cipher)?;
            assert!(account.access.is_empty());
            assert_eq!(account.expires, expected);
            assert_eq!(account.refresh, "valid");
        }
    }
    let corrupt = doc! {"email":EMAIL,"spotifyTokens":{"refreshToken":"gcm:invalid"}};
    assert!(Account::read(&corrupt, &cipher).is_err());
    Ok(())
}

#[tokio::test]
async fn late_plays_and_malformed_items_are_isolated() -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    let db = MemoryStore {
        latest: Some(TIME),
        ..Default::default()
    };
    let next = format!("{}{HISTORY}?page=2", server.uri());
    let data = json!({"items":[
        item("2026-01-01T10:06:00.123Z"),
        {"played_at":"2026-01-01T10:01:00.123Z","track":null},
        item("bad"),
        null,
        {"played_at":"2026-01-01T09:40:00.123Z","track":null},
        item("2026-01-01T09:55:00.123Z"),
        item("2026-01-01T09:55:00.122Z")
    ],"next":next});
    Mock::given(query_param("after", (TIME - OVERLAP_MS - 1).to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(data))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(query_param("page", "2"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[],"next":next})))
        .expect(1)
        .mount(&server)
        .await;
    let mut result = SyncResult::default();
    poll(&db, &spotify, fixture()?, &mut result).await?;
    assert_eq!(result.issues.malformed, 3);
    assert_eq!(result.inserted, 2);
    assert_eq!(
        db.plays.borrow()[0]
            .get_datetime("playedAt")?
            .timestamp_millis(),
        TIME - OVERLAP_MS
    );
    Ok(())
}

#[tokio::test]
async fn pagination_stops_without_saving_incomplete_history() -> Result<()> {
    for cycle in [true, false] {
        let server = MockServer::start().await;
        let spotify = api(&server)?;
        let db = MemoryStore::default();
        let base = format!("{}{HISTORY}", server.uri());
        Mock::given(path(HISTORY))
            .respond_with(move |request: &wiremock::Request| {
                let next = if cycle {
                    format!("{base}?limit=50")
                } else {
                    let n = request
                        .url
                        .query_pairs()
                        .find(|(k, _)| k == "page")
                        .map(|(_, v)| v.parse::<u32>().unwrap())
                        .unwrap_or(1);
                    format!("{base}?page={}", n + 1)
                };
                ResponseTemplate::new(200)
                    .set_body_json(json!({"items":[item("2026-01-01T10:01:00Z")],"next":next}))
            })
            .expect(if cycle { 1 } else { 20 })
            .mount(&server)
            .await;
        let error = poll(&db, &spotify, fixture()?, &mut SyncResult::default())
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains(if cycle { "repeated" } else { "limit" })
        );
        assert!(db.plays.borrow().is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn one_refresh_per_poll_even_if_new_credentials_are_rejected() -> Result<()> {
    for expired in [true, false] {
        let server = MockServer::start().await;
        let spotify = api(&server)?;
        let mut account = fixture()?;
        if expired {
            account.expires = 0;
        }
        Mock::given(path("/api/token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({"access_token":"new","expires_in":3600})),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(path(HISTORY))
            .respond_with(ResponseTemplate::new(401))
            .expect(if expired { 1 } else { 2 })
            .mount(&server)
            .await;
        let error = poll(
            &MemoryStore::default(),
            &spotify,
            account,
            &mut SyncResult::default(),
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("rejected refreshed credentials"));
    }
    Ok(())
}

#[tokio::test]
async fn history_retries_server_errors_but_refresh_does_not() -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    Mock::given(path(HISTORY))
        .respond_with(ResponseTemplate::new(502))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path(HISTORY))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[]})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path("/api/token"))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&server)
        .await;
    assert!(
        spotify
            .page(&spotify.first_page(None), "valid")
            .await?
            .is_some()
    );
    assert!(spotify.refresh("original").await.is_err());
    Ok(())
}

#[tokio::test]
async fn cooldown_defers_other_requests_and_limits_retries() -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    Mock::given(path(HISTORY))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "0"))
        .up_to_n_times(3)
        .expect(3)
        .mount(&server)
        .await;
    let url = spotify.first_page(None);
    let first = spotify.page(&url, "a").await.err().unwrap();
    assert!(first.to_string().contains("rate limit exhausted"));
    Mock::given(path(HISTORY))
        .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "99999999"))
        .expect(1)
        .mount(&server)
        .await;
    for access in ["a", "b"] {
        let error = spotify.page(&url, access).await.err().unwrap();
        assert!(error.to_string().contains("cooldown"));
    }
    Ok(())
}

#[tokio::test]
async fn interrupted_history_body_retries_but_invalid_json_does_not() -> Result<()> {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    // Close a 200 response before delivering its advertised content length.
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let host = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        for (size, body) in [(64, "{"), (12, r#"{"items":[]}"#), (1, "{")] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let reply = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n{body}"
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let mut spotify = Spotify::new(
        "test".into(),
        "secret".into(),
        Duration::from_secs(3),
        "test".into(),
    )?;
    spotify.use_mock(&host);
    let url = spotify.first_page(None);
    assert!(spotify.page(&url, "token").await?.unwrap().items.is_empty());
    let error = spotify.page(&url, "token").await.err().unwrap();
    assert!(error.to_string().contains("invalid JSON"));
    server.await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable TEST_MONGO_URL"]
async fn legacy_and_invalid_records_do_not_block_history() -> Result<()> {
    database_test(record_rejections).await
}

async fn record_rejections(uri: &str, name: &str) -> Result<()> {
    let db = Store::connect(uri, name, "users", "songs", TokenCipher::new("")).await?;
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    let past = item("2026-01-01T10:05:00.123Z");
    let legacy = item("2026-01-01T10:06:00.123Z");
    let mut rejected = item("2026-01-01T10:07:00.123Z");
    rejected["track"]["id"] = json!("invalid");
    let later = item("2026-01-01T10:08:00.123Z");
    let saved = serde_json::from_value::<Play>(past)?.document(EMAIL)?;
    let legacy_song = serde_json::from_value::<Play>(legacy.clone())?.document(EMAIL)?;
    let mut as_string = legacy_song.clone();
    as_string.insert("playedAt", "2026-01-01T11:06:00.123+01:00");
    db.songs
        .insert_many([
            saved,
            as_string,
            doc! {"userEmail":EMAIL,"playedAt":bson::DateTime::from_millis(4102444800000_i64)},
        ])
        .await?;
    assert_eq!(db.insert_play(legacy_song).await?, PlayWrite::Existing);
    db.songs
        .client()
        .database(name)
        .run_command(doc! {
            "collMod":"songs","validator":{"songId":{"$ne":"invalid"}}
        })
        .await?;
    Mock::given(query_param("after", (TIME - OVERLAP_MS - 1).to_string()))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"items":[later,rejected,legacy]})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let mut stats = SyncResult::default();
    poll(&db, &spotify, fixture()?, &mut stats).await?;
    assert!(stats.issues.future);
    assert_eq!(stats.issues.conflicts, 0);
    assert_eq!(stats.issues.invalid, 1);
    assert_eq!(stats.inserted, 1);
    assert_eq!(
        db.latest_play(EMAIL, Some(chrono::Utc::now().timestamp_millis()))
            .await?,
        Some(TIME + 180000)
    );
    assert_eq!(db.songs.count_documents(doc! {}).await?, 4);
    Ok(())
}

#[tokio::test]
async fn ambiguous_write_stops_in_order_and_preserves_the_count() -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    let db = MemoryStore {
        fail_at: Some(1),
        ..Default::default()
    };
    Mock::given(path(HISTORY)).respond_with(ResponseTemplate::new(200).set_body_json(json!({
        "items":[item("2026-01-01T10:07:00Z"),item("2026-01-01T10:06:00Z"),item("2026-01-01T10:05:00.123Z")]
    }))).mount(&server).await;
    let mut stats = SyncResult::default();
    assert!(poll(&db, &spotify, fixture()?, &mut stats).await.is_err());
    assert_eq!(stats.inserted, 1);
    assert_eq!(db.plays.borrow().len(), 1);
    assert_eq!(
        db.plays.borrow()[0]
            .get_datetime("playedAt")?
            .timestamp_millis(),
        TIME
    );
    Ok(())
}

#[tokio::test]
async fn shutdown_finishes_current_refresh_and_prevents_the_next() -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    let sent = std::sync::Arc::new(tokio::sync::Notify::new());
    let marker = sent.clone();
    Mock::given(path("/api/token"))
        .respond_with(move |_: &wiremock::Request| {
            marker.notify_one();
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(50))
                .set_body_json(json!({
                    "access_token":"renewed","refresh_token":"rotated","expires_in":3600
                }))
        })
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(path(HISTORY))
        .and(header("Authorization", "Bearer renewed"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"items":[]})))
        .expect(1)
        .mount(&server)
        .await;
    let db = MemoryStore::default();
    let mut account = fixture()?;
    account.expires = 0;
    let mut stats = SyncResult::default();
    let (result, ()) = tokio::join!(poll(&db, &spotify, account, &mut stats), async {
        tokio::time::timeout(Duration::from_secs(3), sent.notified())
            .await
            .unwrap();
        spotify.stop_refreshes();
    });
    result?;
    assert!(spotify.refresh("another").await.is_err());
    Ok(())
}
