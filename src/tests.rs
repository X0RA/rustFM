use std::time::Duration;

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
    store::{Account, Store},
    tracker::{cycle, poll},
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
    play.track = json!({"id":"abc"});
    play.played_at = "bad".into();
    assert!(play.document(EMAIL).is_err());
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

#[tokio::test]
#[ignore = "requires a disposable TEST_MONGO_URL"]
async fn mongodb_poll_round_trip() -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    let mut failures = crate::tracker::Failures::default();
    let uri = std::env::var("TEST_MONGO_URL")?;
    let name = format!("bunfm_test_{}", ObjectId::new().to_hex());
    let db = Store::connect(
        &uri,
        &name,
        "users",
        "songs",
        TokenCipher::new("test-secret"),
    )
    .await?;
    db.users.insert_one(doc!{"email":EMAIL,"spotifyTokens":{"accessToken":"stale","refreshToken":"original","expiresAt":4102444800_i64},"lastPlayedAtCursor":TIME+999999}).await?;
    db.users
        .insert_one(doc! {"email":"unregistered@example.test"})
        .await?;
    assert_eq!(db.accounts().await?.len(), 1);
    // Another collection with the same users and a later play is independent.
    let original = Store::connect(
        &uri,
        &name,
        "users",
        "spotify_songs",
        TokenCipher::new("test-secret"),
    )
    .await?;
    original
        .songs
        .insert_one(doc! {"userEmail": EMAIL, "playedAt":bson::DateTime::from_millis(TIME+999999)})
        .await?;
    assert_eq!(original.latest_play(EMAIL).await?, Some(TIME + 999999));
    assert_eq!(db.latest_play(EMAIL).await?, None);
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
    assert!(poll(&db, &spotify, account).await.is_err());
    assert_eq!(db.songs.count_documents(doc! {}).await?, 0);
    let row = &db.accounts().await?[0];
    let account = Account::read(row, &db.cipher)?;
    assert_eq!(db.latest_play(EMAIL).await?, None);
    assert_eq!(account.refresh, "rotated");
    assert_eq!(account.access, "valid");
    assert!(
        row.get_document("spotifyTokens")?
            .get_str("refreshToken")?
            .starts_with("gcm:")
    );
    cycle(&db, &spotify, 2, &mut failures).await?;
    assert_eq!(db.songs.count_documents(doc! {}).await?, 2);
    assert_eq!(db.latest_play(EMAIL).await?, Some(TIME + 240000));
    assert_eq!(original.latest_play(EMAIL).await?, Some(TIME + 999999));
    let user = db.users.find_one(doc! {"email": EMAIL}).await?.unwrap();
    assert_eq!(user.get_i64("lastPlayedAtCursor")?, TIME + 999999);
    server.verify().await;
    server.reset().await;

    // Fail in the middle of a newest-first page. Even the track at the
    // same timestamp as the last successful write must be recoverable.
    let first = item("2026-01-01T10:12:00.123Z");
    let mut conflict = first.clone();
    conflict["track"]["id"] = json!("second");
    let last = item("2026-01-01T10:15:00.123Z");
    let song = serde_json::from_value::<Play>(conflict.clone())?.document(EMAIL)?;
    let key = song.get_str("_id")?;
    db.songs.insert_one(doc! {"_id":key,"userEmail":"unrelated", "playedAt":bson::DateTime::from_millis(TIME+999999)}).await?;
    for after in [TIME + 240000, TIME + 420000] {
        Mock::given(query_param("after", (after - 1).to_string()))
            .respond_with(
                ResponseTemplate::new(200).set_body_json(json!({"items":[last,first,conflict]})),
            )
            .expect(1)
            .mount(&server)
            .await;
    }
    assert!(poll(&db, &spotify, account).await.is_err());
    assert_eq!(db.latest_play(EMAIL).await?, Some(TIME + 420000));
    db.songs.delete_one(doc! {"_id":key}).await?;
    db.songs
        .update_one(
            doc! {"playedAt":bson::DateTime::from_millis(TIME+420000)},
            doc! {"$set":{"title":"Already saved"}},
        )
        .await?;
    let account = Account::read(&db.accounts().await?[0], &db.cipher)?;
    assert_eq!(poll(&db, &spotify, account).await?.inserted, 2);
    assert_eq!(db.songs.count_documents(doc! {}).await?, 5);
    assert_eq!(
        db.songs
            .count_documents(doc! {"title":"Already saved"})
            .await?,
        1
    );
    assert_eq!(db.latest_play(EMAIL).await?, Some(TIME + 600000));
    db.users.client().database(&name).drop().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable TEST_MONGO_URL"]
async fn discovers_accounts_and_retries_without_restart() -> Result<()> {
    let server = MockServer::start().await;
    let spotify = api(&server)?;
    let mut failures = crate::tracker::Failures::default();
    let uri = std::env::var("TEST_MONGO_URL")?;
    let name = format!("bunfm_test_{}", ObjectId::new().to_hex());
    let db = Store::connect(&uri, &name, "users", "songs", TokenCipher::new("")).await?;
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
    assert_eq!(db.latest_play(EMAIL).await?, Some(TIME));
    assert!(!row.contains_key("lastPlayedAtCursor"));
    db.users.client().database(&name).drop().await?;
    Ok(())
}
