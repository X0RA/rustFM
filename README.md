# bunFM

A Rust worker that records recently played Spotify tracks in MongoDB. It uses existing
accounts and runs continuously. Registration stays outside this service.

## Run

From this directory, build with stable Rust and run a single instance.

```sh
cargo build --release --locked
./target/release/bunfm
```

For PM2, use `pm2 start ecosystem.config.cjs` after building. The process name is
`bunFM`. Retire the old PM2 entry before switching over so that the two processes
cannot race to refresh the same credentials. The PM2 config sets the working
directory and allows 35 seconds for shutdown.

The worker reads `.env` in its working directory. Process environment variables take
precedence. For a fresh installation, use `.env.example` as a template. Keep the
file private and use the same MongoDB collections, Spotify app credentials and
`TOKEN_CRYPTO_KEY` as the original tracker. A blank key stores new tokens in
plaintext. Encrypted tokens require the original key. The worker accepts both legacy
plaintext and AES-256-GCM tokens. It never prints credentials.

| Setting | Default or purpose |
| --- | --- |
| `MONGO_DB_URL`, `MONGO_DB_NAME` | Required connection string and database |
| `MONGO_USERS_COLLECTION`, `MONGO_SONGS_COLLECTION` | `spotify_users`, `spotify_songs` |
| `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET` | The Spotify application used to authorize these accounts |
| `TOKEN_CRYPTO_KEY` | Optional encryption key |
| `SONG_CHECK_INTERVAL_MS` | 120000 ms between the end of a cycle and the start of the next |
| `CONCURRENCY_LIMIT` | 3 accounts at a time |
| `SPOTIFY_REQUEST_TIMEOUT_MS` | 10000 ms per request |
| `LOG_LEVEL` | info, or debug for per-account details |
| `LOG_FORMAT` | text by default, or json for structured output |
| `USER_AGENT` | Optional HTTP user agent, default bunfm/0.1 |

## Reading the logs

Text output uses local time and the last eight characters of each MongoDB
account ID. Log levels are colored in interactive terminals. Set `NO_COLOR=1`
to disable color. Use `LOG_FORMAT=json` for UTC timestamps, full account IDs
and separate machine-readable fields.

Each poll reports new plays, synced accounts, failures and elapsed time.
A warning appears when an account first fails or the reason changes.
Unchanged failures still count in each summary and retry on every poll.
A recovery message appears when that account succeeds again.

## What gets saved

Each cycle reads accounts with a nonempty `spotifyTokens.refreshToken` and uses
their email, access token and expiry in epoch seconds. The worker refreshes
missing access tokens and those within ten minutes of expiry. It retries a rejected history request once with
fresh credentials. If Spotify returns a replacement refresh token the worker
saves it. Otherwise it keeps the previous one.

Each account resumes from its latest BSON `playedAt` date in the configured
`MONGO_SONGS_COLLECTION`, selected by `userEmail`. For example, switching from
`spotify_songs` to an empty `songs_test` starts a fresh import of the recent plays
that Spotify exposes, up to 50 items per page. Switching back resumes from
`spotify_songs`. The worker ignores and preserves the legacy `lastPlayedAtCursor`
on user records. Both collections still share account credentials.

Spotify's `after` parameter is exclusive, so the worker requests one millisecond
before the latest play. This lets it recover different tracks with identical
timestamps. Deterministic play IDs prevent duplicate inserts. The worker cannot
recover older history that Spotify no longer returns.

A play retains the Bun identifier derived from email, track ID and UTC timestamp,
the BSON date `playedAt`, and the original `userEmail`, `songId`, `title`, `artist`,
`album`, `albumArt` and `url` fields when supplied. Additional fields include

- `artists` and `albumArtists` with individual names, IDs and URIs
- `uri`, `albumId`, `albumUri`, `albumType`, `releaseDate`, `releaseDatePrecision` and `totalTracks`
- `durationMs`, `discNumber`, `trackNumber`, `isrc`, `explicit` and `isLocal`
- `context.type` and `context.uri` when Spotify supplies a playback context

Missing metadata stays absent. Duration is the track length. The worker makes
no estimates of listening time, completion or skips. Existing plays stay untouched.

## Failure handling

Startup ensures the original unique email index and the descending play-time
index per user. The database account needs permission to create indexes, read
users and songs, update credentials and upsert songs.

The worker fetches and validates every page for one account before writing any
plays for that account. It then upserts plays oldest first, leaving existing
records unchanged. If a write fails, the next poll resumes from the latest
successful write. Failed accounts retry on the next cycle. Check repeated warnings for revoked credentials,
malformed plays or conflicting record IDs. A permanently invalid record can hold
back that account's import. Rate limits apply across accounts. SIGTERM and SIGINT
allow an active cycle up to 30 seconds to finish.

## Verification

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

For the two database integration tests, point `TEST_MONGO_URL` at a disposable
MongoDB instance. These tests create randomly named databases, drop them after
successful assertions and use a local mock Spotify server.

```sh
TEST_MONGO_URL=mongodb://127.0.0.1:27017 cargo test --locked -- --include-ignored
```
