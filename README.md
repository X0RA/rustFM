# rustfm

A Rust worker that records recently played Spotify tracks in MongoDB. It uses existing
accounts and runs continuously. Registration stays outside this service.

## Download and run

Each push to `main` publishes a [GitHub Release](https://github.com/X0RA/rustFM/releases/latest)
after the tests and all five builds pass. The tag includes the build number and
the first eight characters of the commit SHA.

Choose the ZIP for Windows x86-64 or the tar.gz for Linux or macOS on x86-64
or ARM64. On a Mac, use ARM64 for Apple Silicon and x86-64 for Intel.
Compare the archive's SHA-256 hash with the release's `SHA256SUMS` before extracting.
Each archive contains the executable, this README, and `.env.example`.

Create or reuse your private `.env` in the extracted directory, then run
`./rustfm` there (or `.\rustfm.exe` in PowerShell). When upgrading, stop the
old process before starting the new one.

## Build from source

From this directory, build with stable Rust and run a single instance.

```sh
cargo build --release --locked
./target/release/rustfm
```

For PM2, use `pm2 start ecosystem.config.cjs` after building. The process name is
`rustfm`. Retire the old PM2 entry before switching over so that the two processes
cannot race to refresh the same credentials. The PM2 config sets the working
directory and allows 35 seconds for shutdown.

## Configuration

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
| `USER_AGENT` | Optional HTTP user agent, default rustfm/0.1 |

## Reading the logs

Text output uses local time and the last eight characters of each MongoDB
account ID. Log levels are colored in interactive terminals. Set `NO_COLOR=1`
to disable color. Use `LOG_FORMAT=json` for UTC timestamps, full account IDs
and separate machine-readable fields.

Each poll reports confirmed inserts, synced accounts, failures and elapsed time.
Confirmed writes still count if that account fails later in the same poll.
The summary counts skipped items on each poll, including repeated items in
the overlap. Warnings appear when the count for a particular reason changes
to a nonzero value. The logs omit the contents of rejected documents.
A warning appears when an account first fails or the reason changes.
Unchanged failures still count in each summary and retry on every poll.
A recovery message appears when that account succeeds again.

## What gets saved

Each cycle loads accounts with a nonempty `spotifyTokens.refreshToken`. The
worker refreshes missing or invalid access tokens and those within ten minutes
of expiry. Expiry uses epoch seconds, including legacy fractional values.
A missing or null expiry triggers a refresh. If Spotify rejects an existing
access token, the worker refreshes and retries that page once. An account
gets at most one refresh per poll. Revoked refresh tokens still require a new
sign-in outside this service.

The worker saves a rotated refresh token only if the stored refresh token
still matches the one read at the start of the poll. It keeps the original
refresh token when Spotify omits a replacement.

Each account resumes from its latest BSON `playedAt` date in the configured
`MONGO_SONGS_COLLECTION`, selected by `userEmail`. For example, switching from
`spotify_songs` to an empty `songs_test` starts a fresh import of the recent plays
that Spotify exposes, up to 50 items per page. Switching back resumes from
`spotify_songs`. The worker ignores and preserves the legacy `lastPlayedAtCursor`
on user records. Both collections still share account credentials.

Future-dated plays are left in place and ignored when choosing the resume
point. The worker warns once and uses the newest play at or before the
current time. If none exists, it requests the available recent history.

The worker rechecks the ten minutes leading up to the latest eligible play,
including both endpoints. This covers late arrivals and plays sharing a timestamp.
Deterministic IDs ensure that replays of saved records leave them unchanged.
Plays that arrive outside this window or disappear from Spotify's recent
history before polling may still be missed.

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

The worker reads all pages before writing plays for an account. An empty page
ends pagination. A repeated URL, unexpected endpoint, request failure or a
chain longer than 20 pages stops that poll without committing a partial page
sequence. Individual malformed items are skipped. Valid plays are upserted
oldest first so the next poll can resume after an interrupted write.

On a duplicate key, the worker checks whether the saved document represents
the same play, including legacy timestamps stored as RFC 3339 strings. It
leaves matching plays alone and skips conflicting keys or documents rejected
by MongoDB validation so later plays can still be saved. Skipped plays can be
retried while they remain in the overlap. Fix the underlying data or validation
rule promptly to avoid a gap. Other write errors stop that account's batch.

MongoDB reads have a 15-second server execution limit. The overall wait
limit is 20 seconds, including the wait for an available operation slot.
In-flight requests may finish later, with at most 32 outstanding. A slot
timeout has a separate log message.

Spotify requests have up to three attempts. History reads retry transient
failures, including interrupted response bodies. Token refreshes avoid immediate
retries after ambiguous failures because the token may already have rotated.
Rate limits apply across accounts. The worker bounds the shared cooldown to
1–600 seconds and defers waits over 30 seconds to the next cycle. SIGTERM and
SIGINT stop new token refreshes and allow up to 30 seconds total for the
current poll and outstanding database operations to finish. A forced shutdown
or a stalled token write past this deadline can still require a new sign-in.

## Verification

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

For the database integration tests, point `TEST_MONGO_URL` at a disposable
MongoDB instance. These tests use a local mock Spotify server and randomly
named databases. They attempt cleanup on success, errors and assertion panics.

```sh
TEST_MONGO_URL=mongodb://127.0.0.1:27017 cargo test --locked -- --include-ignored
```
