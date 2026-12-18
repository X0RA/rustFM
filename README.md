# rustfm

A Rust worker that continuously saves recently played Spotify tracks to MongoDB for existing authorized accounts. Account registration and OAuth sign-in stay outside this service.

## Quick start

Download your archive from the [latest GitHub release](https://github.com/X0RA/rustFM/releases/latest). Each successful push to `main` publishes a versioned release such as `v0.1.0` and moves the `latest` tag.

| Platform | Architecture | Run after setup |
| --- | --- | --- |
| Linux | `x86_64` or `arm64` | `./rustfm` |
| macOS | `arm64` for Apple Silicon or `x86_64` for Intel | `./rustfm` |
| Windows | `x86_64` | `.\rustfm.exe` in PowerShell |

1. Verify the archive against `SHA256SUMS` and extract it.
2. Copy `.env.example` to `.env` and fill in the settings below, or reuse your existing `.env`.
3. Run the command for your platform from the extracted directory.

Run only **one instance** per account set. Stop any older process before upgrading or switching over so workers cannot race to refresh Spotify tokens.

## Configuration

`rustfm` reads `.env` from its working directory. Process environment variables take precedence. Keep `.env` private.

| Required settings | What to use |
| --- | --- |
| `MONGO_DB_URL`, `MONGO_DB_NAME` | MongoDB connection string and database containing the accounts |
| `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET` | Credentials for the Spotify app that authorized those accounts |

**Reuse the original `TOKEN_CRYPTO_KEY`** to read encrypted tokens. Leaving the key blank stores newly refreshed tokens in plaintext.

By default, rustfm reads `spotify_users`, writes to `spotify_songs`, and waits two minutes between polls. See `.env.example` for collection names, timing, concurrency, and logging options.

## Resume behavior

Each poll loads accounts with a `spotifyTokens.refreshToken` and resumes from each account's latest `playedAt` in `MONGO_SONGS_COLLECTION` (ignoring future-dated plays and legacy `lastPlayedAtCursor`). A 10-minute overlap window catches late arrivals, while deterministic IDs keep saved plays unchanged.

## Build and test from source

Build and run with stable Rust.

```sh
cargo build --release --locked
./target/release/rustfm
```

For PM2, run `pm2 start ecosystem.config.cjs` after building. Stop any previous instance first.

The second test command includes integration tests. Point `TEST_MONGO_URL` at a disposable MongoDB instance.

```sh
cargo test --locked
TEST_MONGO_URL=mongodb://127.0.0.1:27017 cargo test --locked -- --include-ignored
```
