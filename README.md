# rustfm

Syncs recently played Spotify tracks to MongoDB for already-authorized accounts. By default, rustfm reads `spotify_users`, writes to `spotify_songs` and waits **two minutes** between polls.

## Quick start

1. Download your archive from the [**latest release**](https://github.com/X0RA/rustFM/releases/latest), verify it against `SHA256SUMS` and extract it.
2. Reuse your `.env`, or copy [`.env.example`](.env.example) to `.env` and fill in the [required settings](#configuration).
3. Start with [**PM2**](#pm2-and-logging) or run the binary from the extracted directory.

| Platform | Architecture | Run directly |
| --- | --- | --- |
| **Linux** | `x86_64` or `arm64` | `./rustfm` |
| **macOS** | `arm64` (Apple silicon) | `./rustfm` |
| **Windows** | `x86_64` | `.\rustfm.exe` |

> [!IMPORTANT]
> Run **one instance per account set** to avoid competing token refreshes. Reuse the original `TOKEN_CRYPTO_KEY` for encrypted tokens. Leaving it blank stores newly refreshed tokens in plaintext.

## Configuration

Environment variables override `.env` settings. Keep `.env` and logs private.

| Required setting | Value |
| --- | --- |
| `SPOTIFY_CLIENT_ID`, `SPOTIFY_CLIENT_SECRET` | Credentials for the Spotify app that authorized the accounts |
| `MONGO_DB_URL`, `MONGO_DB_NAME` | MongoDB connection string and database containing the accounts |

Each poll loads accounts with `spotifyTokens.refreshToken` and resumes from the latest valid `playedAt` in `MONGO_SONGS_COLLECTION`. A 10-minute overlap catches late plays without duplicates. The worker ignores future timestamps and the legacy `lastPlayedAtCursor` field.

## PM2 and logging

Stop any existing instance first, then run PM2 from the directory containing `ecosystem.config.cjs`.

```sh
pm2 start ecosystem.config.cjs
pm2 logs rustfm --lines 50
pm2 logs rustfm --err       # Warnings and errors only
```

Logs default to `info` in plain text. Use `LOG_LEVEL=debug` for per-account sync details or `LOG_FORMAT=json` for structured logs. Restart with `pm2 restart rustfm` after editing `.env`.

## Build and test

Build with stable Rust to produce the binary in `target/release/`.

```sh
cargo build --release --locked
cargo test --locked
```

For integration tests, point `TEST_MONGO_URL` at a **disposable MongoDB instance** and run `cargo test --locked -- --include-ignored`.

Successful builds on `main` publish a versioned release and move the `latest` tag.
