use std::{
    env, fmt,
    io::{self, IsTerminal},
    time::Duration,
};

use anyhow::{Context, Result, bail};
use tracing::{Level, Subscriber};
use tracing_subscriber::{
    filter::Targets,
    fmt::{
        self as output, MakeWriter,
        format::{Writer, debug_fn},
        time::FormatTime,
    },
    prelude::*,
};

struct LocalTime;

impl FormatTime for LocalTime {
    fn format_time(&self, out: &mut Writer<'_>) -> fmt::Result {
        write!(out, "{}", chrono::Local::now().format("%Y-%m-%d %H:%M:%S"))
    }
}

fn interval(delay: Duration) -> String {
    let millis = delay.as_millis();
    if millis.is_multiple_of(60000) {
        format!("{}m", millis / 60000)
    } else if millis.is_multiple_of(1000) {
        format!("{}s", millis / 1000)
    } else {
        format!("{millis}ms")
    }
}

pub fn short_id(id: &str) -> &str {
    id.get(id.len().saturating_sub(8)..).unwrap_or(id)
}

pub(crate) fn subscriber<W>(level: Level, json: bool, color: bool, writer: W) -> impl Subscriber
where
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    let targets = Targets::new()
        .with_target(env!("CARGO_CRATE_NAME"), level)
        .with_default(level.min(Level::WARN));
    let layer = output::layer().with_writer(writer);
    let format = if json {
        layer
            .json()
            .with_current_span(false)
            .with_span_list(false)
            .boxed()
    } else {
        layer
            .with_timer(LocalTime)
            .with_target(false)
            .with_ansi(color)
            .fmt_fields(debug_fn(|out, field, value| {
                // Text messages already include the useful fields. JSON retains
                // the full structured values for log consumers.
                if field.name() == "message" {
                    let line = format!("{value:?}").replace(char::is_control, " ");
                    write!(out, "{line}")?;
                }
                Ok(())
            }))
            .boxed()
    };
    tracing_subscriber::registry().with(targets).with(format)
}

fn use_json(format: &str, terminal: bool, pm2: bool) -> Result<bool> {
    match format.trim().to_ascii_lowercase().as_str() {
        "" | "text" => Ok(false),
        "auto" => Ok(!terminal && !pm2),
        "json" => Ok(true),
        _ => bail!("LOG_FORMAT must be auto, text or json"),
    }
}

pub fn init() -> Result<()> {
    let level = env::var("LOG_LEVEL").unwrap_or_default();
    let level = match level.trim() {
        "" => Level::INFO,
        value => value.parse().context("Invalid LOG_LEVEL")?,
    };
    // PM2 pipes both streams, but its log viewer is normally read by people.
    let pm2 = env::var_os("pm_id").is_some();
    let terminal = io::stdout().is_terminal();
    let json = use_json(&env::var("LOG_FORMAT").unwrap_or_default(), terminal, pm2)?;
    let color = terminal
        && io::stderr().is_terminal()
        && !pm2
        && env::var_os("NO_COLOR").is_none_or(|s| s.is_empty())
        && env::var("TERM").as_deref() != Ok("dumb");
    let writer = io::stderr.with_max_level(Level::WARN).or_else(io::stdout);
    subscriber(level, json, color, writer).init();
    Ok(())
}

#[test]
fn pm2_uses_text_unless_json_is_explicit() {
    assert!(!use_json("", false, false).unwrap());
    assert!(!use_json("auto", false, true).unwrap());
    assert!(!use_json("auto", true, false).unwrap());
    assert!(use_json("auto", false, false).unwrap());
    assert!(use_json("JSON", false, true).unwrap());
    assert!(!use_json("text", false, false).unwrap());
    assert!(use_json("invalid", true, false).is_err());
}

#[test]
fn text_filters_dependency_noise_and_keeps_warnings_on_one_line() {
    use std::{io::Read, sync::Arc};
    let (mut read, write) = io::pipe().unwrap();
    let logs = subscriber(Level::DEBUG, false, false, Arc::new(write));
    tracing::subscriber::with_default(logs, || {
        tracing::debug!(target: "rustls::client", "TLS handshake");
        tracing::info!(target: "mongodb", "Connection ready");
        tracing::warn!(target: "mongodb", "Connection\nfailed");
        tracing::debug!("Account loaded");
    });
    let mut text = String::new();
    read.read_to_string(&mut text).unwrap();
    assert_eq!(text.lines().count(), 2, "{text}");
    assert!(text.contains("WARN Connection failed"));
    assert!(text.contains("DEBUG Account loaded"));
}

pub fn startup(collection: &str, delay: Duration, concurrency: usize) {
    tracing::info!(
        songs = collection,
        interval_ms = delay.as_millis() as u64,
        concurrency,
        "rustfm started  ·  {collection}  ·  {} between polls  ·  concurrency {concurrency}",
        interval(delay)
    );
}

pub fn summary(total: usize, failed: usize, inserted: usize, skipped: usize, elapsed: Duration) {
    let ok = total - failed;
    let plays = match inserted {
        0 => "No new plays".to_owned(),
        1 => "1 new play".to_owned(),
        n => format!("{n} new plays"),
    };
    let mut status = if total == 0 {
        "No accounts configured".to_owned()
    } else if failed == 0 {
        format!("{ok}/{total} synced")
    } else {
        format!("{ok}/{total} synced  ·  {failed} failed")
    };
    if skipped > 0 {
        status.push_str(&format!("  ·  {skipped} skipped"));
    }
    let duration = if elapsed.as_secs() == 0 {
        format!("{}ms", elapsed.as_millis())
    } else {
        format!("{:.2}s", elapsed.as_secs_f64())
    };
    tracing::info!(
        accounts = total,
        failed,
        inserted,
        skipped,
        elapsed_ms = elapsed.as_millis() as u64,
        "{plays}  ·  {status}  ·  {duration}"
    );
}
