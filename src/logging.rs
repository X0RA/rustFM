use std::{
    env, fmt,
    io::{self, IsTerminal},
    time::Duration,
};

use anyhow::{Result, bail};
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
        write!(out, "{}", chrono::Local::now().format("%H:%M:%S"))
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
    let layer = output::layer().with_target(false).with_writer(writer);
    let format = if json {
        layer
            .json()
            .with_current_span(false)
            .with_span_list(false)
            .boxed()
    } else {
        layer
            .with_timer(LocalTime)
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
    tracing_subscriber::registry()
        .with(Targets::new().with_target(env!("CARGO_CRATE_NAME"), level))
        .with(format)
}

pub fn init(level: Level, format: &str) -> Result<()> {
    let json = match format.to_ascii_lowercase().as_str() {
        "text" => false,
        "json" => true,
        _ => bail!("LOG_FORMAT must be text or json"),
    };
    let color = io::stdout().is_terminal()
        && env::var_os("NO_COLOR").is_none_or(|s| s.is_empty())
        && env::var("TERM").as_deref() != Ok("dumb");
    subscriber(level, json, color, io::stdout).init();
    Ok(())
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
