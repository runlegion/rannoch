#![warn(missing_docs)]
//! Every event rannoch writes also goes to a log file. The log sits on the event, not in a flow:
//! an app opts in by wrapping its append in a [`Log`] with the log file's path from its settings,
//! and putting the `Log` in rannoch's `Config` as its append, as in
//! `Log::new(Events::new(conn, signal), path)`. After the append it wraps commits a batch, the
//! `Log` writes each event of the batch to the file as one JSON line: `{"id": .., "source": ..,
//! "ty": .., "data": .., "run_at": .., "status": ..}`.
//!
//! The `[events-log]` section of the app's settings may set `path`; when it does, that path
//! replaces the one passed to [`Log::new`]. The log reads its section when it is built, so an app
//! that sets it loads its settings first, with `rannoch_settings::load`.
//!
//! Each lane turns the log on or off with `events_log` in its `[lane.<name>]` section: the log
//! writes none of the events of a lane with `events_log = false`. A lane with no setting keeps the
//! log on. An event's lane is the one the broker puts it in: the scheduled lane when it has a
//! `run_at`, else the lane its `ty` is listed in, else the default lane.

use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;

use chrono::SecondsFormat;
use rannoch_core::{Append, Error, Event};
use serde::{Deserialize, Serialize};
use serde_json::json;

/// The `[events-log]` section of the app's settings.
#[derive(Debug, Default, Deserialize)]
struct Settings {
    /// The log file's path, in place of the one passed to [`Log::new`].
    path: Option<PathBuf>,
}

/// What the log reads of one `[lane.<name>]` section of the app's settings.
#[derive(Debug, Deserialize)]
#[serde(default)]
struct Lane {
    /// The `ty` values whose events go to the lane.
    tys: Vec<u16>,
    /// Whether the lane's events are written to the log: on by default.
    events_log: bool,
}

impl Default for Lane {
    fn default() -> Self {
        Self {
            tys: Vec::new(),
            events_log: true,
        }
    }
}

/// The app's append, with each event of each batch it commits also written to the file at its
/// path.
#[derive(Debug)]
pub struct Log<A> {
    append: A,
    path: PathBuf,
    /// The `[lane.<name>]` sections, by name.
    lanes: BTreeMap<String, Lane>,
}

impl<A> Log<A> {
    /// `append`, with each event of each batch it commits written to the file at `path`, which
    /// is created when it is not there. The `[events-log]` section's `path`, when set, replaces
    /// `path`. The events of a lane whose section sets `events_log = false` are not written.
    #[must_use]
    pub fn new(append: A, path: PathBuf) -> Self {
        let path = rannoch_settings::section::<Settings>("events-log")
            .path
            .unwrap_or(path);
        let lanes = rannoch_settings::section("lane");
        Self {
            append,
            path,
            lanes,
        }
    }

    /// Whether `event`'s lane writes it to the log.
    fn logs<T: Copy + Into<u16>, D>(&self, event: &Event<T, D>) -> bool {
        let ty: u16 = event.ty.into();
        let lane = if event.run_at.is_some() {
            self.lanes.get("scheduled")
        } else {
            let listed = self.lanes.values().find(|lane| lane.tys.contains(&ty));
            listed.or_else(|| self.lanes.get("default"))
        };
        lane.is_none_or(|lane| lane.events_log)
    }

    /// Writes each event of `batch` whose lane logs it to the file as one JSON line.
    fn write<T: Copy + Into<u16>, D: Serialize>(
        &self,
        batch: &[Event<T, D>],
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut lines = String::new();
        for event in batch.iter().filter(|e| self.logs(e)) {
            let (id, source) = (event.id.to_string(), event.source.map(|s| s.to_string()));
            let (ty, status): (u16, i8) = (event.ty.into(), event.status as i8);
            let data = serde_json::to_value(&event.data)?;
            let run_at = event.run_at;
            let run_at = run_at.map(|t| t.to_rfc3339_opts(SecondsFormat::Millis, true));
            let line = json!({ "id": id, "source": source, "ty": ty, "data": data,
                "run_at": run_at, "status": status });
            lines.push_str(&line.to_string());
            lines.push('\n');
        }
        if lines.is_empty() {
            return Ok(());
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        file.write_all(lines.as_bytes())?;
        Ok(())
    }
}

impl<T: Copy + Into<u16>, D: Serialize, A: Append<T, D>> Append<T, D> for Log<A> {
    fn append(&self, batch: &[Event<T, D>]) -> Result<Vec<Event<T, D>>, Error> {
        let replies = self.append.append(batch)?;
        if let Err(e) = self.write(batch) {
            let path = self.path.display();
            log::error!("the events log could not write a batch to {path}: {e}");
        }
        Ok(replies)
    }
    fn rows(&self, rows: &[serde_json::Value]) -> Result<(), Error> {
        self.append.rows(rows)
    }
    fn rows_explained(&self, rows: &[serde_json::Value]) -> Result<(), String> {
        self.append.rows_explained(rows)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rannoch_core::{Append, Error, Event};
    use serde_json::{Value, json};

    use super::Log;

    /// An append that keeps the rows it is handed.
    #[derive(Debug, Default)]
    struct Rows(Mutex<Vec<Value>>);

    impl Append<u16, ()> for Rows {
        fn append(&self, _: &[Event<u16, ()>]) -> Result<Vec<Event<u16, ()>>, Error> {
            Ok(Vec::new())
        }

        fn rows(&self, rows: &[Value]) -> Result<(), Error> {
            self.0.lock().unwrap().extend_from_slice(rows);
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_rows_of_a_query_pass_through_to_the_append() {
        let wrapped = Log::new(Rows::default(), "unused.log".into());
        let row = json!({ "store": { "table": "t", "row": { "a": 1 } } });

        Append::<u16, ()>::rows(&wrapped, std::slice::from_ref(&row)).unwrap();

        assert_eq!(*wrapped.append.0.lock().unwrap(), [row]);
    }
}
