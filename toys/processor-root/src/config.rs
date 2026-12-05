//! K1 and K2: processors built from a JSON config with typed options, and every processor's
//! queries prepared against the migrated schema, both at load, listing every error.

use crate::root::{Ctx, Event, Processor};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Deserialize)]
struct Entry {
    ty: u16,
    processor: String,
    lane: String,
    #[serde(default)]
    with: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeliverOptions {
    url: String,
    timeout_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NightlyOptions {
    at_hour: u8,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NoOptions {}

/// A processor whose options are typed; it reports them so the toy can show they were read.
struct Typed(String);
impl Processor for Typed {
    fn process(&self, _: &Event, _: &mut Ctx<'_>) -> Result<(), String> {
        Ok(())
    }
}

fn build(name: &str, with: &Value) -> Result<Arc<dyn Processor>, String> {
    let with = if with.is_null() { Value::Object(Default::default()) } else { with.clone() };
    let typed = |r: Result<String, serde_json::Error>| r.map(|s| Arc::new(Typed(s)) as Arc<dyn Processor>).map_err(|e| e.to_string());
    match name {
        "deliver" => typed(serde_json::from_value::<DeliverOptions>(with).map(|o| format!("{} {}", o.url, o.timeout_ms))),
        "nightly" => typed(serde_json::from_value::<NightlyOptions>(with).map(|o| format!("{}", o.at_hour))),
        "accept_order" | "payment_side" => typed(serde_json::from_value::<NoOptions>(with).map(|_| String::new())),
        other => Err(format!("no processor named {other:?}")),
    }
}

pub struct Loaded {
    pub procs: HashMap<u16, Arc<dyn Processor>>,
    pub lanes: HashMap<String, Vec<u16>>,
}

/// Every error in the config, or the processors it names.
pub fn load(config: &str) -> Result<Loaded, Vec<String>> {
    let entries: Vec<Entry> = serde_json::from_str(config).map_err(|e| vec![e.to_string()])?;
    let (mut procs, mut lanes, mut errors) = (HashMap::new(), HashMap::<String, Vec<u16>>::new(), Vec::new());
    for (n, e) in entries.iter().enumerate() {
        if procs.contains_key(&e.ty) {
            errors.push(format!("entry {n} (ty {}, {}): ty {} is already wired", e.ty, e.processor, e.ty));
            continue;
        }
        match build(&e.processor, &e.with) {
            Ok(p) => {
                procs.insert(e.ty, p);
                lanes.entry(e.lane.clone()).or_default().push(e.ty);
            }
            Err(msg) => errors.push(format!("entry {n} (ty {}, {}): {msg}", e.ty, e.processor)),
        }
    }
    if errors.is_empty() { Ok(Loaded { procs, lanes }) } else { Err(errors) }
}

/// Prepares every query of every processor against `c`'s schema; returns how many passed, or
/// every failure as "processor.QUERY: message".
pub fn check_queries(c: &Connection, lists: &[(&str, &[(&str, &str)])]) -> Result<usize, Vec<String>> {
    let (mut ok, mut errors) = (0, Vec::new());
    for (processor, queries) in lists {
        for (name, sql) in *queries {
            match c.prepare(sql) {
                Ok(_) => ok += 1,
                Err(e) => errors.push(format!("{processor}.{name}: {e}")),
            }
        }
    }
    if errors.is_empty() { Ok(ok) } else { Err(errors) }
}
