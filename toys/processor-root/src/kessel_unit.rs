//! F2: a kessel unit through kessel's real facefx reader. The reader is called once as a black
//! box for the unit's tree and rows; this processor writes them in the event's transaction, one
//! prepared statement per table.

use crate::root::{Ctx, Event, Processor};
use kessel_spice::ByteStore;
use rannoch_processor::Action;
use rusqlite::types::Value as Sql;
use serde_json::{Map, Value, json};
use std::path::Path;
use std::sync::Arc;

pub const UNIT: u16 = 104;
const TABLES: [&str; 4] = ["spice_node", "spice_fact", "spice_value", "spice_label"];

pub struct KesselUnit {
    reader: Arc<dyn Action>,
}

impl KesselUnit {
    pub fn new(bytes: &str) -> Option<Self> {
        let store = ByteStore::new(bytes);
        let reader = kessel_proc::actions(&store, Path::new("/nonexistent")).into_iter().find(|a| a.sig().action == "read_facefx")?;
        Some(Self { reader })
    }
}

fn sql(v: &Value) -> Sql {
    match v {
        Value::Null => Sql::Null,
        Value::Bool(b) => Sql::Integer(i64::from(*b)),
        Value::Number(n) => n.as_i64().map_or_else(|| Sql::Real(n.as_f64().unwrap_or(0.0)), Sql::Integer),
        Value::String(s) => Sql::Text(s.clone()),
        other => Sql::Text(other.to_string()),
    }
}

impl Processor for KesselUnit {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let input: Map<String, Value> = ev.data.as_object().cloned().unwrap_or_default();
        let mut out = self.reader.run(&json!({}), &input)?;
        let db = ctx.store();
        let e = |e: rusqlite::Error| e.to_string();
        let tree = out.remove("tree").unwrap_or(Value::Null);
        db.execute("CREATE TABLE IF NOT EXISTS kx_unit (content TEXT PRIMARY KEY, tree TEXT)", []).map_err(e)?;
        db.execute("INSERT INTO kx_unit VALUES (?1, ?2) ON CONFLICT DO NOTHING", rusqlite::params![input["content"].as_str(), tree.to_string()]).map_err(e)?;
        for table in TABLES {
            let Some(Value::Array(rows)) = out.remove(table) else { continue };
            let Some(Value::Object(first)) = rows.first() else { continue };
            let cols: Vec<String> = first.keys().cloned().collect();
            let name = format!("kx_{table}");
            db.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {name} ({})", cols.join(", "))).map_err(e)?;
            let marks: Vec<String> = (1..=cols.len()).map(|n| format!("?{n}")).collect();
            let mut insert = db.prepare_cached(&format!("INSERT INTO {name} ({}) VALUES ({})", cols.join(", "), marks.join(", "))).map_err(e)?;
            for row in &rows {
                let vals: Vec<Sql> = cols.iter().map(|c| sql(&row[c])).collect();
                insert.execute(rusqlite::params_from_iter(vals)).map_err(e)?;
            }
        }
        Ok(())
    }
}
