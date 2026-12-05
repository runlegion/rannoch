//! A kessel-sized unit (ty 104): decodes one unit into its rows and writes them in its own
//! transaction, one prepared statement per table. The decode is stood in by deterministic rows of
//! the live unit 4ed202b8's counts: 8,574 nodes, 35,210 facts, 946 values.

pub mod queries;

use crate::root::{Ctx, Event, Processor};
use rusqlite::params;

pub const FACEFX: u16 = 104;
pub const SCHEMA: &str = "
CREATE TABLE spice_node (unit TEXT, id INTEGER, kind INTEGER, label INTEGER, PRIMARY KEY (unit, id));
CREATE TABLE spice_fact (unit TEXT, node INTEGER, key INTEGER, value INTEGER, PRIMARY KEY (unit, node, key));
CREATE TABLE spice_value (unit TEXT, id INTEGER, tag INTEGER, v TEXT, PRIMARY KEY (unit, id));
";

pub struct Facefx;

impl Processor for Facefx {
    fn process(&self, event: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let unit = event.data["unit"].as_str().unwrap_or("");
        let scale = event.data["scale"].as_i64().unwrap_or(1);
        let (nodes, facts, values) = (8_574 * scale, 35_210 * scale, 946 * scale);
        let db = ctx.store();
        let e = |e: rusqlite::Error| e.to_string();
        let mut node = db.prepare_cached(queries::INSERT_NODE).map_err(e)?;
        for i in 0..nodes {
            node.execute(params![unit, i, 6, i.wrapping_mul(2_654_435_761)]).map_err(e)?;
        }
        let mut fact = db.prepare_cached(queries::INSERT_FACT).map_err(e)?;
        for i in 0..facts {
            fact.execute(params![unit, i % nodes, i, i % values]).map_err(e)?;
        }
        let mut value = db.prepare_cached(queries::INSERT_VALUE).map_err(e)?;
        for i in 0..values {
            value.execute(params![unit, i, 0x101, i.to_string()]).map_err(e)?;
        }
        Ok(())
    }
}
