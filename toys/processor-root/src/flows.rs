//! Round 2's flows. Each processor does one thing and keeps its own queries.

use crate::cal::{self, DAY};
use crate::root::{Ctx, Event, Processor};
use rusqlite::params;
use serde_json::{Value, json};

fn e(err: rusqlite::Error) -> String {
    err.to_string()
}

fn s<'v>(v: &'v Value, k: &str) -> &'v str {
    v.get(k).and_then(Value::as_str).unwrap_or("")
}

fn i(v: &Value, k: &str) -> i64 {
    v.get(k).and_then(Value::as_i64).unwrap_or(0)
}


/// The only SQL these processors run, by processor.
pub mod q {
    pub const ANCHOR: &str = "SELECT day FROM anchors WHERE customer = ?1 ORDER BY since DESC LIMIT 1";
    pub const ARCHIVE_EXPECT: &str = "INSERT INTO archive_expect VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const UNIT_SENT: &str = "INSERT INTO check_sent VALUES (?1) ON CONFLICT DO NOTHING";
    pub const UNIT_COMPLETE: &str = "SELECT (SELECT count(*) FROM unit_done WHERE archive = ?1) = (SELECT n FROM archive_expect WHERE archive = ?1)";
    pub const UNIT_DONE: &str = "INSERT INTO unit_done VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const CHECK_CHECK: &str = "INSERT INTO checks SELECT ?1, count(*) FROM unit_done WHERE archive = ?1 ON CONFLICT DO NOTHING";
    pub const JOIN_SENT: &str = "INSERT INTO release_sent VALUES (?1) ON CONFLICT DO NOTHING";
    pub const JOIN_OTHER: &str = "SELECT count(*) FROM join_facts WHERE order_id = ?1 AND kind = ?2";
    pub const JOIN_FACT: &str = "INSERT INTO join_facts VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const SHIPREADY_READY: &str = "INSERT INTO ship_ready VALUES (?1) ON CONFLICT DO NOTHING";
    pub const DELIVER_DELIVERED: &str = "INSERT INTO delivered VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const INDEX_INDEX: &str = "INSERT INTO doc_index VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const INBOUND_MESSAGE: &str = "INSERT INTO messages VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const NOTIFY_SENT: &str = "INSERT INTO notifications VALUES (?1) ON CONFLICT DO NOTHING";
    pub const VISIT_CHILDREN: &str = "SELECT dst FROM edges WHERE src = ?1 ORDER BY dst";
    pub const VISIT_SEEN: &str = "INSERT INTO visited VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const HIT_OPEN: &str = "INSERT INTO windows VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const HIT_HIT: &str = "INSERT INTO hits VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING";
    pub const SUMMARIZE_SUM: &str = "INSERT INTO summaries SELECT ?1, ?2, count(*) FROM hits WHERE key = ?1 AND win = ?2 ON CONFLICT DO NOTHING";
    pub const NIGHTLY_REPORT: &str = "INSERT INTO reports VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const RENEW_RENEWAL: &str = "INSERT INTO renewals VALUES (?1, ?2) ON CONFLICT DO NOTHING";
    pub const RENEW_CANCELLED: &str = "SELECT count(*) FROM plan_cancels WHERE customer = ?1";
    pub const CHANGEDAY_SET: &str = "INSERT INTO anchors VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING";
    pub const CANCELPLAN_CANCEL: &str = "INSERT INTO plan_cancels VALUES (?1) ON CONFLICT DO NOTHING";

    pub const QUERIES: &[(&str, &str)] = &[
        ("ANCHOR", ANCHOR),
        ("ARCHIVE_EXPECT", ARCHIVE_EXPECT),
        ("UNIT_SENT", UNIT_SENT),
        ("UNIT_COMPLETE", UNIT_COMPLETE),
        ("UNIT_DONE", UNIT_DONE),
        ("CHECK_CHECK", CHECK_CHECK),
        ("JOIN_SENT", JOIN_SENT),
        ("JOIN_OTHER", JOIN_OTHER),
        ("JOIN_FACT", JOIN_FACT),
        ("SHIPREADY_READY", SHIPREADY_READY),
        ("DELIVER_DELIVERED", DELIVER_DELIVERED),
        ("INDEX_INDEX", INDEX_INDEX),
        ("INBOUND_MESSAGE", INBOUND_MESSAGE),
        ("NOTIFY_SENT", NOTIFY_SENT),
        ("VISIT_CHILDREN", VISIT_CHILDREN),
        ("VISIT_SEEN", VISIT_SEEN),
        ("HIT_OPEN", HIT_OPEN),
        ("HIT_HIT", HIT_HIT),
        ("SUMMARIZE_SUM", SUMMARIZE_SUM),
        ("NIGHTLY_REPORT", NIGHTLY_REPORT),
        ("RENEW_RENEWAL", RENEW_RENEWAL),
        ("RENEW_CANCELLED", RENEW_CANCELLED),
        ("CHANGEDAY_SET", CHANGEDAY_SET),
        ("CANCELPLAN_CANCEL", CANCELPLAN_CANCEL),
    ];
}

pub const SCHEMA: &str = "
CREATE TABLE archive_expect (archive TEXT PRIMARY KEY, n INTEGER);
CREATE TABLE unit_done (archive TEXT, unit INTEGER, PRIMARY KEY (archive, unit));
CREATE TABLE check_sent (archive TEXT PRIMARY KEY);
CREATE TABLE checks (archive TEXT PRIMARY KEY, units INTEGER);
CREATE TABLE join_facts (order_id TEXT, kind TEXT, PRIMARY KEY (order_id, kind));
CREATE TABLE release_sent (order_id TEXT PRIMARY KEY);
CREATE TABLE ship_ready (order_id TEXT PRIMARY KEY);
CREATE TABLE delivered (id TEXT PRIMARY KEY, at INTEGER);
CREATE TABLE doc_index (doc INTEGER PRIMARY KEY, class TEXT);
CREATE TABLE messages (id TEXT PRIMARY KEY, body TEXT);
CREATE TABLE notifications (id TEXT PRIMARY KEY);
CREATE TABLE edges (src INTEGER, dst INTEGER, PRIMARY KEY (src, dst));
CREATE TABLE visited (root INTEGER, node INTEGER, PRIMARY KEY (root, node));
CREATE TABLE hits (key TEXT, at INTEGER, n INTEGER, win INTEGER, PRIMARY KEY (key, n));
CREATE TABLE windows (key TEXT, win INTEGER, PRIMARY KEY (key, win));
CREATE TABLE summaries (key TEXT, win INTEGER, hits INTEGER, PRIMARY KEY (key, win));
CREATE TABLE reports (day TEXT PRIMARY KEY, ran_at INTEGER);
CREATE TABLE anchors (customer TEXT, day INTEGER, since INTEGER, PRIMARY KEY (customer, since));
CREATE TABLE plan_cancels (customer TEXT PRIMARY KEY);
CREATE TABLE renewals (customer TEXT, date TEXT, PRIMARY KEY (customer, date));
";

// F3: one archive fans out to its units; the unit that completes the count sends the check.
pub const ARCHIVE: u16 = 200;
pub const UNIT: u16 = 201;
pub const CHECK: u16 = 202;

pub struct Archive;
impl Processor for Archive {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let (archive, n) = (s(&ev.data, "archive"), i(&ev.data, "units"));
        ctx.store().execute(q::ARCHIVE_EXPECT, params![archive, n]).map_err(e)?;
        for unit in 0..n {
            ctx.emit(UNIT, json!({"archive": archive, "unit": unit}));
        }
        Ok(())
    }
}

pub struct Unit;
impl Processor for Unit {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let archive = s(&ev.data, "archive");
        let db = ctx.store();
        db.execute(q::UNIT_DONE, params![archive, i(&ev.data, "unit")]).map_err(e)?;
        let complete: bool = db.query_row(q::UNIT_COMPLETE, [archive], |r| r.get(0)).map_err(e)?;
        if complete && db.execute(q::UNIT_SENT, [archive]).map_err(e)? == 1 {
            ctx.emit(CHECK, json!({"archive": archive}));
        }
        Ok(())
    }
}

pub struct Check;
impl Processor for Check {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute(q::CHECK_CHECK, [s(&ev.data, "archive")]).map_err(e)?;
        Ok(())
    }
}

// F4: two facts for one order, in either order; whichever completes the pair releases it, once.
pub const PAYMENT_OK: u16 = 300;
pub const STOCK_OK: u16 = 301;
pub const SHIP_READY: u16 = 302;

pub struct Join;
impl Processor for Join {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let order = s(&ev.data, "order_id");
        let (mine, other) = if ev.ty == PAYMENT_OK { ("payment", "stock") } else { ("stock", "payment") };
        let db = ctx.store();
        db.execute(q::JOIN_FACT, params![order, mine]).map_err(e)?;
        let both: i64 = db.query_row(q::JOIN_OTHER, params![order, other], |r| r.get(0)).map_err(e)?;
        if both == 1 && db.execute(q::JOIN_SENT, [order]).map_err(e)? == 1 {
            ctx.emit(SHIP_READY, json!({"order_id": order}));
        }
        Ok(())
    }
}

pub struct ShipReady;
impl Processor for ShipReady {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute(q::SHIPREADY_READY, [s(&ev.data, "order_id")]).map_err(e)?;
        Ok(())
    }
}

// F6: delivery to an outside webhook that is down for the first hour.
pub const DELIVER: u16 = 400;
pub const OUTAGE_ENDS: i64 = 3_600_000;

pub struct Deliver;
impl Processor for Deliver {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        if ctx.now() < OUTAGE_ENDS {
            return Err("webhook: 503".into());
        }
        let now = ctx.now();
        ctx.store().execute(q::DELIVER_DELIVERED, params![s(&ev.data, "id"), now]).map_err(e)?;
        Ok(())
    }
}

// F7: a pipe. text -> parse -> classify -> index, one processor each.
pub const TEXT: u16 = 500;
pub const PARSED: u16 = 501;
pub const CLASSED: u16 = 502;

pub struct Parse;
impl Processor for Parse {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let words = s(&ev.data, "text").split_whitespace().count();
        ctx.emit(PARSED, json!({"doc": i(&ev.data, "doc"), "words": words}));
        Ok(())
    }
}

pub struct Classify;
impl Processor for Classify {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let class = if i(&ev.data, "words") > 5 { "long" } else { "short" };
        ctx.emit(CLASSED, json!({"doc": i(&ev.data, "doc"), "class": class}));
        Ok(())
    }
}

pub struct Index;
impl Processor for Index {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute(q::INDEX_INDEX, params![i(&ev.data, "doc"), s(&ev.data, "class")]).map_err(e)?;
        Ok(())
    }
}

// F8: an inbound message, delivered more than once.
pub const INBOUND: u16 = 600;
pub const NOTIFY: u16 = 601;

pub struct Inbound;
impl Processor for Inbound {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let id = s(&ev.data, "id");
        if ctx.store().execute(q::INBOUND_MESSAGE, params![id, s(&ev.data, "body")]).map_err(e)? == 1 {
            ctx.emit(NOTIFY, json!({"id": id}));
        }
        Ok(())
    }
}

pub struct Notify;
impl Processor for Notify {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute(q::NOTIFY_SENT, [s(&ev.data, "id")]).map_err(e)?;
        Ok(())
    }
}

// F9: a graph walk to depth 5, through a cycle.
pub const VISIT: u16 = 700;
pub const DEPTH: i64 = 5;

pub struct Visit;
impl Processor for Visit {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let (root, node, depth) = (i(&ev.data, "root"), i(&ev.data, "node"), i(&ev.data, "depth"));
        let db = ctx.store();
        if db.execute(q::VISIT_SEEN, params![root, node]).map_err(e)? == 0 || depth >= DEPTH {
            return Ok(());
        }
        let mut st = db.prepare_cached(q::VISIT_CHILDREN).map_err(e)?;
        let kids: Vec<i64> = st.query_map([node], |r| r.get(0)).map_err(e)?.collect::<Result<_, _>>().map_err(e)?;
        drop(st);
        for kid in kids {
            ctx.emit(VISIT, json!({"root": root, "node": kid, "depth": depth + 1}));
        }
        Ok(())
    }
}

// F10: a five-minute window per key; the window's first hit schedules its summary.
pub const HIT: u16 = 800;
pub const SUMMARIZE: u16 = 801;
pub const WINDOW: i64 = 300_000;

pub struct Hit;
impl Processor for Hit {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let (key, now) = (s(&ev.data, "key"), ctx.now());
        let win = now / WINDOW;
        let db = ctx.store();
        db.execute(q::HIT_HIT, params![key, now, i(&ev.data, "n"), win]).map_err(e)?;
        if db.execute(q::HIT_OPEN, params![key, win]).map_err(e)? == 1 {
            ctx.emit_after(SUMMARIZE, json!({"key": key, "win": win}), (win + 1) * WINDOW - now);
        }
        Ok(())
    }
}

pub struct Summarize;
impl Processor for Summarize {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute(q::SUMMARIZE_SUM, params![s(&ev.data, "key"), i(&ev.data, "win")]).map_err(e)?;
        Ok(())
    }
}

// F11: nightly at 02:00Z. It reports for the day it runs and schedules the next 02:00 after now,
// so a queue that was down runs once on return, and the time never drifts.
pub const NIGHTLY: u16 = 900;
pub const TWO_AM: i64 = 2 * 3_600_000;

pub struct Nightly;
impl Processor for Nightly {
    fn process(&self, _: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let now = ctx.now();
        ctx.store().execute(q::NIGHTLY_REPORT, params![cal::show(now), now]).map_err(e)?;
        let next = ((now - TWO_AM).div_euclid(DAY) + 1) * DAY + TWO_AM;
        ctx.emit_after(NIGHTLY, json!({}), next - now);
        Ok(())
    }
}

// F12: a monthly renewal per customer on their anchor day, clamped to the month's length.
pub const RENEW: u16 = 950;
pub const CHANGE_DAY: u16 = 951;
pub const CANCEL_PLAN: u16 = 952;


/// The renewal date in (y, m) for an anchor day, at 00:00Z.
fn due_in(y: i64, m: i64, anchor: i64) -> i64 {
    cal::at(y, m, anchor.min(cal::days_in_month(y, m)))
}

pub struct Renew;
impl Processor for Renew {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let (who, due) = (s(&ev.data, "customer"), i(&ev.data, "due"));
        let db = ctx.store();
        let cancelled: i64 = db.query_row(q::RENEW_CANCELLED, [who], |r| r.get(0)).map_err(e)?;
        let anchor: i64 = db.query_row(q::ANCHOR, [who], |r| r.get(0)).map_err(e)?;
        let (y, m, _) = cal::date(due);
        if cancelled > 0 || due != due_in(y, m, anchor) {
            return Ok(()); // cancelled, or a renewal the anchor no longer agrees with
        }
        db.execute(q::RENEW_RENEWAL, params![who, cal::show(due)]).map_err(e)?;
        let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
        let next = due_in(ny, nm, anchor);
        ctx.emit_after(RENEW, json!({"customer": who, "due": next}), next - ctx.now());
        Ok(())
    }
}

pub struct ChangeDay;
impl Processor for ChangeDay {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let (who, day, now) = (s(&ev.data, "customer"), i(&ev.data, "day"), ctx.now());
        ctx.store().execute(q::CHANGEDAY_SET, params![who, day, now]).map_err(e)?;
        let (y, m, _) = cal::date(now);
        let this = due_in(y, m, day);
        let next = if this > now { this } else if m == 12 { due_in(y + 1, 1, day) } else { due_in(y, m + 1, day) };
        ctx.emit_after(RENEW, json!({"customer": who, "due": next}), next - now);
        Ok(())
    }
}

pub struct CancelPlan;
impl Processor for CancelPlan {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute(q::CANCELPLAN_CANCEL, [s(&ev.data, "customer")]).map_err(e)?;
        Ok(())
    }
}
