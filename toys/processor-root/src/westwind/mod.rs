//! accept_order (ty 100): reads where the order's flow is, does that one thing, emits the next.

pub mod queries;

use crate::root::{Ctx, Event, FlowState, Processor};
use queries as q;
use rusqlite::params;
use serde_json::{Value, json};

pub const ACCEPT_ORDER: u16 = 100;
pub const PAYMENT_REQUEST: u16 = 131;
pub const DAY: i64 = 86_400_000;

pub struct AcceptOrder;

fn err(e: rusqlite::Error) -> String {
    e.to_string()
}

fn s<'v>(v: &'v Value, k: &str) -> &'v str {
    v.get(k).and_then(Value::as_str).unwrap_or("")
}

impl Processor for AcceptOrder {
    fn process(&self, event: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let p = event.data.clone();
        let order = s(&p, "order_id").to_owned();
        let db = ctx.store();
        match p.state() {
            "place" => {
                db.execute(q::INSERT_ORDER, params![order, s(&p, "customer_id")]).map_err(err)?;
                let mut detail = db.prepare_cached(q::INSERT_DETAIL).map_err(err)?;
                for l in p["lines"].as_array().into_iter().flatten() {
                    detail.execute(params![order, s(l, "product_id"), l["quantity"].as_i64(), l["unit_price"].as_i64()]).map_err(err)?;
                }
                drop(detail);
                ctx.emit(ACCEPT_ORDER, p.at("check"));
            }
            "check" => {
                let standing: String = db.query_row(q::STANDING, [s(&p, "customer_id")], |r| r.get(0)).map_err(err)?;
                if standing == "good" {
                    ctx.emit(ACCEPT_ORDER, p.at("reserve"));
                }
            }
            "reserve" => {
                let lines = p["lines"].as_array().cloned().unwrap_or_default();
                let mut fits = true;
                for l in &lines {
                    let on_hand: i64 = db.query_row(q::ON_HAND, [s(l, "product_id")], |r| r.get(0)).map_err(err)?;
                    fits &= on_hand >= l["quantity"].as_i64().unwrap_or(0);
                }
                if fits {
                    let mut reserve = db.prepare_cached(q::RESERVE).map_err(err)?;
                    for l in &lines {
                        reserve.execute(params![order, s(l, "product_id"), l["quantity"].as_i64()]).map_err(err)?;
                    }
                    drop(reserve);
                    ctx.emit(ACCEPT_ORDER, p.at("bill"));
                }
            }
            "bill" => {
                let total: i64 = p["lines"].as_array().into_iter().flatten()
                    .map(|l| l["quantity"].as_i64().unwrap_or(0) * l["unit_price"].as_i64().unwrap_or(0)).sum();
                let request = json!({"order_id": order, "customer_id": s(&p, "customer_id"), "total": total,
                    "reply": {"ty": ACCEPT_ORDER, "state": "paid"}});
                ctx.emit(PAYMENT_REQUEST, request);
                let mut due = p.at("due");
                due["total"] = total.into();
                ctx.emit_after(ACCEPT_ORDER, due, 3 * DAY);
            }
            "paid" => {
                let released: i64 = db.query_row(q::RELEASED, [&order], |r| r.get(0)).map_err(err)?;
                if released > 0 {
                    db.execute(q::INSERT_REFUND, params![order, s(&p, "payment_id")]).map_err(err)?;
                } else {
                    db.execute(q::INSERT_PAYMENT, params![order, s(&p, "payment_id"), p["total"].as_i64()]).map_err(err)?;
                    ctx.emit(ACCEPT_ORDER, p.at("ship"));
                }
            }
            "ship" => {
                // A cancel can land between paid and ship: the store, not the payload, says so.
                let released: i64 = db.query_row(q::RELEASED, [&order], |r| r.get(0)).map_err(err)?;
                if released > 0 {
                    db.execute(q::INSERT_REFUND, params![order, s(&p, "payment_id")]).map_err(err)?;
                } else {
                    let shipper = if p["total"].as_i64().unwrap_or(0) < 1_000 { "ravens" } else { "longships" };
                    db.execute(q::INSERT_SHIPMENT, params![order, shipper]).map_err(err)?;
                }
            }
            "due" => {
                let paid: i64 = db.query_row(q::PAID, [&order], |r| r.get(0)).map_err(err)?;
                if paid == 0 {
                    db.execute(q::RELEASE_ALL, [&order]).map_err(err)?;
                }
            }
            "cancel" => {
                let shipped: i64 = db.query_row(q::SHIPPED, [&order], |r| r.get(0)).map_err(err)?;
                if shipped > 0 {
                    db.execute(q::INSERT_CANCEL, params![order, "too_late"]).map_err(err)?;
                } else {
                    db.execute(q::INSERT_CANCEL, params![order, "cancelled"]).map_err(err)?;
                    db.execute(q::RELEASE_ALL, [&order]).map_err(err)?;
                }
            }
            other => return Err(format!("accept_order: no state {other:?}")),
        }
        Ok(())
    }
}

/// The payment side (ty 131), outside the flow: it pays after the delay the customer's row
/// says, or never, and answers with the reply it was given.
pub struct PaymentSide;

impl Processor for PaymentSide {
    fn process(&self, event: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let p = &event.data;
        let delay: Option<i64> = ctx
            .store()
            .query_row("SELECT pays_after_ms FROM customers WHERE id = ?1", [s(p, "customer_id")], |r| r.get(0))
            .map_err(err)?;
        if let Some(delay) = delay {
            let reply = json!({"state": p["reply"]["state"], "order_id": p["order_id"], "total": p["total"],
                "payment_id": format!("pay-{}", s(p, "order_id"))});
            let ty = u16::try_from(p["reply"]["ty"].as_u64().unwrap_or(0)).unwrap_or(0);
            ctx.emit_after(ty, reply, delay);
        }
        Ok(())
    }
}

pub const SCHEMA: &str = "
CREATE TABLE customers (id TEXT PRIMARY KEY, standing TEXT, pays_after_ms INTEGER);
CREATE TABLE products (id TEXT PRIMARY KEY, units_in_stock INTEGER);
CREATE TABLE orders (id TEXT PRIMARY KEY, customer_id TEXT);
CREATE TABLE order_details (order_id TEXT, product_id TEXT, quantity INTEGER, unit_price INTEGER, PRIMARY KEY (order_id, product_id));
CREATE TABLE reservations (order_id TEXT, product_id TEXT, quantity INTEGER, PRIMARY KEY (order_id, product_id));
CREATE TABLE releases (order_id TEXT, product_id TEXT, PRIMARY KEY (order_id, product_id));
CREATE TABLE payments (order_id TEXT PRIMARY KEY, payment_id TEXT, amount INTEGER);
CREATE TABLE refunds (order_id TEXT PRIMARY KEY, payment_id TEXT);
CREATE TABLE shipments (order_id TEXT PRIMARY KEY, shipper_id TEXT);
CREATE TABLE cancellations (order_id TEXT PRIMARY KEY, outcome TEXT);
";
