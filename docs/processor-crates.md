# Writing a processor crate

A `processor-*` crate holds an app's steps. rannoch keeps the six rules in [flow.md](flow.md); everything else a flow needs, the app builds as steps from those rules, a read of its store, and `run_at`.

## Patterns

| Pattern | How | Proven by |
|---|---|---|
| Branch | The step chooses an outlet. | round 1, P8 |
| Fan-out | One event emits many: an archive's 5,000 units. | round 2, F3 |
| Gather | Each arrival records itself; the one that finds the count complete emits once. | round 2, F3; round 3, W1 |
| Join | Two facts arrive in either order; whichever finds the other already stored acts. | round 2, F4; round 3, W2 |
| Guard | A step that acts on the world first reads the store for what has happened since. | round 2, F5; round 3, W6 |
| Latest per key | Each change writes a row for its key; when a newer change for its key is stored, the step emits that it was superseded. | round 5, T1 |
| Settle | Each change emits a check with a later `run_at`; the check that finds a newer change emits that it was superseded. | round 5, T1 |
| Deadline | The step emits a check with a later `run_at`; when it fires, it reads whether the thing happened. | round 1, P2, P4; round 5, D1 |
| Schedule | The step emits itself for the next run time, computed from now. | round 2, F11 |

The guard, from Westwind's order flow (round 1; round 3, W6). A cancel can land between `paid` and `ship`; the payload cannot know, so `ship` reads the store first:

```rust
"ship" => {
    let released: i64 = db.query_row(q::RELEASED, [&order], |r| r.get(0)).map_err(err)?;
    if released > 0 {
        db.execute(q::INSERT_REFUND, params![order, s(&p, "payment_id")]).map_err(err)?;
        ctx.out("refunded", json!({"order": order}));
    } else {
        db.execute(q::INSERT_SHIPMENT, params![order, shipper]).map_err(err)?;
        ctx.out("shipped", json!({"order": order}));
    }
}
```

Without that read, 150 of 300 orders that were paid and cancelled at the same instant shipped after their stock was released. With it, none did.

Settle, from round 5, with the check on an outlet as round 6 wires it:

```rust
impl Processor for Changed {
    fn outlets(&self) -> &'static [&'static str] {
        &["check"]
    }
    fn process(&self, _ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        ctx.store().execute(q::RECORD_CHANGE, [ctx.now()]).map_err(e)?;
        ctx.out_after("check", json!({"since": ctx.now()}), 10 * MIN);
        Ok(())
    }
}

impl Processor for DeployCheck {
    fn outlets(&self) -> &'static [&'static str] {
        &["deployed", "superseded"]
    }
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let since = ev.data["since"].as_i64().unwrap_or(0);
        let later: i64 = ctx.store().query_row(q::CHANGES_AFTER, [since], |r| r.get(0)).map_err(e)?;
        if later > 0 {
            ctx.out("superseded", json!({"since": since})); // a newer change set a newer check
            return Ok(());
        }
        ctx.store().execute(q::RECORD_DEPLOY, [ctx.now()]).map_err(e)?;
        ctx.out("deployed", json!({"at": ctx.now()}));
        Ok(())
    }
}
```

## The queue is an event queue

Each of these asks the queue to be something else. The right form is on the right:

| Instead of | Write |
|---|---|
| A flow run with state, joined to its reply by a correlation id | The reply as an event carrying the key it answers; a gather or join reads the store by that key. |
| Asking the queue to coalesce, skip or replace events it holds | Events stay events. The step reads the store and, when it is stale, emits that it was superseded. |
| An outside system as the queue, with rannoch holding nothing | The outside system is a producer; its reports arrive as events. |
| Running to empty and stopping | A queue runs for the life of the app. Waiting events cost nothing. |
| Several steps sharing values inside one event | One step, as large as the work, or two steps with the value in the payload. |

Proof: rannoch branch `toys/processor-root`, rounds 1 to 3, 5 and 6. Requirements: FR-RANNOCH-119.
