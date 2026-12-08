# Writing a processor crate

A `processor-*` crate holds an app's processors: each takes one event, does one thing, and emits events. rannoch runs them on a few thin rules; everything else an app needs, it builds as processors from those rules, a read of the store, and `run_at`. This page shows how, with each pattern's proof, from rannoch branch `toys/processor-root` (rounds 1 to 3 and 5 to 7), named beside it.

## The rules rannoch keeps

1. An event type goes to one step.
2. A step's named outlets go to event types. The wiring is checked at load: a step cannot emit to an outlet the wiring does not map (round 6).
3. One event runs one step. Its writes, its emitted events and its 2 commit together, in the event's own transaction; a failure rolls all three back.
4. The payload says where the flow is.
5. A delay is a `run_at`.
6. A -1 goes to the dead letter queue, which retries it by the system's settings. An event that ends with an error is a 2 whose data is the error message, and it is done.

See [processor.md](processor.md) for the root trait and [flow.md](flow.md) for the wiring.

## The crate

```
  processor-orders/
    src/lib.rs         the processors, each implementing the root trait
    src/queries.rs     every SQL statement the crate runs, by name
    migrations/        the crate's tables, collected by the app's build.rs
```

- **Queries** live in `queries.rs`, are prepared once, and are checked against the migrated schema at load. A bad query fails the load, naming the query.
- **Options** are a typed struct per processor, parsed at load. A bad option fails the load, naming the processor and the field.
- **Settings**, when the crate needs any, are its own section of the app's settings file, read with `rannoch_settings::section`. Secrets live there, never in an event: an event names the place, and the processor resolves its secret where it runs.
- **A step is as large as its work needs.** A step should cover one consistent piece of work: one decoded object, one sync of two places, one model run. A queue between two halves of that work lets the world change in between.

## Patterns

Each pattern is a processor's emit plus a read of the store, in the event's transaction.

| Pattern | How | Proven by |
|---|---|---|
| Branch | The processor chooses an outlet. | round 1, P8: bad standing stops after the check |
| Fan-out | One event emits many: an archive's 5,000 units. | round 2, F3 |
| Gather | Each arrival records itself; the one that finds the count complete emits once. The count is data, sent by whoever knows it. | round 2, F3; round 3, W1: emitted exactly once in 20 runs on 4 workers |
| Join | Two facts arrive in either order; whichever finds the other already stored acts. | round 2, F4; round 3, W2: 500 joins, each released once |
| Guard | A step that acts on the world (ships, charges, sends) first reads the store for what has happened since. | round 2, F5; round 3, W6: without the read, a cancel between `paid` and `ship` still shipped |
| Latest per key | Each change writes a row in the app's own table for its key; the step ends if that table holds a newer change for its key than its payload's. | round 5, T1, the same read on one key; the keyed form is round 8, not yet run |
| Settle, debounce | Each change emits a check with a later `run_at`; the check that finds a newer change ends. | round 5, T1: 12 changes, 1 deploy, 10 minutes after the last |
| Deadline, timeout | The step emits a check with a later `run_at`; when it fires, it reads whether the thing happened. | round 1, P2 and P4; round 5, D1: the delivered dispatch ended, the other expired at 12 h |
| Schedule | The processor emits itself for the next run time, computed from now, so it never drifts and runs once after downtime. | round 2, F11 |
| Wait on a person | The line ends. The person's answer arrives later as its own event, carrying the key it answers. | none needed |
| Again | An outlet back to the step's own event type: a new event, not a retry. | none needed |
| A cascade in one commit | One step walks what depends on the change, in order, and writes every result in its transaction. | round 7, C1: 78 dependents, each written once after its inputs; C2: a failure at the 10th write kept none |

The guard, from Westwind's order flow (round 1; round 3, W6). A cancel can land between `paid` and `ship`; the payload cannot know, so `ship` reads the store first:

```rust
"ship" => {
    let released: i64 = db.query_row(q::RELEASED, [&order], |r| r.get(0)).map_err(err)?;
    if released > 0 {
        db.execute(q::INSERT_REFUND, params![order, s(&p, "payment_id")]).map_err(err)?;
    } else {
        db.execute(q::INSERT_SHIPMENT, params![order, shipper]).map_err(err)?;
    }
}
```

Without that read, 150 of 300 orders that were paid and cancelled at the same instant shipped after their stock was released. With it, none did.

Latest per key, from round 5:

```rust
impl Processor for Sync {
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let key = ev.data["key"].as_str().unwrap_or("");
        let newer = ctx.store().query_row(q::NEWER_SYNC, params![SYNC_DUE, ev.id, key], |r| r.get::<_, i64>(0))
            .optional().map_err(e)?;
        if newer.is_some() {
            return Ok(()); // a newer event on this key will do the work
        }
        // ... the sync itself
        Ok(())
    }
}
```

A timer that finds itself stale, from round 5. Round 5 emitted by event type; here the check goes on an outlet, `check`, which the wiring sends to the deploy check's type, as round 6 proved:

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
    fn process(&self, ev: &Event, ctx: &mut Ctx<'_>) -> Result<(), String> {
        let since = ev.data["since"].as_i64().unwrap_or(0);
        let later: i64 = ctx.store().query_row(q::CHANGES_AFTER, [since], |r| r.get(0)).map_err(e)?;
        if later > 0 {
            return Ok(()); // a newer change set a newer check
        }
        ctx.store().execute(q::RECORD_DEPLOY, [ctx.now()]).map_err(e)?;
        Ok(())
    }
}
```

## Failing

- **A failure** returns `Err` with its message: a -1, which the dead letter queue retries by the system's settings. When the retries run out, the event ends as a 2 whose data is the error message.
- **A refusal** (signed out, a merge conflict, a schema mismatch, input that would fail the same way again) is an outlet the wiring sends to whoever acts on it. Which outcomes an app treats as refusals is its choice.

## Stock steps

rannoch ships these steps, and an app wires the ones it uses:

| Step | Crate | Use it for |
|---|---|---|
| An API call | rannoch-processor-retrieve | any call outside the process: an HTTP service, another runtime, a desktop webview |
| An agent | rannoch-processor-agent | a model run, checked against what the agent takes and gives |
| A local model | rannoch-processor-onnx | `Infer`, `Embed`, `Classify` |

Graph reads are not a stock step. rannoch-graph's building blocks go into the app's ontology crate, and the app's own steps call it ([ontology.md](ontology.md)).

## The queue is an event queue

Each of these asks the queue to be something else. The right form is on the right:

| Instead of | Write |
|---|---|
| A flow run with state, joined to its reply by a correlation id | The reply as an event carrying the key it answers; a gather or join reads the store by that key. |
| Asking the queue to coalesce, skip or replace events it holds | Events stay events. The processor reads the store and ends when it is stale. |
| Emits that are cheap because they are not kept | Every event is kept; that is what makes the chain prove a flow ran. Make a step coarser if there are too many. |
| An outside system as the queue, with rannoch holding nothing | The outside system is a producer; its reports arrive as events. |
| Running to empty and stopping | A queue runs for the life of the app. Waiting events cost nothing. |
| Several steps sharing values inside one event | One step, as large as the work, or two steps with the value in the payload. |

Proof: rannoch branch `toys/processor-root`, rounds 1 to 3 and 5 to 7. Rounds 1 to 5 emit by event type, and round 6 by outlet; the patterns are the same either way. Requirements: FR-RANNOCH-119, FR-RANNOCH-124. Design: RESEARCH 01a248a0-425c (the flow walk).
