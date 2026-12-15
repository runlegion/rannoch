# Reading your app's knowledge

An app writes its knowledge with events and reads it with queries. A query is a flow run on demand, with no event behind it: the app calls `Sender::query(ty, data)`, rannoch runs the flow for that `ty` on `data`, and the caller gets the flow's values back when its last step has run. A query has no id and no status, and it is never a row in `_events`. Nothing is written to record that it happened.

The outputs on this page were printed by one run of the worked example below against v0.3.0, in a scenario built like those in [`crates/rannoch-graph/tests/scenarios.rs`](../crates/rannoch-graph/tests/scenarios.rs). That scenario is not in the tree. Of the errors on this page, `walk: no such table: nope` is also tested there.

## What an app sets up to read

Four things, each in a place the app already has.

**1. A lane for reads, in the settings file.** A lane with `bypass = true` carries queries. List in its `tys` the `ty` of every read:

```toml
[lane.reads]
tys = [81]
bypass = true
```

Each query runs as a blocking task of its own on rannoch's tokio runtime, so a query whose steps are slow holds up no other query's steps (but see "Why the second read is fast" for walks that read the store). The lane's `memory_limit_bytes`, `heartbeat_ms`, `workers`, `events_log` and `events_trim` do nothing on it. The default lane and the scheduled lane are never query lanes; giving either `bypass = true` fails `Rannoch::open` with `Error::Config`, as does an `events` key left in any lane's section.

**2. A flow for each read, with no `next`.** A read's flow calls rannoch-graph's steps, or any of the app's actions, and stops; its values go back to the caller, so it sends nothing on:

```json
{"name": "near", "ty": 81, "takes": {"node": "string"},
 "steps": [{"do": "walk", "with": {"walk": {"via": {"links":
   {"from": "from_id", "to": "to_id", "weight": "weight", "time": "valid"}},
   "hops": 3, "cap": 10}}}]}
```

The flow doc sits in the app's flows directory with its other flows. The app build-depends on `rannoch-graph` and adds `rannoch_graph::SIGNATURES` to the signatures its `build.rs` hands `compile`, which checks the flow and writes every flow to `$OUT_DIR/flows.json`; the app compiles that file in as `FLOWS`. [`docs/app-crates.md`](app-crates.md), "The app's build", shows both.

**3. rannoch-graph's actions, its hoods, its append and the store.** Take the registry's hoods, `registry.hoods().clone()`, before `Wired::read` consumes the registry: they are the hoods the processor base folds what processors report into, and a `Hoods` the app makes itself is folded by nothing. Hand them to `rannoch_graph::actions`, and wrap the app's append in a `Warm` with the same hoods, so the rows the app's events write keep every warm read current. rannoch-graph's steps read through `rannoch_store::Store::connection`, the process's one store, which `Store::new` sets: without it every step fails, as `walk: the store failed`.

**4. The processor as `asks`.** The `Config` rannoch opens with carries the processor twice over: the queue runs events through it, and `asks` runs queries through it. With no `asks`, every query fails with `Error::Config`.

Put together, following the README's "Starting rannoch in an app":

```rust
use std::{path::Path, sync::Arc, time::Duration};
use rannoch_core::{Append, Ask, Config, Rannoch, Storage};
use rannoch_events::Events;
use rannoch_graph::Warm;
use rannoch_processor::Processor;
use rannoch_queue::{Queue, Settings};
use rannoch_store::Store;
use serde_json::Value;

// Step 0: load the settings first. Registry::default makes the hoods, which read [graph].
rannoch_settings::load(Path::new("app.toml"))?;

// Step 1: make the store once, and apply its pending migrations. migrator() is the
// app's: rannoch's tables and its ontology's (docs/app-crates.md, "The app's store").
// rannoch_core::migrator() alone makes no ontology tables.
let store = Arc::new(Store::new(path.clone(), migrator()));
if store.pending()? {
    store.apply()?;
}

// Step 2: each conn_for_* is its own rannoch_store::open(&path, &migrator()),
// which gives Opened::Ready(conn) now that nothing is pending.

// The registry's hoods, cloned before Wired::read consumes the registry.
let hoods = registry.hoods().clone();
let mut actions = rannoch_graph::actions(&hoods);
actions.extend(my_app::actions());
let processor: Processor<u16, Value> = Processor::new(FLOWS, actions, conn_for_processor)?;

let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
let writes = processor.writes();
let events = Events::new(conn_for_events, signal).with_writes(writes.clone());
let append = Warm::new(events, writes, hoods);
let processor = Arc::new(processor);

let rannoch = Rannoch::open(Config {
    store: Some(store as Arc<dyn Storage>),
    append: Some(Arc::new(append) as Arc<dyn Append<u16, Value>>),
    asks: Some(processor.clone() as Arc<dyn Ask<u16, Value>>),
    ..Config::default()
})?;
let queue = Queue::start(conn_for_queue, wake, rannoch.sender(), processor,
    Settings::new(Duration::from_millis(100)));
```

Call `Store::new` once: each call replaces the process's store and starts another checkpointer. `App::start_with` in `crates/rannoch-graph/tests/scenarios.rs` wires the same pieces for a test: it checks its flows at run time with `check` in place of `build.rs`, has no actions of its own, makes its ontology with `execute_batch`, and takes its settings from `Config::settings`.

## Asking

`Sender::query` returns at once with a receiver; the answer arrives on it when the flow's last step has run.

```rust
let answer = rannoch.sender().query(81, json!({ "node": "a" }))?;
match answer.await {
    Ok(Ok(values)) => { /* the flow's values */ }
    Ok(Err(reason)) => { /* the query failed, and says why */ }
    Err(_) => { /* the answer was dropped: an `Ask` other than rannoch-flow's `Wired` panicked */ }
}
```

There are four outcomes, at two different moments:

| When | What | Why |
|---|---|---|
| `query` returns | `Err(Error::Config)` | the `ty` is not listed in a lane with `bypass = true`, or the `Config` has no `asks` |
| `query` returns | `Err(Error::Closed)` | rannoch is shutting down |
| the receiver resolves | `Ok(Err(reason))` | the query failed; "How a read fails" lists each reason |
| the receiver resolves | `Err(RecvError)` | an `Ask` other than rannoch-flow's `Wired` panicked and dropped its answer; with `Wired`, a panic is the reply, `Ok(Err(reason))` |

Outside async code, `answer.blocking_recv()` waits for the same result.

## What comes back

A query's values are the flow's values as they stand when its last step has run: the fields of `data` the caller sent, joined by each step's outputs (or, with a step's `as`, its outputs under that one field). Asking `near` for node `a`, over links a→b and b→c, printed:

```json
{"node":"a","walk":{"cut":false,"nodes":[{"hops":1,"id":"b"},{"hops":2,"id":"c"}]}}
```

`node` is what the caller sent; `walk` is what the `walk` step gave. The values are a JSON object: read them by key, not by position.

`data` is not checked against the flow's `takes` when a query runs: a field the steps need and do not find fails the step that needs it.

## A worked example: links that end

An app records that one thing links to another, and later that the link is no longer true. Nothing is erased: the app writes one more row, and a read as of an earlier time still sees the link.

The app's ontology has one table with a weight and a valid time, and no primary key, so every row is kept:

```sql
CREATE TABLE links (from_id TEXT, to_id TEXT, weight INTEGER, valid INTEGER)
```

Links are written by events, through the built-in `store` step, on an ordinary lane:

```json
{"name": "link", "ty": 80,
 "takes": {"from": "string", "to": "string", "weight": "number", "valid": "number"},
 "steps": [{"do": "store", "with": {"store": {"table": "links",
   "row": {"from_id": "$from", "to_id": "$to", "weight": "$weight", "valid": "$valid"}}}}]}
```

and read by the query `near` (ty 81) from "What an app sets up to read". The run:

1. Two events of ty 80, `{"from": "a", "to": "b", "weight": 1, "valid": 1000}` and `{"from": "b", "to": "c", "weight": 1, "valid": 1000}`. The run waited for each event's 2 in `_events` before going on, since an event's rows are committed with its 2.
2. `query(81, {"node": "a"})` printed
   ```json
   {"node":"a","walk":{"cut":false,"nodes":[{"hops":1,"id":"b"},{"hops":2,"id":"c"}]}}
   ```
3. An event of ty 80, `{"from": "a", "to": "b", "weight": -1, "valid": 2000}`, and its 2. The weights of a→b now sum to 0, so the link has ended.
4. `query(81, {"node": "a"})` printed
   ```json
   {"node":"a","walk":{"cut":false,"nodes":[]}}
   ```
   b is no longer reached, and so neither is c, which only b led to.
5. `query(81, {"node": "a", "at": 1500})`, as of 1,500, before the link ended, printed
   ```json
   {"at":1500,"node":"a","walk":{"cut":false,"nodes":[{"hops":1,"id":"b"},{"hops":2,"id":"c"}]}}
   ```

The rules that run follows:

- **A link** is the rows of one via table with one `from` and one `to`. A walk whose via table names a `weight` follows a link only while its rows' weights do not sum to zero; a via table that names no `weight` follows every row.
- **The scoring tools do not end links.** They read every row and count each by its own weight.
- **A NULL weight counts as 0,** in walks and in the scoring tools, so a link whose rows are all NULL is not followed.
- **Use whole-number weights for any link you may end.** 1 and then -1 cancel exactly. 0.1 and 0.2 and then -0.3 sum to 2.8e-17, which is not zero, and the link stays.
- **`at` reads as of a time,** a number. A walk with `at` reads a via table that names a `time` only up to rows whose time is at or before `at`, and a via table with no `time` whole. For `walk` and `edges`, keep the time column numeric, such as a valid time in milliseconds: they compare it with `at` as SQLite compares any two values, so a column of text, such as the writing event's v7 id, gives no as-of read (no row passes, or on a column declared `TEXT`, every row). Only `as_of` reads a text time column as recorded time.
- **`edges` gives rows, not links,** and is not affected by weights.

## The steps

Every step takes `node`, a string: the key of the row it starts from. Each table and column it reads is one the app names in its options; rannoch-graph has no tables of its own.

| Step | Options | Gives |
|---|---|---|
| `walk` | `{"via": {T: {"from": F, "to": D, "time": W, "weight": X}, ..}, "hops": n, "cap": m}`; `time` and `weight` optional; reads `at` when the data holds one | `walk`: `{"nodes": [{"id", "hops"}, ..], "cut": bool}`, the nodes reached from `node` over each T's rows from F to D within n hops, each once at its fewest hops, nearest first and then by id, `node` left out, at most m, and whether the cap cut the walk |
| `as_of` | `{"table": T, "key": K, "time": W}`; takes `at` | `row`: the row of T whose K is `node` with the greatest W at or before `at`, as an object of its columns, or null. A W of numbers is valid time; a W of text is recorded time, the writing event's v7 id, read up to the greatest v7 id of `at` |
| `edges` | `{"table": T, "from": F, "time": W}`; takes `at` | `edges`: `{"rows": [..]}`, the rows of T whose F is `node` and whose W is at or before `at`, oldest first |
| `why` | `{"table": T, "key": K, "event": E}` | `why`: the greatest E among T's rows whose K is `node`, then that event's chain of sources through `_events` |
| `katz` | `{"via": .., "hops": n, "beta": b, "cap": m}` | `scores`: each node's Katz score from `node`, the sum over walks of 1 to n rows of b to the walk's length |
| `pagerank` | `{"via": .., "hops": n, "restart": a, "cap": m}` | `scores`: personalized page rank from `node`, restarting at `node` with chance a, run n hops |
| `shared` | `{"via": .., "rare": r, "cap": m}` | `scores`: shared neighbours with `node`; with r true each counts 1 over the log of its degree (Adamic-Adar) |
| `learned` | `{"via": .., "cap": m}` | `scores`: the sum of X over the rows between `node` and each node |

To walk a table the other way, swap its `from` and `to`. The scoring tools read each via table both ways, count a row by its X (1 when the table names no `weight`, 0 when X is NULL), and give `{"nodes": [{"id", "score"}, ..], "cut": bool}`, highest first, then by id. They read graph structure alone: no vectors.

rannoch-graph's crate documentation (`cargo doc -p rannoch-graph --open`) is the full reference for each step.

## Why the second read is fast

Every walk is warm. The first walk of a node reads the store and is kept in memory as a hood: each node it reached, with its hop count, and the edges out of every node inside its last hop. A later walk of the same node, with the same options and `at`, reads the hood and not the store. So does a walk of any node the hood holds, over the same tables, as long as its `hops` fits inside what the hood has left from that node, neither has an `at`, and the hood's cap did not cut it. What a walk gives is the same either way.

Warm walks do not wait on each other. A walk that no hood answers does: it reads the store while it holds every hood, so other walks, warm or not, wait until it has its hood. Folds hold the hoods too. A query whose walk is cold therefore holds up other queries' walks for as long as its store read takes.

A hood stays current from the rows the `Warm` append commits. After a batch commits, each committed row into a table a hood walks, from a node inside the hood's last hop, has that node's edges read again from the store and folded in. A row that ends a link the hood holds has the hood read again whole, which is why step 4 above saw the link gone. Rows that reach the store any other way, such as the app's own SQL or another process, reach no hood: a hood that holds them is stale until it is released, or until a row the `Warm` append commits has it read that node again.

When a write becomes readable: an event's `store` rows are committed with its 2, which the queue sends once it has run the event's flow and which commits with its lane's next batch. Until then, no read sees them. Between that commit and the fold, a warm walk can still give the hood as it was. To read what an event wrote, wait for its 2 in `_events`; rannoch has no call that waits for it, and the scenarios poll `_events` (`App::about`).

A hood nobody reads for `hood_decay_ms` (in `[graph]`, 30,000 by default) is released. No task runs to release it: idle hoods go at the next walk or append.

## How a read fails

At `query`, at once:

- **`Err(Error::Config)`:** the `ty` is not listed in a lane with `bypass = true`, which includes every event's `ty` (asking `link` above gave `Err(Config)`), or the `Config` has no `asks`.
- **`Err(Error::Closed)`:** rannoch is shutting down. A query already running finishes, its rows written and its events accepted, and `shutdown` returns after it.

On the receiver, as `Ok(Err(reason))`:

- **A step that fails** gives its reason. rannoch-graph's steps start it with their name: asking `near` with `{"nope": "a"}` gave `walk: node is not a string`, and a via table the store does not have gives `walk: no such table: nope`. An app's action gives its error as it wrote it. The processor's own reasons name the action, as `no action named <name>`, `<name> gave no <field>`, `<name> gave <field> as <type>, not <type>`, or `each over <field>, which is not a list`.
- **A `next` the app's `ty` type cannot hold:** `ty <n> is not the app's`. **A `next` whose delay is out of range:** `a delay of <n> ms to ty <t> is out of range`.
- **No flow for the `ty`:** `no flow for ty 81`, when a query lane lists a `ty` the app has no flow for. `compile` does not catch this.
- **Data that is not a JSON object:** `a query's data is not an object`.
- **A row the table refuses:** `store: ` and SQLite's message, as `store: NOT NULL constraint failed: links.weight`. A query's rows are written in one transaction, so none of them is written, and since rows go first, none of its events is sent.
- **A `next` or `wait` that is refused:** `the configuration does not make sense`. A `wait` in a query's flow is always refused: it is sent as an event of the flow's own `ty`, and a lane that carries queries takes no events. A `next` that names a query's `ty` is refused the same way. The query's rows, and the events sent before the refused one, stay.
- **A query processor that panics:** `the run panicked: ` and its message, as `the run panicked: boom`. The app gets the panic as its reply.

A query's `next` that is not refused is sent as an event with no `source`, so a `why` chain from it stops there. An event's flow whose `next` names a query's `ty` logs `could not send about <id>` at `error` and carries on.

## An event's flow can read too

An event's flow can call rannoch-graph's steps as one of its steps, to decide what to write or where to send next; the step's `next` then carries the result on as an event. That is how a flow reads as part of handling an event. When the app itself wants to know something, it asks a query.
