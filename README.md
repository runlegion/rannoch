# rannoch

Rannoch is a Rust library that keeps an app's specialized knowledge current, traceable to where it came from, correctable, and readable as it stood at any time. It is for software that takes in events and the agents that act on what those events say.

The name means walled garden: rannoch is the app's safe space. Each app has its own.

## Status

Version 0.1.0, built crate by crate on `main`.

- A library only: no CLI, no UI, no network service.
- Not for use in wasm in 0.1.

## How it works

An app sends events to rannoch. Each event is a row in `_events`, the log in the app's SQLite file, and its progress is recorded as further events whose `source` is that event, each with a status: 0 when it is accepted, 1 when the queue takes it, 2 when its flow has run, and -1 when it is binned. Nothing in `_events` is updated or deleted, unless the app trims it with rannoch-events-trim.

The queue hands each due event at status 0 to the flow for its `ty`. A flow is a JSON document of steps; each step calls one or more of the app's actions, and its result can send further events, branch on a value, or wait for another event. The row a built-in `store` step gives is written in the same transaction as the event's 2 when the app's append holds the processor's writes (`Events::with_writes`), so an event that has its 2 has its rows. A read is an event too: its flow calls a step that reads, and the step's next returns the result as an event.

## The crates

| Crate | What it does |
|---|---|
| `rannoch-core` | The `Event` and its `Status`, and `Rannoch`: opened with a `Config`, it applies the store's pending migrations, then passes each event sent through a `Sender` to the inbox for its `ty`; each inbox hands its batches to the `Append`. `migrator()` is every crate's migrations as one migrator. |
| `rannoch-store` | Opens the app's SQLite file against that migrator, and reports pending migrations without applying them. `Store` is core's `Storage`: it applies them, and checkpoints the WAL once a second while it lives. |
| `rannoch-events` | Owns `_events`; the one row written there by anything else is the queue's -1 for an event whose `ty` is not the app's, which `Sender::send` cannot take. `Events` is core's `Append`: it writes each batch in one transaction, then signals the queue. |
| `rannoch-queue` | Takes the due events at status 0, sends a 1 for each, and hands each to its processor; retries a failed run while its chain has attempts left, resends a run a crash dropped, and sends a -1 naming the reason for each failure about an event, such as an event whose `ty` has no flow. |
| `rannoch-processor` | Runs the app's flow documents: steps that call the app's `Action`s, and nexts, branches and waits. Two steps are built in: `emit`, which gives nothing so its step's nexts do the work, and `store`, which writes one row into the app's table its options name, with the event's 2. `compile` checks the documents when the app builds. |
| `rannoch-processor-agent` | A step that calls an agent the app reaches through `Agent`, checked against what the agent takes and gives. |
| `rannoch-processor-onnx` | Steps that run a local ONNX model: `Infer`, `Embed` and `Classify`, through ort, or through tract with the `tract` feature. |
| `rannoch-processor-retrieve` | A step that queries one of the app's outside sources through `Source`. |
| `rannoch-events-trim` | A step, `trim`, that an app calls from a flow it sets up: with options `{"older_than_ms": n}`, it deletes each event in `_events` older than n milliseconds, by the time in its v7 id, that has a 2, together with its status rows, and leaves every event with no 2. It reaches the one store through `Store::connection`; the app adds its `SIGNATURES` and `actions()`, which take no arguments. |
| `rannoch-events-log` | Sits on the event, not in a flow: `Log` wraps the app's append with the log file's path from its settings, and after the append commits a batch, writes each of its events to that file as one JSON line. |
| `rannoch-graph` | Graph utils over the app's own ontology tables, each a step a read event's flow calls, its tables and columns named in the step's options: `as_of`, `why`, `walk`, a capped walk, as of a time when the read gives one, and `edges`, a node's edges as of a time; and the scoring tools `katz`, `pagerank`, `shared` and `learned`, from graph structure alone, with no vectors. Every walk is warm in `Hoods`, and `Warm` wraps the app's append to drop the hoods each batch's `store` rows touch, so their next walk reads again. It has no tables. |

## Starting rannoch in an app

The store opens a connection only once no migration is pending, so the order matters:

1. Make the store with `Store::new(path, rannoch_core::migrator())` and apply its pending migrations through `Storage`: `pending`, then `apply`, the calls `Rannoch::open` makes before anything else.
2. Open each connection with `rannoch_store::open(path, &migrator)`, which returns `Opened::Ready` with the connection once nothing is pending.
3. Make the processor with `Processor::new`, from the app's flows as JSON, its actions and a connection.
4. Make a channel with `std::sync::mpsc::channel`. The append signals on its sender, and the queue waits on its receiver.
5. Make the append: `Events::new(conn, signal)`, with `.with_writes(processor.writes())` when a flow uses the `store` step, wrapped in `Warm::new(events, processor.writes(), hoods)` when flows call rannoch-graph's steps. Without `with_writes`, `Events` writes no `store` row.
6. Open rannoch with `Rannoch::open`, its `Config` holding the store and the append.
7. Start the queue with `Queue::start`, over a connection, the receiver, `rannoch.sender()`, the processor and its `Settings`.

Producers send events with `Sender::send`. To stop, drop any signal sender the app kept, call `rannoch.shutdown()`, then `queue.join()`.

[`crates/rannoch-graph/tests/scenarios.rs`](crates/rannoch-graph/tests/scenarios.rs) wires steps 2 to 7 against a file store, writes the app's rows with `store` and reads them with events whose flows call rannoch-graph's steps. It applies the migrations by opening rannoch once with only its store, and writes its events straight into `_events` with forgr's factory instead of sending them.

## What you can rely on

- **An accepted event is in memory until its inbox hands it over.** `Sender::send` gives the event a UUIDv7 id and puts it on its inbox's heap, which has no size limit. When `Config` has an append, each inbox waits `interval` (20 ms for the default inbox under `Config::default`) after each hand-over, then hands its whole heap to the append as one batch, and the events are on disk once that batch commits; with no append, nothing is handed over. A process that dies before the commit loses them.
- **`Events` writes a batch whole or not at all,** in one transaction, apart from an event whose data does not serialize, an event whose `store` row the table refuses or holds a number it cannot hold exactly, and an event whose `$graph` holds an item that is not a `store` row: see "How it fails". Rows in `_events` are only added, unless the app trims them with rannoch-events-trim.
- **Each lane's cursor takes each of its events once.** Each lane has its own dispatcher, which reads the lane's events after the last id it read, holding at most the lane's `memory_limit_bytes` of them, sends a 1 for each and runs them with the lane's `workers` (1 by default); the scheduled lane runs each event once its `run_at` comes, at the lowest priority. A cursor starts before the first event and passes over an event that already has a status event, so if the process dies before an event's 1 is on disk, the event is taken again when the queue starts, under its own id.
- **The hunt resends an event whose 1 has had nothing after it for `window`** (20 minutes by default). It first runs one `hunt` (an hour by default) after the queue starts, then every `hunt`. Its resend is a new event at 0, with the stalled event as its `source` and `"hung"` as its data. It leaves every 1 accepted since the queue started, so a run the running queue holds, going, waiting its turn or with its 2 not yet on disk, is not resent, however long it takes.
- **A failed run is retried, with backoff.** The queue sends a retry: a new event with the failed one as its `source`, due after `first_wait`, doubled for each failed attempt before it, until the chain has had `attempts` (10 by default).
- **With `Events::with_writes`, an event's 2 and its `store` rows commit together,** so a reader never sees a 2 without its rows. The table's own keys decide whether writing the same event's rows again adds any.
- **Reads are events, over the tables and columns the app names.** `as_of` reads a key's row with the greatest time at or before T; `why` returns the greatest event among a key's rows and its chain of sources; `walk` returns the nodes a node reaches, nearest first, and whether its cap cut it, as of T when the read gives one; `edges` returns a node's rows of a table written at or before T; `katz`, `pagerank`, `shared` and `learned` score the nodes near a node, highest first.

## How it fails

- **A hand-over that fails** is logged at `error`, and the batch goes back on the heap ahead of what arrived since; the inbox tries again at its next interval, with no limit. A hand-over fails when the store cannot write the batch or commit it, as while another connection holds its write lock past the append's busy timeout. A batch that can never be written therefore stops its inbox: every later hand-over includes it, nothing more from that inbox reaches the disk, and its heap keeps growing. One way to get there is a `store` row that breaks a deferred foreign key, which SQLite checks only at commit.
- **The last hand-over at shutdown** is not retried: if it fails, the failure is logged and its events are lost. The events the append returns in reply to it, as a -1 for a refused row, the inbox hands over itself, since rannoch takes no send by then.
- **A crash's resend runs the stalled event's flow on that event's data,** because the queue walks back from the resend to the event it resends.
- **A step that fails** sends the event's -1, its data the step's message, and the queue retries it as above. An event whose `ty` has no flow gets a -1 saying "no processor".
- **A `store` row the table refuses,** by a NOT NULL, CHECK, foreign key or type rule or a trigger, is rolled back at the append with its event's 2, and a -1 for the event is sent in their place, its data `store: ` and SQLite's message, as `store: NOT NULL constraint failed: payments.amount`; the rest of the batch commits, and the nexts the event's step sent stand. The queue does not retry that event. A row holding an integer above `i64::MAX`, or a number that is neither an integer nor a float, is refused the same way rather than stored inexactly, as `store: 18446744073709551615 cannot be held exactly: payments.amount`. A deferred foreign key is the exception: SQLite checks it only at commit, so a row that breaks one fails its whole batch, as in the first item.
- **A `$graph` item that is not a `store` row** is refused by `Events` the same way, since `Events` writes no graph rows: rolled back with its event's 2 and that event's `store` rows, and a -1 for the event sent in their place, its data `graph: Events writes no graph rows`; the rest of the batch commits.
- **An event whose data does not serialize** is not written, and when it is a 2, neither are its rows. In its place a -1 is sent: for a 2, for the event it records, as for a refused `store` row; for any other event, for that event itself, by the id it was accepted with, though that id is not in `_events`. Its data is `data: ` and serde's message, as `data: key must be a string`. The rest of the batch commits, so the inbox goes on.
- **After `shutdown`**, `Sender::send` returns `Closed`. `queue.join()` returns only once every sender of the append's signal is dropped, so a signal sender the app keeps makes it wait for good; it also waits for every run the queue started. When the queue's task or a lane's dispatcher panicked it returns `Error::Queue`, and runs already started may still be going.
- **A read the queue cannot make,** of a lane's events, a chain or the hunt's 1s, is logged at `error` and made again after `first_wait`. A row in `_events` that rannoch never writes, such as an id that does not parse, is logged and passed over.
- **The store's checkpointer,** when it cannot open its connection or checkpoint the WAL, logs at `error` and tries again a second later.
- **A second process** on the same store is not stopped by rannoch.

## What was measured

All on one developer machine, as recorded on PRs #74, #76 and #114 and issues #65, #66 and #120:

| What | Result | What ran it |
|---|---|---|
| A flow whose step writes nothing, 100,000 events to their 2 | 55,679 to 58,795 events/s | 55,679: `toys/graph/src/bin/flow.rs` in `noop` mode on the `toys/graph` branch, which is in the repo (PR #74); 57,011 to 58,795: the `noop` mode of the copy in the next row, which is not |
| A flow whose built-in `store` step writes one row per event through `Events`, 100,000 events to their 2 | 46,442 to 47,450 events/s over 3 runs on `main` at d0c604a; 46,617 to 49,806 before #102 put each event's rows in a savepoint | `the_store_flow_rate` in `crates/rannoch-processor/tests/scenarios.rs`, which is ignored: `cargo test --release -p rannoch-processor --test scenarios -- --ignored --nocapture the_store_flow_rate` |

The inbox benchmark (NFR-RANNOCH-030) runs on demand, not in CI: `cargo bench -p rannoch-core --bench inbox` sends 1,000,000 events from one producer on a real-time runtime and prints the events a second the inbox accepts, the commit rate and the send-to-commit p99.

## What the app owns

- One process opens the store and runs rannoch over it. Keeping a second process from doing the same is the app's job.
- Rannoch keeps one app's file on one machine. Moving knowledge between machines is the app's.
- Its shape: its ontology crate's tables, and what they mean. rannoch-graph has no tables; its steps read the tables and columns the app names.
- Where logs go. Rannoch emits through the `log` crate at `error` and `debug`.

## Docs

Each crate's documentation is in its source: `cargo doc --workspace --no-deps --open`. [`docs/app-crates.md`](docs/app-crates.md) says how an app makes its own processor crates and its own ontology crate.
