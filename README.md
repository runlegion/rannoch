# rannoch

Rannoch is a Rust library that keeps an app's specialized knowledge current, traceable to where it came from, correctable, and readable as it stood at any time. It is for software that takes in events and the agents that act on what those events say.

The name means walled garden: rannoch is the app's safe space. Each app has its own.

## Status

Version 0.3.1, tagged `v0.3.1`.

- A library only: no CLI, no UI, no network service.
- Not for use in wasm.

## Words used here

- **The store:** the app's one SQLite file. Rannoch's own table is `_events`; the app's ontology tables sit beside it.
- **The ontology:** the app's own tables and what they mean, kept in its ontology crate (see [`docs/app-crates.md`](docs/app-crates.md)).
- **An event:** a row in `_events` with an id (a UUIDv7), a `ty`, its data as JSON, and, when it is about another event, a `source`. A `run_at` makes it wait until then.
- **A `ty`:** a number saying what kind of event or query something is. Each `ty` has at most one flow.
- **A status, and "an event's 2":** an event's progress is recorded as more events whose `source` is it, each with a status: 0 accepted, 1 its run started, 2 its flow ran, -1 binned with the reason as its data. "An event's 2" is the event that records status 2 about it.
- **A lane:** a path events take, set in the settings by the `ty`s it lists. Each lane is written in batches and read by its own cursor, so lanes do not hold each other up.
- **The append:** what writes a lane's batch into the store: `Events`, optionally wrapped by rannoch-graph's `Warm`, rannoch-events-log's `Log` and rannoch-events-trim's `Trimmed`.
- **A flow:** a JSON document of steps for one `ty`. **A step** calls an action: one of the app's, a built-in (`emit`, `store`), or one of rannoch-graph's utils. **A next** is the event a step sends on.
- **A query:** a flow run with no event, for a `ty` listed in a lane with `events = false`; its values go back to the caller. This is how an app reads.
- **A hood:** what a walk reached, kept in memory so the next read does not touch the store.
- **A link:** the rows of one table with one `from` and one `to`. A walk that names a `weight` stops following it once its rows' weights sum to zero.

## How it works

An app sends events to rannoch. Each event is a row in `_events`, the log in the app's SQLite file, and its progress is recorded as further events whose `source` is that event, each with a status: 0 when it is accepted, 1 when the queue starts its run, 2 when its flow has run, and -1 when it is binned. Nothing in `_events` is updated or deleted, unless the app trims it with rannoch-events-trim.

Each event goes to a lane, and each lane is written and read on its own: see "Lanes". The queue hands each due event at status 0 to the flow for its `ty`. A flow is a JSON document of steps; each step calls one or more of the app's actions, and its result can send further events, branch on a value, or wait for another event. The row a built-in `store` step gives is written in the same transaction as the event's 2 when the app's append holds the processor's writes (`Events::with_writes`), so an event that has its 2 has its rows. A read is not an event: an app asks a query, a flow run with no event on a lane that carries none, and gets the flow's values back. An event's flow can read too, its step's next carrying the result on as an event. [`docs/reading.md`](docs/reading.md) shows how an app reads, with a worked example.

## The crates

| Crate | What it does |
|---|---|
| `rannoch-settings` | The app's settings file, loaded once and held for the life of the process; each crate, rannoch's and the app's, reads its own section with `section`. |
| `rannoch-core` | The `Event` and its `Status`, `clock`, and `Rannoch`: opened with a `Config`, it loads the settings when the app has not, applies the store's pending migrations, then puts each event sent through a `Sender` in its lane; each lane hands its batches to the `Append`. `migrator()` is every crate's migrations as one migrator. |
| `rannoch-store` | Opens the app's SQLite file against that migrator, and reports pending migrations without applying them. `Store` is core's `Storage`: it applies them, and checkpoints the WAL every `checkpoint_every_ms` of its `[store]` section, once a second by default, while it lives. |
| `rannoch-events` | Owns `_events`; the one row written there by anything else is the queue's -1 for an event whose `ty` is not the app's, which `Sender::send` cannot take. `Events` is core's `Append`: it writes each batch in one transaction, then signals the queue. |
| `rannoch-queue` | One cursor and one dispatcher for each lane: takes the lane's due events at status 0, sends a 1 for each as its run starts, and hands each to its processor; retries a failed run while its chain has attempts left, answers the app's report events, and sends a -1 naming the reason for each failure about an event, such as an event whose `ty` has no flow. |
| `rannoch-processor` | Runs the app's flow documents: steps that call the app's `Action`s, and nexts, branches and waits. Two steps are built in: `emit`, which gives nothing so its step's nexts do the work, and `store`, which writes one row into the app's table its options name, with the event's 2. `compile` checks the documents when the app builds. |
| `rannoch-processor-agent` | A step that calls an agent the app reaches through `Agent`, checked against what the agent takes and gives. |
| `rannoch-processor-onnx` | Steps that run a local ONNX model: `Infer`, `Embed` and `Classify`, through ort, or through tract with the `tract` feature. |
| `rannoch-processor-retrieve` | A step that queries one of the app's outside sources through `Source`. |
| `rannoch-events-trim` | `Trimmed`, which wraps the app's append and, after it commits a batch, deletes the event of each 2 whose lane has `events_trim = true`, with its status rows. And a step, `trim`, that an app calls from a flow it sets up: with options `{"older_than_ms": n}`, it deletes each event in `_events` older than n milliseconds, by the time in its v7 id, that has a 2, together with its status rows, and leaves every event with no 2. It reaches the one store through `Store::connection`; the app adds its `SIGNATURES` and `actions()`, which take no arguments. |
| `rannoch-events-log` | Sits on the event, not in a flow: `Log` wraps the app's append with the log file's path from its settings, and after the append commits a batch, writes each of its events to that file as one JSON line, save those of a lane with `events_log = false`. |
| `rannoch-graph` | Graph utils over the app's own ontology tables, each a step a flow calls, its tables and columns named in the step's options: `as_of`, `why`, `walk`, a capped walk, as of a time when the read gives one, and `edges`, a node's edges as of a time; and the scoring tools `katz`, `pagerank`, `shared` and `learned`, from graph structure alone, with no vectors. Every walk is warm in `Hoods`: a hood is a cluster of the app's facts held in memory, made by a walk, read by any walk of a node it holds without the store, released when it goes unread for `hood_decay_ms`; and `Warm` wraps the app's append so the `store` rows each batch commits, and each query's rows, are folded into the hoods they touch. It has no tables. |

## The settings file

Rannoch's settings are one TOML file, loaded once by rannoch-settings and held for the life of the process; there is no reload, so a change takes effect at the next restart. The app loads it with `rannoch_settings::load(path)` before anything else, or else the first `Rannoch::open` loads the file at `Config::settings`, or, with none, `rannoch.config.toml` in the directory of the running binary. A missing file, a missing section, or a section that does not read as its type gives that section's defaults; a file that does not parse fails `load`, and `Rannoch::open` with `Error::Config`.

Each crate reads its own section; an app's crate reads its own with `rannoch_settings::section::<T>(name)`, as `T`'s defaults when the section is missing.

| Section | Keys, with their defaults | Read by |
|---|---|---|
| `[lane.<name>]` | `tys`, the `ty` values whose events go to the lane; `memory_limit_bytes` (8 MB); `heartbeat_ms` (20); `workers` (1); `events` (`true`); `events_log` (`true`); `events_trim` (`false`) | `Rannoch::open`, `Queue::start`, `Log::new`, `Trimmed::new` |
| `[queue]` | `attempts`, `first_wait_ms`: each, when present, replaces that value of the `Settings` passed to `Queue::start` | `Queue::start` |
| `[store]` | `cache_size_kib` (65536), `checkpoint_every_ms` (1000) | `Store::new` |
| `[events-log]` | `path`, which replaces the one passed to `Log::new` | `Log::new` |
| `[graph]` | `hood_decay_ms`, how long a hood goes unread before it is released, in milliseconds (30000) | `Hoods::default` |

`Store::new`, `Log::new`, `Trimmed::new` and `Hoods::default` read their sections when they are built, so an app that sets those sections loads its settings first. `Rannoch::open` fails with `Error::Config` when the same `ty` is listed in two lanes, a listed `ty` is not one of the app's, or the default lane or the scheduled lane has `events = false`.

A lane with `events = false` carries queries, not events: `Sender::query(ty, data)` runs the flow for `ty` with no event behind it, as one blocking task of rannoch's runtime, and the receiver it returns gets the flow's values, or the reason it failed, when the steps end. A query has no id and no status and is never a row in `_events`; an event its flow sends is an ordinary event, and the rows its `store` steps give go to the append through `Append::rows` in one write, before those events are sent, and are in the store when the query returns. `Sender::send` of an event whose `ty` such a lane lists returns `Config`, as does `Sender::query` of any other `ty` or with no `asks` in the `Config`. The lane's other settings do nothing. [`docs/reading.md`](docs/reading.md) walks through setting it up.

```toml
[lane.default]
heartbeat_ms = 50

[lane.assets]
tys = [2, 3]
memory_limit_bytes = 1048576
heartbeat_ms = 500
workers = 4
events_trim = true

[queue]
attempts = 5
first_wait_ms = 200
```

## Lanes

Every event goes to a lane: an event with a `run_at` to the scheduled lane, any other to the lane whose `tys` lists its `ty`, and one no lane lists to the default lane. The default and the scheduled lane are always there; a `[lane.default]` or `[lane.scheduled]` section sets their keys.

- **Written in batches, a lane at a time.** `Sender::send` stamps the event's id and puts it on its lane's heap, in memory. Each lane hands its whole heap to the append as one batch when its `heartbeat_ms` expires or its heap reaches `memory_limit_bytes`, whichever comes first, as a task of its own, so a large event in one lane does not delay another lane's batches. A lane's events reach the append in id order.
- **Read by its own cursor.** In the queue, each lane has its own cursor, the id of the last event it read, and its own dispatcher, which reads the lane's events after the cursor, holds at most `memory_limit_bytes` of those it has read and not finished, and gives them to its `workers`: each free worker takes a group of up to 256 held events and runs them one after another, in id order. A lane that is slow or holds a large event does not hold up another lane.
- **The scheduled lane** runs an event once its `run_at` comes, at the lowest priority: only while no other lane holds an event it has read and not started, and one at a time. It takes every event with a `run_at`, whatever its `ty`, so a retry runs here too. Every other lane runs its events in id order with one worker, the default; with several, order holds within a worker's group and not across the lane.

## Time

Every time rannoch reads or waits on goes through `rannoch_core::clock`, on tokio's time: `elapsed()` is tokio's time, `now()` is the wall time when the clock started plus tokio time since, and `new_id()` is a UUIDv7 made from `now()`. So freezing tokio's clock, as `#[tokio::test(start_paused = true)]` does, freezes wall time and new ids too, and `tokio::time::advance` moves all three by exactly what it is given. Every rannoch test runs with the clock frozen, and the workspace's `clippy.toml` refuses the real-time calls outside the clock: `std::thread::sleep`, `std::time::Instant::now`, `std::time::SystemTime::now`, `chrono::Utc::now` and `uuid::Uuid::now_v7`.

The lanes run as tasks on the tokio runtime `Rannoch::open` is called in, and the queue on the one `Queue::start` is called in; each starts a runtime of its own when called outside one. `rannoch.shutdown()` and `queue.join()` block, so async code calls them through `tokio::task::spawn_blocking`.

## The report

The report is a read event: an event whose `ty` is the queue's `Settings::report`, none by default. The lane its `ty` puts it in answers it as it reads it, from the lanes' own state and reading no table: its 1, then its 2, whose data is the report as JSON text.

```json
{"lanes": [{"lane": "default", "cursor": "<id>", "counts": {"waiting": 0, "running": 1, "finished": 12}}],
 "events": [{"id": "<id>", "ty": 1, "lane": "default", "status": "running", "run_ms": 40, "events": []}]}
```

`lanes` gives each lane in the order the lanes start: its cursor, and how many events it holds waiting, how many it runs, and how many runs it has finished since the queue started. `events` is what is in flight, the events the lanes have read and not finished, as a tree: each whose source is not in flight at the top, in id order, and under each the events in flight whose source it is; `status` is `"waiting"` or `"running"`, and `run_ms` is how long it has run, 0 while it waits.

## Starting rannoch in an app

The store opens a connection only once no migration is pending, so the order matters:

0. When the app sets `[store]`, `[events-log]`, `[graph]` or a lane's `events_log` or `events_trim`, load the settings with `rannoch_settings::load(path)`; otherwise `Rannoch::open` loads them in step 6. `Hoods` is made before `Rannoch::open`, so `[graph]` is read only when the settings are loaded first.
1. Make the store with `Store::new(path, rannoch_core::migrator())` and apply its pending migrations through `Storage`: `pending`, then `apply`, the calls `Rannoch::open` makes before anything else.
2. Open each connection with `rannoch_store::open(path, &migrator)`, which returns `Opened::Ready` with the connection once nothing is pending.
3. Make the processor with `Processor::new`, from the app's flows as JSON, its actions and a connection.
4. Make the signal channel with `tokio::sync::mpsc::unbounded_channel()`. The append signals on its sender once a batch has committed, and each lane's dispatcher reads on that signal; it does not poll.
5. Make the append: `Events::new(conn, signal)`, with `.with_writes(processor.writes())` when a flow uses the `store` step, wrapped in `Warm::new(events, processor.writes(), hoods)` when flows call rannoch-graph's steps, in `Log::new(append, path)` for the events log, and in `Trimmed::new(append)` for trimmed lanes. Without `with_writes`, `Events` writes no `store` row.
6. Open rannoch with `Rannoch::open`, its `Config` holding the store, the append, the processor as `asks` when the app sends queries, and the settings file's path when the app has not loaded it.
7. Start the queue with `Queue::start`, over a connection, the receiver, `rannoch.sender()`, the processor as an `Arc`, and its `Settings`: `Settings::new(first_wait)`, with `report: Some(ty)` when the app sends report events.

Producers send events with `Sender::send`. To stop, drop any signal sender the app kept, call `rannoch.shutdown()`, then `queue.join()`. rannoch-queue's crate docs start rannoch in this order and send a report event.

[`crates/rannoch-graph/tests/scenarios.rs`](crates/rannoch-graph/tests/scenarios.rs) wires steps 2 to 7 against a file store, writes the app's rows with `store` and reads them through rannoch-graph's steps. It applies the migrations by opening rannoch once with only its store, and writes its events straight into `_events` with forgr's factory instead of sending them.

## What you can rely on

- **An accepted event is in memory until its lane hands it over.** `Sender::send` gives the event a UUIDv7 id and puts it on its lane's heap. When `Config` has an append, each lane hands its whole heap to the append as one batch once its `heartbeat_ms` expires or its heap reaches `memory_limit_bytes`, and the events are on disk once that batch commits; with no append, nothing is handed over. A process that dies before the commit loses them.
- **`Events` writes a batch whole or not at all,** in one transaction, apart from an event whose data does not serialize, an event whose `store` row the table refuses or holds a number it cannot hold exactly, and an event whose `$graph` holds an item that is not a `store` row: see "How it fails". Rows in `_events` are only added, unless the app trims them with rannoch-events-trim.
- **Each lane's cursor takes each of its events once.** Each lane has its own dispatcher, whose cursor reads only the lane's own events, by `ty` (the scheduled lane by `run_at`), after the last id it read, and on start starts at the nil id, with no resume; it holds at most the lane's `memory_limit_bytes` of them, sends a 1 for each and runs them with the lane's `workers` (1 by default), in groups of up to 256; the scheduled lane runs each event once its `run_at` comes, at the lowest priority.
- **After a crash, an event is taken again only when its 1 is not on disk.** The 1 is sent as the event's run starts and written with its lane's next batch. When the process dies before that batch commits, and no other status event about the event is on disk, the queue takes it again when it starts, under its own id, so its run may happen twice. When the 1 committed and the run's results did not, the event stays at its 1: no cursor takes it again, and nothing resends it.
- **A failed run is retried, with backoff.** The queue sends a retry: a new event with the failed one as its `source` and the failure's reason as its data, due after `first_wait`, doubled for each failed attempt before it, until the chain has had `attempts` (10 by default). A retry has a `run_at`, so it runs on the scheduled lane, and its flow is given the chain's first event to read its data from.
- **With `Events::with_writes`, an event's 2 and its `store` rows commit together,** so a reader never sees a 2 without its rows. The table's own keys decide whether writing the same event's rows again adds any.
- **Reads are over the tables and columns the app names.** `as_of` reads a key's row with the greatest time at or before T; `why` returns the greatest event among a key's rows and its chain of sources; `walk` returns the nodes a node reaches, nearest first, and whether its cap cut it, as of T when the read gives one; `edges` returns a node's rows of a table written at or before T; `katz`, `pagerank`, `shared` and `learned` score the nodes near a node, highest first. [`docs/reading.md`](docs/reading.md) gives each step's options and output.
- **A link ends without anything being erased.** An app ends a link by writing one more row, so that the weights of its rows sum to zero. A walk whose via table names a `weight` stops following it; a walk as of a time before that row still follows it. A NULL weight counts as 0. Weights cancel exactly only when they are whole numbers.
- **A query sees what is committed, and its own rows when it returns.** An event's `store` rows are committed with its 2, so no read sees them before the event's 2 is in `_events`; a warm walk can give its hood as it was until the fold just after that commit. The rows a query's flow stores are in the store when it returns. Each query runs as its own task, so a query whose steps are slow holds up no other query's steps; a walk that reads the store, though, holds every hood while it does, and other walks wait for it.
- **A warm read gives what a fresh read would, for rows the `Warm` append commits.** A hood is folded on each such row that touches it, just after the batch commits, and read again whole when a row ends a link it holds. Rows written any other way, such as the app's own SQL, reach no hood until it is released.

## How it fails

- **A hand-over that fails** is logged at `error`, and the batch goes back on its lane's heap ahead of what arrived since; the lane tries again at its next batch, with no limit. A hand-over fails when the store cannot write the batch or commit it, as while another connection holds its write lock past the append's busy timeout. A batch that can never be written therefore stops its lane: every later hand-over includes it, nothing more from that lane reaches the disk, and its heap keeps growing. The other lanes go on. One way to get there is a `store` row that breaks a deferred foreign key, which SQLite checks only at commit.
- **The last hand-over at shutdown** is not retried: if it fails, the failure is logged and its events are lost. The events the append returns in reply to it, as a -1 for a refused row, the lane hands over itself, since rannoch takes no send by then.
- **A step that fails** sends the event's -1, its data the step's message, and the queue retries it as above. An event whose `ty` has no flow gets a -1 saying "no processor".
- **A `store` row the table refuses,** by a NOT NULL, CHECK, foreign key or type rule or a trigger, is rolled back at the append with its event's 2, and a -1 for the event is sent in their place, its data `store: ` and SQLite's message, as `store: NOT NULL constraint failed: payments.amount`; the rest of the batch commits, and the nexts the event's step sent stand. The queue does not retry that event. A row holding an integer above `i64::MAX`, or a number that is neither an integer nor a float, is refused the same way rather than stored inexactly, as `store: 18446744073709551615 cannot be held exactly: payments.amount`. A deferred foreign key is the exception: SQLite checks it only at commit, so a row that breaks one fails its whole batch, as in the first item.
- **A `$graph` item that is not a `store` row** is refused by `Events` the same way, since `Events` writes no graph rows: rolled back with its event's 2 and that event's `store` rows, and a -1 for the event sent in their place, its data `graph: Events writes no graph rows`; the rest of the batch commits.
- **An event whose data does not serialize** is not written, and when it is a 2, neither are its rows. In its place a -1 is sent: for a 2, for the event it records, as for a refused `store` row; for any other event, for that event itself, by the id it was accepted with, though that id is not in `_events`. Its data is `data: ` and serde's message, as `data: key must be a string`. The rest of the batch commits, so the lane goes on.
- **A query** fails at `Sender::query` with `Config`, when its `ty` is in no lane with `events = false` or the `Config` has no `asks`, or with `Closed`; or on its receiver with the reason, as a failing step's `walk: node is not a string`, or `store: ` and SQLite's message for a row the table refuses, which writes none of the query's rows. A flow that panics drops the receiver. A `wait` in a query's flow fails the query. [`docs/reading.md`](docs/reading.md) lists each case.
- **After `shutdown`**, `Sender::send` and `Sender::query` return `Closed`; rannoch stops adding new and whatever is in process finishes, so a query already running completes with its rows written and its events accepted, and `shutdown` returns after it has. `queue.join()` returns only once every sender of the append's signal is dropped, so a signal sender the app keeps makes it wait for good; it also waits for every run the queue started. When the queue's task or a lane's dispatcher panicked it returns `Error::Queue`, and runs already started may still be going.
- **A read the queue cannot make,** of a lane's events or a chain, is logged at `error` and made again after `first_wait`. A row in `_events` that rannoch never writes, such as an id that does not parse, is logged and passed over.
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

- One process opens the store and runs rannoch over it. Keeping a second process from doing the same is up to the app.
- Rannoch keeps one app's file on one machine. Moving knowledge between machines is the app's.
- Its shape: its ontology crate's tables, and what they mean. rannoch-graph has no tables; its steps read the tables and columns the app names.
- Where logs go. Rannoch emits through the `log` crate at `error` and `debug`.

## Docs

Each crate's documentation is in its source: `cargo doc --workspace --no-deps --open`. [`docs/queue.md`](docs/queue.md) follows one event through the queue, with a drawing. [`docs/reading.md`](docs/reading.md) says how an app reads its knowledge: queries, rannoch-graph's steps, ending a link and warm hoods. [`docs/app-crates.md`](docs/app-crates.md) says how an app makes its own processor crates and its own ontology crate.
