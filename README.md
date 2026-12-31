# rannoch

Rannoch is a Rust library that keeps an app's specialized knowledge current, traceable to where it came from, correctable, and readable as it stood at any time. It is for software that takes in events and the agents that act on what those events say.

The name means walled garden: rannoch is the app's safe space. Each app has its own.

## Status

Version 0.4.3, tagged `v0.4.3`.

- A library only: no CLI, no UI, no network service.
- Not for use in wasm.

## Words used here

- **The store:** the app's one SQLite file. Rannoch's own table is `_events`; the app's ontology tables sit beside it.
- **The ontology:** what the app knows and what it means: its tables, and what it does with the data processors send it. It is kept in the app's ontology crate (see [`docs/app-crates.md`](docs/app-crates.md)).
- **An event:** a row in `_events` with an id (a UUIDv7), a `ty`, its data as JSON, and, when it is about another event, a `source`. A `run_at` makes it wait until then.
- **A `ty`:** the number of a registered processor. An event's `ty` says which processor runs it.
- **A status, and "an event's 2":** an event's progress is recorded as more events whose `source` is it, each with a status: 0 accepted, 1 its run started, 2 its step ran, -1 binned with the reason as its data. "An event's 2" is the event that records status 2 about it.
- **A lane:** a path events take, set in the settings by the `ty`s it lists. Each lane is written in batches and read by its own cursor, so lanes do not hold each other up.
- **The append:** what writes a lane's batch into the store: `Events`, optionally wrapped by rannoch-events-log's `Log` and rannoch-events-trim's `Trimmed`.
- **A processor:** code that does one thing to data. It has an up, which does it, and a down, which takes it back. It has an input struct and an output struct, and the app registers it under a name and a number.
- **A flow:** a JSON document, one to a file, that says which processor follows which. **A step** names one processor. What follows a step is its `next`, or the first `if` that matches its result.
- **The payload:** an event's data. A step's result is the payload of the event that follows it.
- **A query:** how an app reads. The app asks and waits, and a query processor answers at once, outside the queue. A query's lane is marked `bypass = true` in the settings.
- **A hood:** what a walk reached, kept in memory so that later walks do not read the store. It is brought up to date when a processor's up or down returns, from the nodes the ontology says it wrote to.
- **A link:** the rows of one table with one `from` and one `to`. A walk whose table names a `weight` stops following a link once its rows' weights sum to zero.

## How it works

Rannoch is a simple queue and a simple graph, joined by flows. Flows are how an event becomes the graph.

An app sends events to rannoch. Each event is a row in `_events`, the log in the app's SQLite file, and its progress is recorded as further events whose `source` is that event, each with a status: 0 when it is accepted, 1 when the queue starts its run, 2 when its step has run, and -1 when it is binned. Nothing in `_events` is updated or deleted, unless the app trims it with rannoch-events-trim.

Each event goes to a lane, and each lane is written and read on its own: see "Lanes". The queue hands each due event at status 0 to the processor for its `ty`. The queue calls a step, which is a processor; it does not call a flow. The flow says what follows: the step's result is sent on as the payload of an event for the next processor, and the last step's 2 carries its result. To write, a processor uses rannoch-store and the app's ontology crate: it sends its data to the ontology, which chooses what to do with it. Rannoch takes no part in that choice. [`docs/queue.md`](docs/queue.md) follows one event through the queue, and [`docs/flow.md`](docs/flow.md) covers flows, processors and the payload.

A read is not an event. An app asks a query and waits for the answer: a query processor answers at once, with nothing written to the inbox, `_events` or the queue. [`docs/reading.md`](docs/reading.md) shows how an app reads.

## The crates

| Crate | What it does |
|---|---|
| `rannoch-settings` | The app's settings file, loaded once and held for the life of the process; each crate, rannoch's and the app's, reads its own section with `section`. |
| `rannoch-core` | The `Event` and its `Status`, `clock`, and `Rannoch`: opened with a `Config`, it loads the settings when the app has not, applies the store's pending migrations, then puts each event sent through a `Sender` in its lane, and hands each query to the `Config`'s `asks`; each lane hands its batches to the `Append`. `migrator()` is the migrations of every crate whose tables every app has, as one migrator; an optional crate's are not in it. |
| `rannoch-store` | Opens the app's SQLite file against that migrator, and reports pending migrations without applying them. `Store` is core's `Storage`: it applies them, and checkpoints the WAL every `checkpoint_every_ms` of its `[store]` section, once a second by default, while it lives. `Store::connection` opens a connection to the one store. |
| `rannoch-events` | Owns `_events`; the one row written there by anything else is the queue's -1 for an event whose `ty` is not the app's, which `Sender::send` cannot take. `Events` is core's `Append`: it writes each batch in one transaction, then signals the queue. |
| `rannoch-queue` | One loop for each lane: with a worker free, it reads the lane's next event at status 0 after its cursor, sends the event's 1, and runs the processor for its `ty`; retries a failed run while its chain has attempts left, and sends a -1 naming the reason for each failure about an event, such as an event whose `ty` has no processor. When a step has ended for good, it has the flows take the run back. |
| `rannoch-flow` | `Wired::read` reads the app's flow files from its flows folder at start, wires the registry's processors by them, and refuses what does not fit. `Wired` is the queue's flows: it runs each step, sends what follows, its `next` or the first `if` that matches its result, and takes a run back. It is also the `asks` that answers queries. |
| `rannoch-processor` | The base every processor is built on: the `Processor` trait and the `Registry`. The app registers each processor in the registry under a name and a number; it refuses a name or a number given twice, and is the one list of name, number and processor. The queue reaches a processor through it by `ty`, and a flow file by name. The registry holds the app's warm hoods, `Registry::hoods`, and folds into them what the ontology reports with `wrote`. |
| `rannoch-processor-agent` | A stock processor that calls an agent the app reaches through `Agent`. |
| `rannoch-processor-onnx` | Stock processors that run a local ONNX model: `Infer`, `Embed` and `Classify`, through ort, or through tract with the `tract` feature. |
| `rannoch-processor-retrieve` | A stock processor that queries one of the app's outside sources through `Source`. |
| `rannoch-events-trim` | `Trimmed`, which wraps the app's append and, after it commits a batch, deletes the event of each 2 whose lane has `events_trim = true`, with its status rows. |
| `rannoch-events-log` | `Log` wraps the app's append with the log file's path from its settings, and after the append commits a batch, writes each of its events to that file as one JSON line, save those of a lane with `events_log = false`. |
| `rannoch-graph` | Walks and reads over the app's own ontology tables, as functions the app's processor or ontology crate calls. `Hoods::walk_from(options, node)` walks from a node over the tables and columns the app names, as of an `at` when its options give one, through warm hoods: it keeps what it reached in memory as a hood. The app's hoods are its registry's. On a connection the app opened with `Store::connection`, `as_of(conn, table, key, time, node, at)` reads a row as of a time, by valid or by recorded time; `edges(conn, table, from, time, node, at)` reads a node's rows as of a time; `why(conn, table, key, event, node)` gives the event that wrote a row and its source chain; and `score(conn, scorer, options, node)` scores the nodes near a node by each `Scorer`: Katz, page rank, shared neighbours and learned weight. It has no tables. |
| `rannoch-uncertainty` | Optional. Keeps what an app's agents expected of what they did, and what somebody else saw come of it, and tells the next one: three steps, `guess`, `predict` and `witness`, and a query, for each kind of thing the app does, and a query for what nobody has looked at in time. Its tables are in the app's store only when the app adds the crate. See [`docs/uncertainty.md`](docs/uncertainty.md). |

## The settings file

Rannoch's settings are one TOML file, loaded once by rannoch-settings and held for the life of the process; there is no reload, so a change takes effect at the next restart. The app loads it with `rannoch_settings::load(path)` before anything else, or else the first `Rannoch::open` loads the file at `Config::settings`, or, with none, `rannoch.config.toml` in the directory of the running binary. A missing file, a missing section, or a section that does not read as its type gives that section's defaults; a file that does not parse fails `load`, and `Rannoch::open` with `Error::Config`. `Rannoch::open`, `Queue::start` and `Wired::read` read the `[lane.<name>]` sections as one: a value in any of them that does not read, as `workers = -1`, drops every lane the file names, a `bypass = true` lane among them. Every `ty` then goes to the default lane, `Wired::read` checks no query lane, and `Rannoch::open` still succeeds.

Each crate reads its own section; an app's crate reads its own with `rannoch_settings::section::<T>(name)`, as `T`'s defaults when the section is missing.

| Section | Keys, with their defaults | Read by |
|---|---|---|
| `[lane.<name>]` | `tys`, the `ty` values whose events go to the lane; `memory_limit_bytes` (8 MB); `heartbeat_ms` (20); `workers` (1); `batch` (1), how many of its events the lane picks up in one read: more helps a lane whose steps are short, up to 1.3 times the events a second by a batch of 32, and little once a step writes; it costs the memory of the events held, each its payload and about 130 bytes, and holds the queue's one connection to the store, which every lane shares, longer for each read; the scheduled lane takes no batch; `bypass` (`false`); `events_log` (`true`); `events_trim` (`false`) | `Rannoch::open`, `Queue::start`, `Wired::read`, `Log::new`, `Trimmed::new` |
| `[queue]` | `attempts`, `first_wait_ms`: each, when present, replaces that value of the `Settings` passed to `Queue::start` | `Queue::start` |
| `[flow]` | `dir`, the app's flows folder (`flows`) | `Wired::read` |
| `[store]` | `cache_size_kib` (65536), `checkpoint_every_ms` (1000), `synchronous` (`"normal"`; or `"full"`, `"off"`), `wal_autocheckpoint`, the WAL's size in pages at which a commit checkpoints it (0, which leaves checkpoints to `checkpoint_every_ms`) | `Store::new` |
| `[events-log]` | `path`, which replaces the one passed to `Log::new` | `Log::new` |
| `[graph]` | `hood_decay_ms`, how long a hood goes unwalked before it is released, in milliseconds (30000) | `Hoods::default`, which `Registry::default` calls |

`Wired::read`, `Registry::default`, `Store::new`, `Log::new` and `Trimmed::new` read their sections when they are called, so the app loads its settings before them: see step 0 of "Starting rannoch in an app". `Rannoch::open` fails with `Error::Config` when the same `ty` is listed in two lanes, a listed `ty` is not one of the app's, the default lane or the scheduled lane has `bypass = true`, or a lane's section has an `events` key.

A lane with `bypass = true` carries queries, not events: its `ty`s are answered at once, outside the queue, and its other settings do nothing. `Wired::read` refuses at start a query lane that lists a `ty` whose processor is not a query. [`docs/reading.md`](docs/reading.md) sets one up.

With `synchronous = "normal"` a process that dies loses no commit, but a power loss or an operating-system crash can take back the latest commits, though it never leaves the file corrupt: [After a power loss](docs/queue.md#after-a-power-loss) says which. An app that must keep every commit through a power loss sets `"full"`, and each commit then waits for the disk. `"off"` never syncs, and a power loss can then leave the file corrupt.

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
- **Read by its own cursor.** In the queue, each lane has its own cursor: the id of the last event it read, or, after a read that found nothing left to do, of the last event that read passed. A lane reads as many events at a time as its `batch` says, one by default: when it has a worker free and holds no event, it reads its next events after the cursor, then takes them in id order, sending each one's 1 as its run starts. The events it holds and has not run are in memory only, with no 1, so a stop leaves them as they were and they run at the next start. A lane that is slow or runs a large event does not hold up another lane.
- **In id order.** With one worker, the default, a lane runs each event to its result before it starts the next. With several `workers`, runs start in id order and may finish in any; a lane for long work is a lane with more workers.
- **The scheduled lane** takes every event with a `run_at`, whatever its `ty`, so a retry runs here too. It reads them in id order with a cursor, as every lane does, but all at once: it keeps each one's id and `run_at` in memory until its time comes, and then reads the event and runs it.

## Time

Every time rannoch reads or waits on goes through `rannoch_core::clock`, on tokio's time: `elapsed()` is tokio's time, `now()` is the wall time when the clock started plus tokio time since, and `new_id()` is a UUIDv7 made from `now()`. So freezing tokio's clock, as `#[tokio::test(start_paused = true)]` does, freezes wall time and new ids too, and `tokio::time::advance` moves all three by exactly what it is given. Every rannoch test runs with the clock frozen, and the workspace's `clippy.toml` refuses the real-time calls outside the clock: `std::thread::sleep`, `std::time::Instant::now`, `std::time::SystemTime::now`, `jiff::Timestamp::now`, `jiff::ZonedDateTime::now` and `uuid::Uuid::now_v7`.

The lanes run as tasks on the tokio runtime `Rannoch::open` is called in, and the queue on the one `Queue::start` is called in; each starts a runtime of its own when called outside one. Each query runs as a blocking task on rannoch's runtime. `rannoch.shutdown()` and `queue.join()` block, so async code calls them through `tokio::task::spawn_blocking`.

## Starting rannoch in an app

The store opens a connection only once no migration is pending, so the order matters. [Put together](docs/reading.md#put-together) gives these steps as code.

0. Load the settings with `rannoch_settings::load(path)`. `Wired::read` reads `[flow] dir` and the lanes, and `Registry::default` makes hoods that read `[graph]`, so an app with processors loads its settings before either: read before, `Wired::read` sees the default folder and no query lane, and checks none. `Store::new`, `Log::new` and `Trimmed::new` read their sections too. `Rannoch::open` loads the settings only when the app has not, in step 6, after all of these.
1. Make the store with `Store::new(path, rannoch_core::migrator())` and apply its pending migrations through `Storage`: `pending`, then `apply`, the calls `Rannoch::open` makes before anything else.
2. Open each connection with `rannoch_store::open(path, &migrator)`, which returns `Opened::Ready` with the connection once nothing is pending.
3. Make the registry with `Registry::default()`, register each processor under its name and its number, and hand the registry to `Wired::read`, which reads the flow files and wires the processors by them. It refuses at start what does not fit: see [What is refused at start](docs/flow.md#what-is-refused-at-start). A processor that walks takes the registry's hoods, `registry.hoods().clone()`, before `Wired::read` takes the registry. Flow files are read here, so a new or edited flow needs a restart and no build.
4. Make the signal channel with `tokio::sync::mpsc::unbounded_channel()`. The append signals on its sender once a batch has committed, and each lane in the queue reads on that signal; it does not poll.
5. Make the append: `Events::new(conn, signal)`, wrapped in `Log::new(append, path)` for the events log, and in `Trimmed::new(append)` for trimmed lanes.
6. Open rannoch with `Rannoch::open`, its `Config` holding the store, the append, the `Wired` as `asks` when the app asks queries, and the settings file's path when the app has not loaded it.
7. Start the queue with `Queue::start`, over a connection, the receiver, `rannoch.sender()`, the `Wired` as an `Arc`, and its `Settings`: `Settings::new(first_wait)`.

Producers send events with `Sender::send`. To stop, drop any signal sender the app kept, call `rannoch.shutdown()`, then `queue.join()`. Stopping this way is the app's, as is sending again what a crash lost: see "What the app owns".


## What you can rely on

- **An accepted event is in memory until its lane hands it over.** `Sender::send` gives the event a UUIDv7 id and puts it on its lane's heap. When `Config` has an append, each lane hands its whole heap to the append as one batch once its `heartbeat_ms` expires or its heap reaches `memory_limit_bytes`, and the events are on disk once that batch commits; with no append, nothing is handed over. A process that dies before the commit loses them. A power loss or an operating-system crash can also take back a batch that committed: see [After a power loss](docs/queue.md#after-a-power-loss).
- **`Events` writes a batch whole or not at all,** in one transaction, apart from an event whose data does not serialize: see "How it fails". Rows in `_events` are only added, unless the app trims them with rannoch-events-trim.
- **Each lane reads only its own events, in id order.** A lane reads them by `ty`, the scheduled lane by `run_at`, after the last id it read or passed, in one snapshot of the store, sends each one's 1 as its run starts and runs it with the lane's `workers` (1 by default). The cursor is in memory and starts at the beginning: a lane's first read passes its finished events, and grows with them. The scheduled lane runs each event once its `run_at` comes.
- **After any stop, an event that has no result is run again.** An event is left to do while it has no 2 and no -1, and that is all rannoch keeps about where the queue was. A lane that starts reads from the beginning and takes each such event in its turn, under its own id. One that already has a 1 was running when rannoch stopped, by a crash or a shutdown mid-run: it gets a second 1 and runs its down before its up, as a retry does. One whose 1 was lost runs its up again with no down before it. Its run may therefore happen twice. An event whose retry is on disk is not run again: its run failed, and its lane sends the -1 the stop lost, with the reason the retry carries. [`docs/queue.md`](docs/queue.md#when-your-app-starts-stops-or-crashes) sets out what happens at start, and what it asks of the app.
- **A step's result is the next event's payload.** The payload is bare data: what the next step needs, with no step number, no history and no metrics. The last step's 2 carries its result; a step with something after it has a 2 that says only that it ran. The record is the replay: each event's payload is a step's input, the statuses and ids give the timing, and `source` gives the chain.
- **A failed run is retried, with backoff.** The queue sends a retry: a new event with the failed one as its `source` and the failure's reason as its data, due after `first_wait`, doubled for each failed attempt before it, until the chain has had `attempts` (10 by default). A retry has a `run_at`, so it runs on the scheduled lane, and its step runs again on the payload of its first attempt.
- **A link ends without anything being erased.** A link ends when its weights sum to zero: the app adds the weight that cancels it, and every row stays in the store. A walk whose table names a `weight` stops following the link from then on. A NULL weight counts as 0. Weights cancel exactly only when they are whole numbers.
- **A warm hood is never behind a step's result, for what the ontology reports.** A walk of a node reads the store once and is kept as a hood; later walks read the hood. When a processor's up or down returns, the hoods holding a node the ontology reported writing to are brought up to date before the step's 2 or -1 is sent. A write the ontology does not report reaches no hood until the hood is released. A hood not walked for `hood_decay_ms` is released. [`docs/reading.md`](docs/reading.md#hoods) covers hoods.
- **A query writes nothing.** It is answered at once: it sends no event, stores no row, and is never a row in `_events`.


## How it fails

- **A hand-over that fails** is logged at `error`, and the batch goes back on its lane's heap ahead of what arrived since; the lane tries again at its next batch, with no limit. A hand-over fails when the store cannot write the batch or commit it, as while another connection holds its write lock past the append's busy timeout. A batch that can never be written therefore stops its lane: every later hand-over includes it, nothing more from that lane reaches the disk, and its heap keeps growing. The other lanes go on.
- **The last hand-over at shutdown** is not retried: if it fails, the failure is logged and its events are lost.
- **A step that fails** gets its event a -1, its data the reason, and nothing is sent on. A -1 stops the flow at that step, and it cannot go on until the step has its 2. The queue retries the step as above, running its down before each retry. When the step has used all its attempts, the flow walks back: the downs run from that step back to the first, each an event like any other, whose payload says it is a down. A down that fails is not retried: it is logged as an error, and nothing recovers from it; the downs of the steps before it still run. Five failures are not retried, and the flow walks back at once: a payload that does not fit the processor's input struct, which fails the step before it runs, with serde's reason; an event whose `ty` is not the app's; an event whose `ty` has no processor, which gets a -1 saying "no processor"; a run that panics; and a failed run whose retry's wait passes what a time can hold. [When a step fails](docs/flow.md#when-a-step-fails) says which steps each walks back.
- **An event whose data does not serialize** is not written. In its place a -1 is sent: for a 2, for the event it records; for any other event, for that event itself, by the id it was accepted with, though that id is not in `_events`. Its data is `data: ` and serde's message, as `data: key must be a string`. The rest of the batch commits, so the lane goes on.
- **A query that fails** gives the app the reason as its answer, and nothing is recorded. [Asking](docs/reading.md#asking) lists each case.
- **After `shutdown`**, `Sender::send` and `Sender::query` return `Closed`; rannoch stops adding new. A query already running finishes, and `shutdown` waits for it. A run that is going finishes, but its result is refused, so its event runs again at the next start. `queue.join()` returns only once every sender of the append's signal is dropped, so a signal sender the app keeps makes it wait for good; it also waits for every run the queue started. When the queue's task or a lane's loop panicked it returns `Error::Queue`, and runs already started may still be going.
- **A read the queue cannot make,** of a lane's events or a chain, is logged at `error` and made again after `first_wait`. A row in `_events` that rannoch never writes, such as an id that does not parse, is logged and passed over.
- **The store's checkpointer,** when it cannot open its connection or checkpoint the WAL, logs at `error` and tries again a second later.
- **A second process** on the same store is not stopped by rannoch.

## What was measured

The inbox benchmark runs on demand, not in CI: `cargo bench -p rannoch-core --bench inbox` sends 1,000,000 events from one producer on a real-time runtime and prints the events a second the inbox accepts, the commit rate and the send-to-commit p99.

## What the app owns

- One process opens the store and runs rannoch over it. Keeping a second process from doing the same is up to the app.
- A proper shutdown. The app drops any signal sender it kept, calls `rannoch.shutdown()`, then `queue.join()`, and waits for both, so what was on the heaps is written. A process that is killed, or exits without these, loses what was on the heaps. A run still going when `shutdown` is called has its result refused, as after a crash: its event keeps its 1, and runs again at the next start, down first. [`docs/queue.md`](docs/queue.md#when-your-app-starts-stops-or-crashes) shows how an app lets its runs finish first.
- Sending again what a crash lost. When it starts, every lane reads each of its events that has no result, so the app does not check or repair the queue. What the queue cannot find is an event that was sent and lost from a heap before its batch committed: it never reached `_events`. The app, which sent it, sends it again. After a power loss or an operating-system crash, an event whose batch committed can be gone the same way, and the app sends it again too: see [After a power loss](docs/queue.md#after-a-power-loss). A run that stopped between a step and what follows it is the same case: see [What this asks of your app](docs/queue.md#what-this-asks-of-your-app).
- Rannoch keeps one app's file on one machine. Moving knowledge between machines is the app's.
- Its shape: its ontology crate's tables, and what they mean. rannoch-graph has no tables; its walks read the tables and columns the app names.
- What becomes of the data its processors send to the ontology: the ontology chooses. It also reports the nodes it wrote to; a write it does not report leaves a warm hood as it was until the hood is released. See [What the ontology crate owns](docs/app-crates.md#what-the-ontology-crate-owns).
- Its processors, each written to suit its ontology, and the numbers it registers them under. A number is permanent: it is in every `_events` row for its processor.
- Where logs go. Rannoch emits through the `log` crate at `error` and `debug`.

## Docs

Each crate's documentation is in its source: `cargo doc --workspace --no-deps --open`.

- [`docs/queue.md`](docs/queue.md) follows one event through the queue, with a drawing.
- [`docs/flow.md`](docs/flow.md) covers flows, processors and the payload, with two drawings.
- [`docs/reading.md`](docs/reading.md) says how an app reads its knowledge.
- [`docs/app-crates.md`](docs/app-crates.md) says how an app makes its own processor crates and its own ontology crate.

## License

MIT
