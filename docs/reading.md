# Reading your app's knowledge

An app writes its knowledge with events and reads it with queries. A query is not an event: it has no id and no status, and it is never a row in `_events`. Nothing is written to record that it happened.

## What an app sets up to read

1. **A query processor.** A processor says whether it is a query: its `query` returns true. Like any processor it has an input struct and an output struct, and the app registers it with the base under a name and a number. See [Your app's own crates](app-crates.md). A query runs only the processor's up, handed the nil id, for a query has no step.
2. **A lane for queries,** marked `bypass = true`, that lists the query's `ty`:

   ```toml
   [lane.reads]
   tys = [81]
   bypass = true
   ```

   A query lane takes only queries. A `ty` it lists whose processor is not a query is refused at start, by `Wired::read`. An event of a `ty` it lists is refused too: `Sender::send` returns `Config`. The default lane and the scheduled lane are never query lanes: `bypass = true` on either fails `Rannoch::open` with `Config`. The lane's other settings do nothing.
3. **rannoch-flow's `Wired` as `asks`,** in the `Config` rannoch opens with. It answers each query. With no `asks`, every query fails with `Config`.

A query needs no flow file. A query's flow has no `next` and no `if`, so a query processor named in a flow file that has a `next` is refused at start.

### Put together

The code follows the README's [Starting rannoch in an app](../README.md#starting-rannoch-in-an-app). `migrator()` is the app's own, from [The app's store](app-crates.md#the-apps-store), and its store has a `links` table. The settings file holds the query lane above and `[flow] dir`, and the flows folder exists, though no flow names `near`.

The query processor walks `links` from a node:

```rust
use rannoch_graph::Hoods;
use rannoch_processor::Processor;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

/// What the app asks about: a node.
#[derive(Deserialize)]
struct Node {
    node: String,
}

/// A query processor: the nodes within 3 hops of a node, over the app's `links`.
struct Near {
    hoods: Hoods,
}

impl Processor for Near {
    type Input = Node;
    type Output = Value;

    fn query(&self) -> bool {
        true
    }

    fn up(&self, input: Node, _step: Uuid) -> Result<Value, String> {
        let options = json!({
            "via": { "links": { "from": "from_id", "to": "to_id", "weight": "weight" } },
            "hops": 3,
            "cap": 10,
        });
        self.hoods.walk_from(&options, &input.node)
    }

    fn down(&self, _input: Node, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}
```

The app starts:

```rust
use std::error::Error;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rannoch_core::{Ask, Config, Rannoch, Storage};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_processor::Registry;
use rannoch_queue::{Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;

/// A connection to the migrated store at `db`.
fn ready(db: &Path) -> Result<Connection, Box<dyn Error>> {
    match rannoch_store::open(db, &migrator())? {
        Opened::Ready(conn) => Ok(conn),
        Opened::Pending(versions) => Err(format!("migrations pending: {versions:?}").into()),
    }
}

/// Starts the app in the order the README gives.
fn start(settings: &Path, db: &Path) -> Result<(Rannoch<u16, Value>, Queue), Box<dyn Error>> {
    // 0. The settings, before the registry and `Wired::read`.
    rannoch_settings::load(settings)?;

    // 1. The store, with its pending migrations applied.
    let store = Arc::new(Store::new(db.to_owned(), migrator()));
    if store.pending()? {
        store.apply()?;
    }

    // 3. The registry and its hoods, each processor, then the flow files.
    let mut registry = Registry::<u16>::default();
    let hoods = registry.hoods().clone();
    registry.register("near", 81, Near { hoods })?;
    let wired = Arc::new(Wired::<u16, Value>::read(registry)?);

    // 4 and 5. The signal channel, and the append.
    let (signal, wake) = tokio::sync::mpsc::unbounded_channel();
    let append = Events::new(ready(db)?, signal);

    // 6. Rannoch, with the wiring as its asks.
    let rannoch = Rannoch::open(Config {
        store: Some(store),
        append: Some(Arc::new(append)),
        asks: Some(Arc::clone(&wired) as Arc<dyn Ask<u16, Value>>),
        settings: None,
    })?;

    // 7. The queue, on the same wiring.
    let settings = Settings::new(Duration::from_millis(100));
    let queue = Queue::start(ready(db)?, wake, rannoch.sender(), wired, settings);
    Ok((rannoch, queue))
}
```

The app's `ty` here is a plain `u16`; an app may use an enum of its own, as rannoch-core's crate docs do. Call `Store::new` once: each call replaces the process's one store and starts another checkpointer.

## Asking

A query is answered at once: the app asks and waits for the answer. When the query fails, the error is the answer. Nothing touches the inbox, `_events` or the queue.

`Sender::query` returns at once with a receiver; the answer arrives on it when the processor's up returns. Each query runs as a blocking task of its own on rannoch's runtime, so a slow query holds up no other.

```rust
/// Asks which nodes are near `a`, and waits for the answer.
async fn ask(rannoch: &Rannoch<u16, Value>) -> Result<(), Box<dyn Error>> {
    let answer = rannoch.sender().query(81, json!({ "node": "a" }))?;
    match answer.await {
        Ok(Ok(near)) => println!("near a: {near}"),
        Ok(Err(reason)) => println!("the query failed: {reason}"),
        Err(_) => println!("the answer was dropped: an Ask other than Wired panicked"),
    }
    Ok(())
}
```

There are five outcomes, at two different moments:

| When | What | Why |
|---|---|---|
| `query` returns | `Err(Error::Config)` | the `ty` is not listed in a lane with `bypass = true`, which is so for every event's `ty`, or the `Config` has no `asks` |
| `query` returns | `Err(Error::Closed)` | rannoch is shutting down; a query already running finishes, and `shutdown` waits for it |
| the receiver resolves | `Ok(Ok(answer))` | the up's output, as JSON |
| the receiver resolves | `Ok(Err(reason))` | the query failed, and says why |
| the receiver resolves | `Err(RecvError)` | an `Ask` other than `Wired` panicked and dropped its answer |

With `Wired`, a query fails with:

- **serde's message** when the data does not read into the processor's input, as ``missing field `node` ``; the up is not run.
- **the up's error,** as the processor wrote it.
- **`the run panicked: ` and its message** when the up panics. The app gets the panic as its answer.
- **serde's message** when the up's output does not write as JSON.
- **`no processor`** when no processor is registered under the `ty`. `Wired::read` does not refuse a query lane that lists such a `ty`.

## What a query processor does

It reads the graph and formats the answer. It writes nothing: a query sends no event and stores no row.

- **It walks through the registry's hoods.** `Hoods::walk_from(options, node)` walks from `node` and gives `{"nodes": [{"id", "hops"}, ..], "cut": bool}`: each node reached, the root left out, once with its fewest hops, nearest first and then by id, at most `cap` of them, and whether the cap cut the walk.
- **The app's hoods are its registry's.** The app takes them with `registry.hoods().clone()` before `Wired::read` takes the registry, and gives a clone to each processor that walks; clones share the hoods. The registry folds what processors write into them. A `Hoods` the app makes itself is folded by nothing.
- **The options name the app's tables and columns:** `{"via": {T: {"from": F, "to": D, "time": W, "weight": X}, ..}, "hops": n, "cap": m, "at": t}`. The walk follows each table T from its column F to its column D, at most n hops. To follow a table the other way, swap its `from` and `to`. `weight` is optional: see "Links that end". `time` and `at` are optional: see "Reading as of a time". Node ids are read as text.
- **It walks as of a time when its options give `at`,** a whole number of ms, and reads the store as it is now when they give none. It reads through `rannoch_store::Store::connection`, the one store, which `Store::new` sets. An `at` that is not a whole number, an option that does not parse, or a store that cannot answer, fails the walk with the reason.
- **It reads with rannoch-graph's other utils** for what a walk does not give: functions it calls on a connection it opens with `rannoch_store::Store::connection()`. `as_of(conn, table, key, time, node, at)` reads a row as of a time; `edges(conn, table, from, time, node, at)` reads a node's rows as of a time; `why(conn, table, key, event, node)` gives the event that wrote a row, then its source chain; `score(conn, scorer, options, node)` scores the nodes near a node by a `Scorer`: `Katz`, `PageRank`, `Shared` or `Learned`. rannoch-graph's crate docs give each one's options and answer. An ontology crate calls them the same way.
- **Its own SQL** lives in its crate's `queries.rs`, for what neither gives, and returns the answer as its output struct.

## Reading as of a time

An app that keeps when each fact was true, and when it learned it, reads a fact as of a time with `as_of`. Its time column holds one of two times:

- **Valid time,** a number of ms: when the fact became true, as the app writes it.
- **Recorded time,** the id of the event that wrote the row, a v7 id as text: when the app learned it.

`as_of` tells them apart by what the column holds, and gives the row with the greatest time at or before `at`, or null when there is none. `edges`, and a walk whose options give `at`, read a time column the same way. So the column's type matters to a reader:

- **Declare valid time `INTEGER`.** A number kept in a `TEXT` column is stored as text, so it is read as recorded time, compared with an event id, and the read gives no rows or the wrong ones, with no error.
- **Keep one kind of time in a column.** Each row is read by what it holds, so a column holding both is read by two clocks at once.
- **A row whose time is NULL is in no as-of read,** though a walk with no `at` follows it.
- **A via that does not name its `time`,** or names it under another key, as `tiem`, is followed whole, whatever the `at`.

The app's `doc_titles` table has a `doc`, a `title`, its `valid` time and its `event`. A title written at 2,000 and valid from 1,500 was true as of 1,700, but not yet known then:

```rust
use rannoch_graph::as_of;
use rannoch_store::Store;
use serde_json::{Value, json};

/// The title of `doc` as of `at` ms: the one true then, by valid time, and the one the app had
/// recorded by then, by recorded time.
fn title_at(doc: &str, at: i64) -> Result<Value, String> {
    let conn = Store::connection().map_err(|e| e.to_string())?;
    let read = |time| as_of(&conn, "doc_titles", "doc", time, doc, at).map_err(|e| e.to_string());
    let valid = read("valid")?;
    let recorded = read("event")?;
    Ok(json!({ "true": valid["title"], "known": recorded["title"] }))
}
```

## Links that end

An app records that one thing links to another, and later that the link is no longer true. Nothing is erased: the app adds the weight that cancels the link, so that its weights sum to zero. A walk whose table names a `weight` stops following the link from then on, and the rows stay in the store. A NULL weight counts as 0, so a link whose rows are all NULL is not followed. Weights cancel exactly only when they are whole numbers: write 1 and then -1, never 0.1 and 0.2 and then -0.3. A processor's down that takes a link back must cancel only what its own step wrote: see [What the ontology crate owns](app-crates.md#what-the-ontology-crate-owns).

## Hoods

A hood is what a walk reached, kept in memory so that later walks do not read the store. Hoods are part of every walk: an app does not ask for one.

**How a hood is made and read**

- **The first walk of a node reads the store and is kept,** as a hood rooted at that node. A later walk of the same node with the same options reads the hood and no store.
- **A walk from inside a hood reads the hood too:** a walk of any node the hood holds, over the same tables and within the depth the hood has left from that node, when the hood's cap did not cut it and neither the walk nor the hood has an `at`. It gives what the same walk read fresh would. A walk with an `at` reads only its own hood.
- **Any number of callers walk a warm hood at once.** Readers do not wait on each other.
- **A walk that no hood answers reads the store with every hood held,** so other walks wait for it.
- **Only walks are answered from memory.** A processor's own SQL reads the store.

**How a hood stays current**

- **When a processor's up or down returns,** each hood that holds a node it wrote to reads that node's edges again from the store. This happens whether the up or down worked, failed or panicked, since what it wrote is in the store either way.
- **It happens before the step's 2 or -1 is sent.** A reader who sees a step's result never reads a hood from before that step's writes.
- **The ontology says which nodes it wrote to,** with `rannoch_processor::wrote`, on the thread its up or down runs on: see [What the ontology crate owns](app-crates.md#what-the-ontology-crate-owns). A write it does not report is not folded in: the hood stays as it was until it is released.
- **A write that ends a link a hood holds** has the hood read again whole.
- **A write that touches no warm hood changes none,** and costs no read of the store.
- **While a hood is brought up to date, every walk waits,** of that hood and of any other. A large hood takes as long to bring up to date as to read fresh. No walk ever sees a hood half done.
- **A hood whose read fails is dropped,** so its next walk reads the store.

**How a hood is released**

- **A hood not walked for `hood_decay_ms` is released** (in `[graph]`, 30,000 by default), at the next walk or the next write that is folded. Its next walk reads the store again.
- **Each walk of a hood resets its decay.** Bringing it up to date does not.
