# Your app's own crates

An app on rannoch keeps its work in two kinds of crate of its own: processor crates, which hold the processors its flows wire together, and an ontology crate, which holds its ontology: its tables, what they mean, and what becomes of the data its processors send it. Each is an ordinary crate.

## A processor crate

A processor does one thing to data. It knows nothing of the flow it sits in. [A processor](flow.md#a-processor) says what each part of one is for and what its down must do, and [Flows, processors and the payload](flow.md) covers how processors are wired and what passes between them.

### Its processors

Every processor implements `rannoch_processor::Processor`, the base, and lives in a `rannoch-processor-*` crate: rannoch's stock ones, and the app's own, written to suit its ontology. This one records that a doc cites another, through the app's ontology crate, here `onto`:

```rust
use std::sync::Mutex;

use rannoch_processor::Processor;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The payload: a doc and a doc it cites.
#[derive(Deserialize)]
pub struct Cite {
    doc: String,
    cited: String,
}

/// The result, and so the payload of the step that follows.
#[derive(Serialize)]
pub struct Cited {
    doc: String,
}

/// Records that a doc cites another, through the app's ontology crate, `onto`.
pub struct Record {
    conn: Mutex<Connection>,
}

impl Record {
    /// The processor, writing through `conn`.
    pub fn new(conn: Connection) -> Self {
        Self { conn: Mutex::new(conn) }
    }
}

impl Processor for Record {
    type Input = Cite;
    type Output = Cited;

    fn up(&self, input: Cite, step: Uuid) -> Result<Cited, String> {
        let conn = self.conn.lock().map_err(|e| e.to_string())?;
        onto::link(&conn, &input.doc, &input.cited, step).map_err(|e| e.to_string())?;
        Ok(Cited { doc: input.doc })
    }

    fn down(&self, input: Cite, step: Uuid) -> Result<(), String> {
        let conn = self.conn.lock().map_err(|e| e.to_string())?;
        onto::unlink(&conn, &input.doc, &input.cited, step).map_err(|e| e.to_string())
    }
}
```

- **`Input` and `Output`** are its input struct and its output struct, read and written with serde.
- **`up` and `down`** are each handed the payload and `step`, the id of the step's first attempt. A down on a link must cancel only what its own step wrote, so `onto` names each row it writes for `step`: see [What the ontology crate owns](#what-the-ontology-crate-owns).
- **`query`** is false unless the processor says so. A query processor is the subject of [Reading your app's knowledge](reading.md).
- **It writes through the ontology.** It holds a connection the app opened with `rannoch_store::open`, and hands its data to `onto`, which chooses what to do with it. It does not write rows of its own.
- **Its own SQL for reading** lives in the crate's `queries.rs`.

### Registering them

The app registers each processor in its `Registry`, under a name and a number, before it hands the registry to `Wired::read`. Here `conn` is a connection from `rannoch_store::open`:

```rust
let mut registry = Registry::<u16>::default();
registry.register("record", 10, Record::new(conn))?;
```

`register` refuses a name or a number given before, with `Refused`, and keeps the first. [Registering a processor](flow.md#registering-a-processor) says what the name and the number are for.

### Its settings and its clock

A processor crate that needs settings reads its own section of the app's settings file, the one file the README's "The settings file" describes, with `rannoch_settings::section::<T>("<name>")`: `T` is the crate's own type, and a missing section, or one that does not read as `T`, gives `T`'s defaults. The file is loaded once for the life of the process, so the crate reads its section after the app loads it, with `rannoch_settings::load` or at `Rannoch::open`.

A processor that reads the time or makes an id does it through `rannoch_core::clock`: `now()`, `elapsed()` and `new_id()`, all on tokio's time. A test that freezes tokio's clock, with `#[tokio::test(start_paused = true)]`, then freezes the processor's time and ids too, as every rannoch test does.

### rannoch's stock processor crates

`rannoch-processor-agent`, `rannoch-processor-onnx` and `rannoch-processor-retrieve` are generic: the app supplies what each reaches, as a `Source` for `rannoch-processor-retrieve`. Each crate's docs give its example.

## An ontology crate

An app's ontology is its schema: a class is a table, a property a column, a relation a foreign key, and the migrations are its history. The ontology crate keeps those tables in its own migratr migrations directory and says where it is, as rannoch-events does:

```rust
/// Where this crate's migratr migrations directory is, for the app's `build.rs`.
pub const MIGRATIONS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
```

```json
{"up": [{"op": "create_table", "table": "payments", "columns": [
  {"name": "order_id", "type": "TEXT", "primary_key": 1},
  {"name": "amount", "type": "INTEGER"}]}]}
```

### The app's build

The app's store holds one schema, rannoch's tables and the app's together, so the app's `build.rs` gathers every crate's migrations into the app's own `migrations/` directory, which the app commits as it commits `Cargo.lock`. It build-depends on each crate with tables: rannoch-events, its ontology crate, and each optional rannoch crate it adds that has tables. rannoch-uncertainty is one: it keeps tables of its own, whose names begin `_uncertainty_`, beside those of the app's ontology crate, and an app that does not add it has none of them. See [What we expected, and what came of it](uncertainty.md).

```rust
/// The migrations directory of every crate with tables.
const CRATES: &[&str] = &[rannoch_events::MIGRATIONS_DIR, onto_pay::MIGRATIONS_DIR];
```

For each directory it prints `cargo:rerun-if-changed`, and copies each migration into `migrations/`, writing a file only when its bytes differ and removing one that no crate has any more. It then applies them in memory with migratr's `load_dir` and `up`, and writes `schema.json` beside them with `write_schema`, again only when its bytes differ. rannoch-core's `build.rs` does the same for the rannoch crates whose tables every app has.

### The app's store

The app embeds the gathered directory, and uses that migrator wherever the README's "Starting rannoch in an app" uses `rannoch_core::migrator()`: for `Store::new` and for every `rannoch_store::open`.

```rust
fn migrator() -> migratr::Migrator {
    migratr::embed!("migrations")
}
```

### What the ontology crate owns

What its tables mean, and what becomes of the data a processor sends it. The ontology chooses what to do with that data.

It also chooses how to take that data back, when a processor's down sends it the same payload. Where the data is a link, taking it back means adding the weight that cancels it, and nothing is erased. A link's weight is a sum, and a sum does not say whose weights are in it. A down that only adds the weight that cancels the up's is wrong when it runs a second time, or runs after an up that wrote nothing: it leaves the link below zero, or, when another step's weight is on the same link, at zero, which ends that other step's link with nothing to show for it. So the ontology must be able to tell which weights a step wrote. One way that works:

- **Each weight row names the step that wrote it,** by the step's id, which rannoch gives the up and the down. A retry is a new event with a new id, and so is each down on the way back; keyed by their own ids, none of them would find what the first attempt wrote.
- **The down sums the rows that step wrote on the link.** That sum is what the step wrote and has not yet cancelled.
- **When the sum is not zero, the down adds one row that cancels it,** named for the same step. When it is zero, the down adds nothing.
- **The up adds its weight only when that sum is zero.** An up can run again with no down before it, when a crash lost its event's 1, and it then adds nothing more.

In the ontology crate, with the app's `links` table keyed by the step's id, that is:

```rust
use rannoch_processor::wrote;
use rusqlite::{Connection, params};
use uuid::Uuid;

/// What the step `step` wrote on the link from `from` to `to` and has not cancelled.
fn written(conn: &Connection, from: &str, to: &str, step: Uuid) -> rusqlite::Result<i64> {
    let sum = "SELECT coalesce(sum(weight), 0) FROM links
        WHERE step = ?1 AND from_id = ?2 AND to_id = ?3";
    conn.query_row(sum, params![step.to_string(), from, to], |r| r.get(0))
}

/// A link of weight 1 from `from` to `to`, named for the step that wrote it, unless that step's
/// own rows on the link already weigh something.
pub fn link(conn: &Connection, from: &str, to: &str, step: Uuid) -> rusqlite::Result<()> {
    if written(conn, from, to, step)? == 0 {
        let add = "INSERT INTO links (from_id, to_id, weight, step) VALUES (?1, ?2, 1, ?3)";
        conn.execute(add, params![from, to, step.to_string()])?;
        wrote("links", "from_id", from);
    }
    Ok(())
}

/// Cancels what the step `step` wrote on the link from `from` to `to`, and nothing more.
pub fn unlink(conn: &Connection, from: &str, to: &str, step: Uuid) -> rusqlite::Result<()> {
    let left = written(conn, from, to, step)?;
    if left != 0 {
        let add = "INSERT INTO links (from_id, to_id, weight, step) VALUES (?1, ?2, ?3, ?4)";
        conn.execute(add, params![from, to, -left, step.to_string()])?;
        wrote("links", "from_id", from);
    }
    Ok(())
}
```

That down is safe to run twice, after an up that wrote nothing, and after an up that wrote half, and it leaves another step's weight on the same link alone. That up is safe to run again with no down before it. No row is updated or deleted, so every row the link ever had stays in the store.

Both key on the step, so they cover every run of one event and of its retries. A payload that reaches the processor in a second event is a new step, with a new id: see [What this asks of your processors](queue.md#what-this-asks-of-your-processors).

The ontology also reports each node it writes to or takes a row back from, so that the hoods holding it are brought up to date, as `link` and `unlink` do:

- **It calls `rannoch_processor::wrote(table, column, node)`** once the write is committed: `table` is the table it wrote, `column` a column of the row that a walk goes from, and `node` the value the row holds there. A walk that follows the table the other way goes from its other column, so for such a walk the ontology reports that column and its value too.
- **It calls it on the thread the up or the down runs on, while it runs.** The up or the down calls the ontology directly, not from a thread or a task of its own. When the up or the down returns, the registry folds the reports into its hoods.
- **A report made at any other time, or on any other thread, is not kept.** It is logged as an error, for that write will not be folded.
- **A write it does not report is not folded in,** and a walk of a warm hood will not show it until the hood is released. See [Hoods](reading.md#hoods).

rannoch-graph has no tables: its walks and utils read the tables and columns the app names. A processor walks with `Hoods::walk_from`; it, or the ontology crate, calls rannoch-graph's utils, `as_of`, `edges`, `why` and `score`, on a connection it opens with `rannoch_store::Store::connection()`; it adds its own SQL in its crate's `queries.rs` for what neither gives, and formats the answer. [Reading your app's knowledge](reading.md) covers reading.
