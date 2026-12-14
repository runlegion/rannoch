# Your app's own crates

An app on rannoch keeps its work in two kinds of crate of its own: processor crates, which hold the processors its flows wire together, and an ontology crate, which holds its ontology: its tables, what they mean, and what becomes of the data its processors send it. Each is an ordinary crate.

## A processor crate

A processor does one thing to data. It knows nothing of the flow it sits in. [Flows, processors and the payload](flow.md) covers how processors are wired and what passes between them.

### Its processors

Every processor is built on `rannoch-processor`, the base, and lives in a `rannoch-processor-*` crate: rannoch's stock ones, and the app's own, written to suit its ontology.

- **An input struct and an output struct.** Before the step runs, the event's payload is read into the input struct with serde. Data that does not fit fails the event, with serde's reason. The output struct is the step's result, and the payload of whatever follows.
- **An up and a down.** The up does the step's one thing; the down takes it back. The down is the one thing an author must get right: given the payload the up was given, it takes back whatever of that payload is there, whether the up did nothing, did half, or was already taken back. Rannoch runs the down before each retry, and runs the downs back to the first step when a step has used all its attempts. See [When a step fails](flow.md#when-a-step-fails).
- **The step's id.** Beside the payload, the up and the down are given the id of their step's first attempt. It is the event's own id the first time, the same id on every retry, and the same id again for the step's down when a flow walks back. The payload does not carry it.
- **A down on a link must cancel only what its own step wrote.** See [What the ontology crate owns](#what-the-ontology-crate-owns).
- **A query, or not.** A processor says whether it is a query. A query lane takes only queries. There are no other kinds of processor.
- **It sends its data to the ontology.** To write, a processor uses rannoch-store and the app's ontology crate. It does not write rows of its own: it sends its data to the ontology, and the ontology chooses what to do with it.
- **Its own SQL for reading** lives in the crate's `queries.rs`.

### Registering them

The app registers each processor with the base, in Rust, at build, under a name and a number.

- **The name** is what a flow document's step calls it by.
- **The number** is its `ty`. It is written in every `_events` row for the processor, so it never changes.
- **The base refuses a name or a number given twice,** and does not make up numbers.
- **One registration, one place in the wiring.** The same code used at two places is registered twice, under two names and two numbers.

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

The app's store holds one schema, rannoch's tables and the app's together, so the app's `build.rs` gathers every crate's migrations into the app's own `migrations/` directory, which the app commits as it commits `Cargo.lock`. It build-depends on each crate with tables: rannoch-events and its ontology crate.

```rust
/// The migrations directory of every crate with tables.
const CRATES: &[&str] = &[rannoch_events::MIGRATIONS_DIR, onto_pay::MIGRATIONS_DIR];
```

For each directory it prints `cargo:rerun-if-changed`, and copies each migration into `migrations/`, writing a file only when its bytes differ and removing one that no crate has any more. It then applies them in memory with migratr's `load_dir` and `up`, and writes `schema.json` beside them with `write_schema`, again only when its bytes differ. rannoch-core's `build.rs` does the same for rannoch's own crates.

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

That down is safe to run twice, after an up that wrote nothing, and after an up that wrote half, and it leaves another step's weight on the same link alone. No row is updated or deleted, so a walk as of a time before the down still follows the link.

The ontology also says which nodes it wrote to, each time it writes, so that the hoods holding them are brought up to date. A write it does not report is not folded in, and a walk of a warm hood will not show it until the hood is released. See [Hoods](reading.md#hoods).

rannoch-graph has no tables: it gives tools for reading the graph, hoods, walks and the rest, as traits, impls and macros, and the app applies them to its ontology in Rust. A processor calls them, adds its own SQL in its crate's `queries.rs`, and formats the answer. [Reading your app's knowledge](reading.md) covers reading.
