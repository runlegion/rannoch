# Your app's own crates

An app on rannoch keeps its work in two kinds of crate of its own: `processor-*` crates, which hold its steps, and one ontology crate, which holds its tables and its reads over them. Every app supplies an ontology crate. Each is an ordinary crate. At load, rannoch checks the app's wiring against its steps' outlets, each step's options against its typed struct, and every query in every `queries.rs` against the migrated schema, and fails listing every error. The app's build gathers every crate's migrations, rannoch's and its own, into the one schema its store opens.

This page says where each piece lives. [processor-crates.md](processor-crates.md) says how to write the steps, and [ontology.md](ontology.md) how to design the tables.

## A processor crate

```
  processor-orders/
    src/lib.rs         the steps, each implementing the root trait
    src/queries.rs     every SQL statement the crate runs, by name
    migrations/        the crate's own tables, if it has any
```

### Its steps

A step is a type that implements rannoch-processor's root trait ([processor.md](processor.md)):

- `process(event, ctx)` reads the payload, reads the store when it acts, does its one thing, writes through `ctx.store()` and puts its next events on its outlets with `ctx.out` and `ctx.out_after`. It returns `Ok`, or `Err` with a message: a -1, which the dead letter queue retries by the system's settings.
- `outlets()` names the outlets it may put events on. The app's wiring maps each to an event type ([flow.md](flow.md)).

### Its queries

`queries.rs` holds every statement the crate's steps run, as named constants. Each is prepared once in the event's transaction and run with different values. At load, every query is prepared against the migrated schema, and a bad one fails the load, naming the crate, the query and SQLite's message.

### Its options and settings

Each step's options are a typed struct, parsed at load; a bad option fails the load, naming the step and the field. Where the options are written is not settled: round 6's wiring carries none. A crate that needs settings reads its own section of the app's settings file with `rannoch_settings::section::<T>("<name>")`: `T` is the crate's own type, and a missing section, or one that does not read as `T`, gives `T`'s defaults. Secrets belong in that section, never in an event.

### Its clock

A step reads the time with `Ctx::now` and nothing else, so it has one clock. The queue sets `Ctx::now` from `rannoch_core::clock`, on tokio's time, and a step makes an id with `rannoch_core::clock::new_id()`. A test that freezes tokio's clock, with `#[tokio::test(start_paused = true)]`, freezes the step's time and ids too.

### rannoch's stock steps

`rannoch-processor-retrieve` (an API call), `rannoch-processor-agent` (an agent) and `rannoch-processor-onnx` (a local model) are steps rannoch ships; an app wires the ones it uses. Graph reads are not a step: they live in the app's ontology crate. Where a stock step reaches something of the app's, such as retrieve's `Source`, the app supplies it. Each crate's docs give its example.

## An ontology crate

An app's ontology is what it knows. Its tables, what a row carries and how it is keyed are the app's choices; [ontology.md](ontology.md) shows Westwind's. The ontology crate keeps those tables in its own migratr migrations directory and says where it is, as rannoch-events does:

```rust
/// Where this crate's migratr migrations directory is, for the app's `build.rs`.
pub const MIGRATIONS_DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
```

One of Westwind's link tables:

```json
{"up": [{"op": "create_table", "table": "supplied_by", "columns": [
  {"name": "src", "type": "TEXT", "primary_key": 1},
  {"name": "dst", "type": "TEXT", "primary_key": 2},
  {"name": "at", "type": "INTEGER", "primary_key": 3},
  {"name": "weight", "type": "INTEGER", "primary_key": 4},
  {"name": "event", "type": "TEXT"}]}]}
```

### The app's build

The app's store holds one schema, rannoch's tables and the app's together, so the app's `build.rs` gathers every crate's migrations into the app's own `migrations/` directory, which the app commits as it commits `Cargo.lock`. It build-depends on each crate with tables: rannoch-events, its ontology crate, and any processor crate with tables of its own.

```rust
/// The migrations directory of every crate with tables.
const CRATES: &[&str] = &[rannoch_events::MIGRATIONS_DIR, onto_shop::MIGRATIONS_DIR];
```

For each directory it prints `cargo:rerun-if-changed`, and copies each migration into `migrations/`, writing a file only when its bytes differ and removing one that no crate has any more. It then applies them in memory with migratr's `load_dir` and `up`, and writes `schema.json` beside them with `write_schema`, again only when its bytes differ. rannoch-core's `build.rs` does the same for rannoch's own crates.

### The app's store

The app embeds the gathered directory, and uses that migrator for `Store::new` and every `rannoch_store::open`:

```rust
fn migrator() -> migratr::Migrator {
    migratr::embed!("migrations")
}
```

### Writing its rows

A step writes the ontology's rows in the event's own transaction: its rows, its next events and the event's 2 commit together, or none of them does. What a row carries and its key are the ontology crate's. A key that makes a repeat add nothing, such as an insert `ON CONFLICT DO NOTHING`, lets an event run again without changing what is stored.

### What the ontology crate owns

What its tables mean, and the reads its app needs over them. It builds those reads from rannoch-graph's building blocks, `as_of`, `why`, `walk`, `edges`, the scoring tools and the warm reads, naming for each the tables and columns it reads. rannoch-graph has no tables and runs no step; the app's own steps call the ontology crate ([reading.md](reading.md)).

Requirements: FR-RANNOCH-119, FR-RANNOCH-124. Design: RESEARCH 01a248a0-425c (the flow walk).
