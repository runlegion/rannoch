# Your app's own crates

An app on rannoch brings two kinds of crate: `processor-*` crates, which hold its steps, and one ontology crate, which holds every table in its store and its reads over them. At load, rannoch checks the wiring against the steps' outlets, each step's options, and every query against the store's schema, and fails listing every error.

## A processor crate

```
  processor-orders/
    src/lib.rs         the steps, each implementing the root trait
    src/queries.rs     every SQL statement the crate runs, by name
```

- **Steps** implement the root trait ([processor.md](processor.md)).
- **Queries** are named constants in `queries.rs`, prepared once and checked against the store's schema at load.
- **Options** are a typed struct per step, parsed at load.
- **Settings**, when the crate needs any, are its own section of the app's settings file. Secrets live there, never in an event.
- **Time** comes from `Ctx::now`.

A processor crate has no tables of its own.

## The ontology crate

Every app supplies one. It designs every table in the app's store, keeps them in its migratr migrations, and owns what they mean. It builds the reads its app needs from rannoch-graph's building blocks, naming the tables and columns each one reads ([ontology.md](ontology.md)). The app opens its store with the ontology crate's migrations.

## Stock steps

rannoch ships `rannoch-processor-retrieve` (an API call), `rannoch-processor-agent` (an agent) and `rannoch-processor-onnx` (a local model). An app wires the ones it uses, and supplies what they reach of its own, such as retrieve's `Source`.

Requirements: FR-RANNOCH-119, FR-RANNOCH-124.
