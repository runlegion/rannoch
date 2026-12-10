# Your app's own crates

An app on rannoch brings two kinds of crate: `processor-*` crates, which hold its steps, and one ontology crate, which holds every table in its store. At load, rannoch checks the wiring against the steps' outlets, each step's options, and every query against the store's schema, and fails listing every error.

## A processor crate

```
  processor-orders/
    src/lib.rs         the steps
    src/queries.rs     every SQL statement the crate runs, by name
```

- Steps implement the root trait ([flow.md](flow.md)).
- Queries are named constants in `queries.rs`, prepared once and checked against the store's schema at load.
- Options are a typed struct per step, parsed at load.
- Settings, when the crate needs any, are its own section of the app's settings file. Secrets live there, never in an event.
- Time comes from `Ctx::now`.
- A processor crate has no tables.

## The ontology crate

An app's ontology is what it knows: the things it knows about, the links between them, and when each was true. Every app designs and supplies its own ontology crate. The crate designs every table in the store, keeps them in its migratr migrations, and owns what they mean; the app opens its store with those migrations.

The crate builds its reads from rannoch-graph's building blocks: `as_of`, `why`, `walk`, `edges`, the scoring tools and warm reads. Each is a function over the tables and columns the crate names. rannoch-graph has no tables and runs no step.

Westwind, the team's sample database, as one app's ontology:

```
  thing tables    customer, product, ord, ...       id, at, <facts>
  fact tables     price                             product, at, value
  link tables     placed, contains, supplied_by     src, dst, at, weight
```

A changed fact is a new row at its time, and a link ends with a -1 row against its +1. Three reads, each built from a block:

- A price as of a date: `as_of` over `price`, keyed by `product`, timed by `at`.
- Who supplied what a customer bought, as of a date: `walk` over `placed`, `contains` and `supplied_by`.
- Who is above an employee: `walk` over `reports_to`.

Those are Westwind's choices. What an app's tables are and what its rows carry are its own.

## Stock steps

rannoch ships `rannoch-processor-retrieve` (an API call), `rannoch-processor-agent` (an agent) and `rannoch-processor-onnx` (a local model). An app wires the ones it uses, and supplies what they reach of its own, such as retrieve's `Source`.

Proof: rannoch branch `toys/processor-root`, round 5. Requirements: FR-RANNOCH-119, FR-RANNOCH-124, FR-RANNOCH-125.
