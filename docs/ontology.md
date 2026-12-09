# The ontology crate

An app's ontology is what it knows: the things it knows about, the links between them, and when each was true. Every app designs and supplies its own, in its ontology crate. Every table in the app's store is the ontology crate's; rannoch supplies none ([queue.md](queue.md)).

rannoch-graph gives the crate its building blocks: `as_of`, `why`, `walk`, `edges`, the scoring tools and warm reads. Each is a function over the tables and columns the crate names, called by the crate when the app's step calls it. rannoch-graph has no tables and runs no step.

## An example: Westwind

Westwind, the team's sample database, as one app's ontology:

```
  thing tables    customer, product, ord, ...       id, at, <facts>
  fact tables     price                             product, at, value
  link tables     placed, contains, supplied_by     src, dst, at, weight
```

A changed fact is a new row at its time; a link ends with a -1 row against its +1. Three reads, each built from a block:

- **A price as of a date:** `as_of` over `price`, keyed by `product`, timed by `at`.
- **Who supplied what a customer bought, as of a date:** `walk` over `placed`, `contains` and `supplied_by`. A supplier changed on 2025-09-01: as of 08-31 the walk reaches the old one, as of 09-02 the new one.
- **Who is above an employee:** `walk` over `reports_to`.

Those are Westwind's choices. What an app's tables are and what its rows carry are its own.

Proof: rannoch branch `toys/processor-root`, round 5. Requirements: FR-RANNOCH-125.
