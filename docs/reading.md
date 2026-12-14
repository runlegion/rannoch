# Reading your app's knowledge

An app writes its knowledge with events and reads it with queries. A query is not an event: it has no id and no status, and it is never a row in `_events`. Nothing is written to record that it happened.

## What an app sets up to read

1. **A query processor.** A processor says whether it is a query. Like any processor it has an input struct and an output struct, and the app registers it with the base under a name and a number. See [Your app's own crates](app-crates.md).
2. **A lane for queries,** marked `bypass = true`, that lists the query's `ty`:

   ```toml
   [lane.asks]
   tys = [70, 71]
   bypass = true
   ```

   A query lane takes only queries. A `ty` it lists whose processor is not a query is refused at load.
3. **A flow with no `next` and no `if`.**

## Asking

A query is answered at once: the app asks and waits for the answer. When the query fails, the error is the answer. Nothing touches the inbox, `_events` or the queue.

## What a query processor does

It reads the graph and formats the answer.

- **rannoch-graph gives the tools:** hoods, walks and the rest, as traits, impls and macros. It has no tables of its own.
- **The app applies them to its ontology,** in Rust.
- **The processor calls them,** adds its own SQL in its crate's `queries.rs`, and returns the answer as its output struct.

## Links that end

An app records that one thing links to another, and later that the link is no longer true. Nothing is erased: the app adds the weight that cancels the link, so that its weights sum to zero. A walk stops following the link from then on, and a walk as of an earlier time still follows it. Weights cancel exactly only when they are whole numbers. A processor's down that takes a link back must cancel only what its own step wrote: see [What the ontology crate owns](app-crates.md#what-the-ontology-crate-owns).

## Hoods

A hood is what a walk reached, kept in memory so the next read does not touch the store. A hood is kept current: when a processor's up or down returns, each hood that holds a node it wrote to reads that node's edges again from the store, before the step's 2 or -1 is sent. So a reader who sees a step's result never sees a hood from before it. The ontology says which nodes it wrote to; a write it does not report is not folded in. A hood nobody reads for `hood_decay_ms` (in `[graph]`, 30,000 by default) is released.
