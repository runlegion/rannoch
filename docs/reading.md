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

A hood is what a walk reached, kept in memory so that later walks do not read the store. Hoods are part of every walk: an app does not ask for one.

**How a hood is made and read**

- **The first walk of a node reads the store and is kept,** as a hood rooted at that node. A later walk of the same node over the same relations reads the hood and no store.
- **A walk from inside a hood reads the hood too:** a walk of any node the hood holds, over the same relations and within the depth the hood has left from that node.
- **Any number of callers walk a warm hood at once.** Readers do not wait on each other.
- **A walk reads the hood; `learned` reads the store.** Only walks are answered from memory.

**How a hood stays current**

- **When a processor's up or down returns,** each hood that holds a node it wrote to reads that node's edges again from the store. This happens whether the up or down worked, failed or panicked, since what it wrote is in the store either way.
- **It happens before the step's 2 or -1 is sent.** A reader who sees a step's result never reads a hood from before that step's writes.
- **The ontology says which nodes it wrote to.** A write it does not report is not folded in: the hood stays as it was until it is released.
- **A write that touches no warm hood changes none,** and costs no read of the store.
- **While a hood is brought up to date, every walk waits,** of that hood and of any other. A large hood takes as long to bring up to date as to read fresh. No walk ever sees a hood half done.

**How a hood is released**

- **A hood not walked for `hood_decay_ms` is released** (in `[graph]`, 30,000 by default), at the next walk or the next write that is folded. Its next walk reads the store again.
- **Each walk of a hood resets its decay.** Bringing it up to date does not.
