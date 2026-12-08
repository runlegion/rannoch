# Reading your app's knowledge

An app writes its knowledge with events and reads it with queries. A query runs the step wired to its type with no event behind it, and the caller gets that step's result ([query.md](query.md)). A query has no id and no status, and it is never a row in `_events`. Nothing is written to record that it happened.

## What an app sets up to read

**1. A lane for reads, in the settings file.** A lane with `events = false` carries queries. List in its `tys` the type of every read:

```toml
[lane.reads]
tys = [81, 82, 83]
events = false
```

Each query has its own run, so a slow one holds up no other (but see "Why the second read is fast" for walks that read the store). The default lane and the scheduled lane always carry events; giving either `events = false` fails the load.

**2. A step for each read, in the wiring.** A read's type is wired to one of the app's own steps like any other ([flow.md](flow.md)). The step reads through its crate's `queries.rs` or calls the app's ontology crate, which builds graph reads from rannoch-graph's building blocks ([ontology.md](ontology.md)). Its result goes back to the caller. A read's step rarely puts anything on an outlet; an event it does put on one is an ordinary event, kept and processed like any other ([query.md](query.md)).

**3. One set of hoods, shared by the reads and the writes.** rannoch-graph keeps warm reads in its `Hoods`. FR-RANNOCH-127 folds into them every row that an event's transaction or a query's commits. Under the root no append wraps those writes: a step writes through `ctx.store()`. Round 7 on rannoch branch `toys/processor-root` proves one way: a pre-update hook on the store's connection copies each row written into a table a hood walks, and when the transaction commits the queue hands the rows to rannoch-graph's fold; a rollback drops them. Over 2,000 events and a query, the warm walk equalled a fresh one at every check, and the root and the queue imported nothing of rannoch-graph. For rannoch#263, rannoch-graph needs a public way to say which tables a warm hood walks and to take committed rows. Round 7 also measured the copy: whole rows as JSON tripled a 44,754-row write, so the hook should copy only the columns a hood walks from, which is not yet measured. Proposed for rannoch#263, with FR-RANNOCH-125's criterion revised to match: a block reads only the tables its caller names, when it is called, through the connection its caller hands it, so a step's read sees the event's own transaction. No toy has run that yet. Today the blocks read through `Store::connection`, and round 7 (H5) showed that a step's walk then misses the step's own rows.

**4. The queries' runner.** rannoch runs queries through the same steps as events. An app that sends queries gives rannoch that runner when it opens it; without it, every query fails with `Error::Config`.

How these are written in Rust follows rannoch#263, which replaces the action layer with the root trait.

## Asking

`Sender::query(ty, data)` returns at once with a receiver; the answer arrives on it when the step returns.

```rust
let answer = rannoch.sender().query(82, json!({ "node": customer, "at": at }))?;
match answer.await {
    Ok(Ok(values)) => { /* the step's result */ }
    Ok(Err(reason)) => { /* the query failed, and says why */ }
    Err(_) => { /* the step panicked: no answer will come */ }
}
```

| When | What | Why |
|---|---|---|
| `query` returns | `Err(Error::Config)` | the type is not listed in a lane with `events = false`, or rannoch has no runner for queries |
| `query` returns | `Err(Error::Closed)` | rannoch is shutting down |
| the receiver resolves | `Ok(Err(reason))` | the query failed; "How a read fails" lists each reason |
| the receiver resolves | `Err(RecvError)` | the step panicked and dropped its answer |

Outside async code, `answer.blocking_recv()` waits for the same result.

## A worked example: Westwind

Westwind, the team's sample database, as a graph ([ontology.md](ontology.md)): things, a `price` fact table, and link tables of `src`, `dst`, `at`, `weight` and `event`. Three reads, each one of Westwind's steps wired on the reads lane, calling its ontology crate. The results are from rannoch branch `toys/processor-root`, round 5, which called rannoch-graph's own code directly over the toy's file. No reads lane, wiring or root ran in round 5. Round 7 ran a query through the root (a step in a transaction of its own, no `_events` row, its answer returned, its writes folded), but not these three reads, and not through `Sender::query`, lanes or threads.

| ty | Block | What the ontology crate names |
|---|---|---|
| 81 | `as_of` | `{"table": "price", "key": "product", "time": "at"}` |
| 82 | `walk` | `{"via": {"placed": L, "contains": L, "supplied_by": L}, "hops": 3, "cap": 10000}`, where L is `{"from": "src", "to": "dst", "time": "at", "weight": "weight"}` |
| 83 | `why` | `{"table": "price", "key": "product", "event": "event", "source": "source"}` (proposed) |

- **81, a price as of a date:** for the product raised from 6 to 12 on 2025-09-01, `{"node": product, "at": 2025-08-15}` gives the `price` row holding 6, and `{"at": 2025-09-15}` the row holding 12.
- **82, who supplied what a customer bought:** a product moved to a new supplier on 2025-09-01, by a -1 row on the old `supplied_by` link and a +1 on the new. As of 2025-08-31 the walk reaches the old supplier and not the new; as of 2025-09-02 the new and not the old.
- **83, why a price is what it is:** the `price.set` event that wrote the row, then its source, the `price.raised` event. The chain ends there: `price.raised` writes no row, so nothing in the app's tables says where it came from.

The rules that example follows:

- **A link** is the rows of one link table with one `src` and one `dst`. A walk whose table names a `weight` follows a link only while its rows' weights do not sum to zero; a table that names no `weight` follows every row.
- **Use whole-number weights for any link you may end.** 1 and then -1 cancel exactly. 0.1 and 0.2 and then -0.3 sum to 2.8e-17, which is not zero, and the link stays.
- **A NULL weight counts as 0,** in walks and in the scoring tools, so a link whose rows are all NULL is not followed.
- **The scoring tools do not end links.** They read every row and count each by its own weight.
- **`at` reads as of a time,** a number. A walk with `at` reads a table that names a `time` only up to rows whose time is at or before `at`, and a table with no `time` whole. For `walk` and `edges`, keep the time column numeric, such as a valid time in milliseconds; only `as_of` reads a text time column as recorded time, the writing event's v7 id.
- **`edges` gives rows, not links,** and is not affected by weights.

## The building blocks

Every block takes `node`, a string: the key of the row it starts from. Each table and column it reads is one the ontology crate names; rannoch-graph has no tables of its own. The notation below is the one rannoch-graph takes today; its Rust form follows rannoch#263.

| Block | Given | Gives |
|---|---|---|
| `walk` | `{"via": {T: {"from": F, "to": D, "time": W, "weight": X}, ..}, "hops": n, "cap": m}`; `time` and `weight` optional; reads `at` when the data holds one | `walk`: `{"nodes": [{"id", "hops"}, ..], "cut": bool}`, the nodes reached from `node` over each T's rows from F to D within n hops, each once at its fewest hops, nearest first and then by id, `node` left out, at most m, and whether the cap cut the walk |
| `as_of` | `{"table": T, "key": K, "time": W}`; takes `at` | `row`: the row of T whose K is `node` with the greatest W at or before `at`, as an object of its columns, or null. A W of numbers is valid time; a W of text is recorded time, the writing event's v7 id |
| `edges` | `{"table": T, "from": F, "time": W}`; takes `at` | `edges`: `{"rows": [..]}`, the rows of T whose F is `node` and whose W is at or before `at`, oldest first |
| `why` (proposed) | `{"table": T, "key": K, "event": E, "source": S}` | `why`: from T's row whose K is `node` with the greatest E, that row's E and then its S. It reads only T. See "`why` reads the app's rows" below |
| `katz` | `{"via": .., "hops": n, "beta": b, "cap": m}` | `scores`: each node's Katz score from `node`, the sum over walks of 1 to n rows of b to the walk's length |
| `pagerank` | `{"via": .., "hops": n, "restart": a, "cap": m}` | `scores`: personalized page rank from `node`, restarting at `node` with chance a, run n hops |
| `shared` | `{"via": .., "rare": r, "cap": m}` | `scores`: shared neighbours with `node`; with r true each counts 1 over the log of its degree (Adamic-Adar) |
| `learned` | `{"via": .., "cap": m}` | `scores`: the sum of X over the rows between `node` and each node |

To walk a table the other way, swap its `from` and `to`. The scoring tools read each table both ways, count a row by its X (1 when the table names no `weight`, 0 when X is NULL), and give `{"nodes": [{"id", "score"}, ..], "cut": bool}`, highest first, then by id. They read graph structure alone: no vectors.

rannoch-graph's crate documentation (`cargo doc -p rannoch-graph --open`) is the full reference for each block.

## `why` reads the app's rows

`why` as built (rannoch-graph today) walks an event's chain of sources through `_events`. No app's step may read `_events` ([queue.md](queue.md)), and a lane with trim on deletes the events the chain runs through. So `why` reads only the app's own tables, as every block does: a row that should answer `why` records the event that wrote it and that event's source, in columns the ontology crate names. Which rows carry them is the app's choice ([ontology.md](ontology.md)).

A step has both values from its own event: `Event` carries `source`, the id of the event whose step put it out, or none for an event from outside ([processor.md](processor.md)).

A chain links only through events whose step wrote a row. Past an event that wrote none, `why` has that event's id and nothing more: example 83 ends at `price.raised` for this reason. A longer chain is the ontology crate's to read, from the rows the source's step wrote.

This form is unbuilt and no toy has run it. The rannoch-graph change goes into rannoch#263's plan; toy round 8 tests it, predictions first.

## Why the second read is fast

Every walk is warm. The first walk of a node reads the store and is kept in memory as a hood: each node it reached, with its hop count, and the edges out of every node inside its last hop. A later walk of the same node, with the same options and `at`, reads the hood and not the store. So does a walk of any node the hood holds, over the same tables, as long as its `hops` fits inside what the hood has left from that node, neither has an `at`, and the hood's cap did not cut it. What a walk gives is the same either way.

Warm walks do not wait on each other. A walk that no hood answers does: it reads the store while it holds every hood, so other walks wait until it has its hood. A query whose walk is cold therefore holds up other queries' walks for as long as its store read takes.

A hood stays current from the rows each transaction commits (point 3 above). After an event's rows commit, each row into a table a hood walks, from a node inside the hood's last hop, has that node's edges read again and folded in. A row that ends a link the hood holds has the hood read again whole. Rows that reach the store any other way, such as another process, reach no hood: a hood that holds them is stale until it is released.

An event's rows are readable once they commit with its 2. To learn what an event wrote, ask the app with a query, or have the flow's last step record its outcome in the app's own tables. Nobody polls the queue ([queue.md](queue.md)).

A hood nobody reads for `hood_decay_ms` (in `[graph]`, 30,000 by default) is released, at the next walk or append.

## How a read fails

At `query`, at once:

- **`Err(Error::Config)`:** the type is not listed in a lane with `events = false`, which includes every event's type, or rannoch has no runner for queries.
- **`Err(Error::Closed)`:** rannoch is shutting down. A query already running finishes, its rows written and its events accepted, before shutdown returns.

On the receiver, as `Ok(Err(reason))`:

- **A step that fails** gives its reason. rannoch-graph's blocks start it with their name: `walk: node is not a string`, or `walk: no such table: nope`.
- **A column the table lacks:** `walk` fails naming it, as `walk: no such column: s.wieght`. Today `as_of`, `edges`, `why` and the scoring tools answer nothing instead; rannoch#264 makes them fail the same way.
- **Data that is not a JSON object:** `a query's data is not an object`.
- **A write the table refuses:** a query's writes commit in its own transaction, before it returns ([query.md](query.md)), so a refused write fails the query and writes nothing.

On the receiver, as `Err(RecvError)`:

- **A step that panics** drops its answer.

## An event's step can read too

A step handling an event reads the store through its own `queries.rs` or its ontology crate, in the event's transaction, to decide what to write or which outlet to use. A graph read inside a flow is the step calling its ontology crate and using the answer itself; there is no graph step to wire. When the app itself wants to know something, it asks a query.

Requirements: FR-RANNOCH-134, FR-RANNOCH-125. Design: RESEARCH 01a248a0-425c (the flow walk).
