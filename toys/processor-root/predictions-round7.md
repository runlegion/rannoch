# Processor-root toy, round 7: hoods under the root, the query path, a cascade. Predictions written before any code.

legion's review of docs/flow-walk ae4c8f0 (bullpen, 2026-12-08) found three claims no toy proves:

1. FR-RANNOCH-127 (accepted) folds every row an event's or a query's transaction commits into the warm hoods it touches. Today `Warm` wraps the action layer's append. Under the root a step writes raw SQL through `ctx.store()`, and no append sees the rows. Nothing says how a hood stays current once rannoch#263 lands.
2. reading.md's reads lane: round 5 called rannoch-graph's actions directly, with no query, root or wiring.
3. A cascade in one commit (rafters' ask): marked "none needed".

## The mechanism under test

The store's connection carries SQLite's pre-update hook. While an event's (or a query's) transaction runs, the hook copies each row written into a table the hoods want, as `{"store": {"table", "row"}}`. The hook asks first whether the table is wanted, so a row into any other table is not read. When the transaction commits, the queue hands the copied rows to whoever listens; when it rolls back, it drops them. The listener here is rannoch-graph's real `Warm` (rev f734d87) around an append that writes nothing, called through `Append::rows`, so the real fold (`look` and `cool`) runs. The root and the queue import nothing of rannoch-graph: the queue holds a `Box<dyn Fn(&[Value])>`.

In the toy, "a table the hoods want" is a set the app names (`links`), because rannoch-graph keeps its watched tables private. rannoch#263 would need rannoch-graph to answer it (a public `Hoods::watches(table)`); that is a finding, not something this round proves.

The query path: `Queue::query(ty, data)` runs the step wired to `ty` in a transaction of its own, writes no `_events` row, commits, folds, and returns the step's answer. The root has no way for a step to give an answer, so `Ctx` gains `answer(value)`. That too is a finding for the docs: processor.md's root lists no answer.

## Predictions

| # | Prediction | Confidence |
|---|---|---|
| H1 | One link table `links (src, dst, at, weight, event)`, 300 nodes, 900 starting links. A walk from node `n0`, 3 hops, is warm. Then 2,000 events, each a step that adds a link (+1) or ends one (-1) through `ctx.store()`, from random nodes. After every 100th event the warm walk of `n0` equals a walk of `n0` on a fresh `Hoods` (no hood warm). All 20 checkpoints equal, and at least 5 of them differ from the walk before the events, so the fold did work. | 0.8 |
| H2 | A link written straight to the file on another connection, from a node inside the hood, is not folded: the warm walk does not hold its far node, and a fresh walk does. Only rows committed through the queue fold. | 0.85 |
| H3 | A step that writes a link from inside the hood and then fails is retried 3 times and ends -1. Nothing folds: the warm walk equals a fresh walk, and neither holds the link's far node. | 0.85 |
| H4 | A query, `Queue::query`, runs a step that adds a link from inside the hood and answers `{"added": dst}`. The caller gets the answer; `_events` gains no row; the next warm walk holds `dst` and equals a fresh walk. | 0.8 |
| H5 | A step that adds a link and then walks through rannoch-graph's walk action, in the same event, does not see its own link: the action reads through `Store::connection`, another connection, which cannot see the event's uncommitted row. It answers without the far node, or fails busy. Either way, a step's graph read today cannot read its own event's transaction. | 0.7 |
| C1 | A cascade: 200 tokens in a dependency graph (40 base tokens, each other token computed from 1 to 4 earlier ones). One event changes a base token; its step walks every token that depends on it, in an order where each comes after all its inputs, and writes each new value once, in the event's transaction. Every dependent token is written exactly once, each after all its inputs; the values equal a full recompute from scratch; the event ends 2. | 0.9 |
| C2 | The same cascade with a failure forced at its 10th write: the event is retried 3 times and ends -1, and no token's value changed. | 0.9 |
| K1 | Cost at kessel's load: one event inserting 44,754 rows into a table the hoods do not want. With the hook on, the run takes no more than 1.15 times the run with no hook (median of 5). With the hook copying every row (the table wanted), no more than 1.5 times. | 0.6 |

Rounds 5 and 6, rerun on the changed root and queue, give the same results as before.

## Results (results-round7.txt)

Run on puck (macOS, release build). Cargo resolves path dependencies even when they are optional, and kessel's crates for F2 are on rzr only, so on puck the `kessel-proc` and `kessel-spice` lines were deleted from an uncommitted copy of Cargo.toml (and `default` emptied) before building; the committed Cargo.toml and Cargo.lock are unchanged from that. The default build on rzr, with F2's new `#[cfg(feature = "kessel")]` gating in main.rs and round2.rs, has not run since; the 5aaa98b commit message's claim that the toy now builds where kessel's crates are not on disk is wrong.

| # | Held? | What happened |
|---|---|---|
| H1 | yes | The warm walk of n0 started at 21 nodes and ended at 110. It equalled a fresh walk at all 20 checkpoints, and differed from the start at all 20. |
| H2 | yes | The link written on another connection is in the fresh walk and not in the warm one. Only rows committed through the queue fold. |
| H3 | yes | Status -1 after 3 attempts. The warm walk equals the fresh one, and neither holds `ghost`. |
| H4 | yes | The query answered `{"added": "queried"}`, `_events` stayed at 2,002 rows, and the warm walk holds `queried` and equals the fresh one. |
| H5 | yes | The step's walk did not see its own link (it read through `Store::connection`, outside the event's transaction). The event ended 2, and after the commit the warm walk holds the link and equals the fresh one. |
| C1 | yes | t3 has 78 dependents. There were 78 writes, each token once and each after its inputs. The values equal a full recompute, and the status is 2. |
| C2 | yes | Status -1 after 3 attempts, no writes kept, every token unchanged. |
| K1 | half | No hook: 13.4 ms. Hook with the table not wanted: 14.1 ms (1.06x), which held. Hook copying every row of all 44,754 as JSON: 42.2 ms (3.15x), which failed the 1.5x prediction. |

Rounds 5 and 6, rerun on the changed root and queue, give the same results (timings aside). root.rs is 106 lines, with no `use crate::` line.

## What round 7 settles, and what it leaves open

- **The fold under the root.** A pre-update hook on the store's connection, handing a transaction's rows to the hoods when it commits and dropping them when it rolls back, keeps every hood equal to a fresh read, for an event's step and for a query alike. The root and the queue import nothing of rannoch-graph; the queue holds a listener. For rannoch#263, rannoch-graph needs a public way in: say which tables a warm hood walks, and take committed rows. Today `Warm::rows` serves for the second, and `Hoods`' watched tables are private.
- **The copy's cost.** Copying whole rows as JSON tripled a 44,754-row write. The fold needs only each walked table's walk-from columns (what `Hoods::look` keeps), and nothing while no hood is warm. A hook that asks the hoods first, and copies only those columns, was not measured.
- **A step's graph read.** rannoch-graph's blocks read through `Store::connection`, so a step cannot read its own event's uncommitted rows through them. reading.md now says a block reads through the connection its caller hands it; under #263 the blocks take the step's transaction.
- **The query's answer.** The root had no way for a step to answer a query. `Ctx::answer` was added for this round. The root's `Event` also carries an id, which a query does not have; the toy runs a query as id 0.
- **A cascade in one commit** is a step like any other: a walk of what depends on the change, in dependency order, each written once, all in the event's transaction, and a failure rolls back all of it.
