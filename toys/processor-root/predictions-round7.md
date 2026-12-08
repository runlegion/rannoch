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
