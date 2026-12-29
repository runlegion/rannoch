# What we expected, and what came of it

rannoch-uncertainty is an optional crate. An app's agents do things, and what came of them is usually lost: the next agent about to do the same starts from nothing. With this crate the app keeps what was expected and what somebody else saw, and tells the next one.

It goes round, and each round tells the next one more:

1. **Guess:** have we been here before, and how did it go?
2. **Predict:** this is what will happen.
3. The thing is done.
4. **Witness:** this is what happened.

Guess predicts nothing and chooses nothing. It says what happened before, and whoever asked decides.

## Adding it to an app

The crate's tables are in the app's one store, beside `_events` and the tables of the app's ontology. An app that does not add the crate has none of them.

- **Its migrations.** Name `rannoch_uncertainty::MIGRATIONS_DIR` in the app's `build.rs`, beside `rannoch_events::MIGRATIONS_DIR`, and use the app's own migrator: see [The app's build](app-crates.md#the-apps-build). `rannoch_core::migrator()` does not hold this crate's tables.
- **Its kinds.** Once the store is open and its migrations are applied, register each kind, before `Wired::read`:

  ```rust
  rannoch_uncertainty::register::<Opening, _>(&mut registry, [1, 2, 3, 4])?;
  ```

- **Its queries.** The fourth number is the kind's query, so it goes in a lane with `bypass = true`: see [Reading your app's knowledge](reading.md).

The tables are `_uncertainty_predicted`, `_uncertainty_seen`, `_uncertainty_alike` and `_uncertainty_watching`. An app reads them by asking, and does not follow into them from its own tables.

## Writing a kind

A `Kind` is one kind of thing the app does, and all the crate is told about it. The crate's own documentation has a whole one.

- **`act`** says which of the things that could be done this is: `layer 2`. An act is one of a few to choose between, and `could` names them all, so that guess can say what is untried. What varies freely, such as a date or a message, goes in `around`, which is shown beside each failure, or in a way of being alike: an answer lists every act, so an act that is never twice the same makes it long and says little.
- **`alike`** names each way another case can be like this one, and what must then be the same: the same place, or the same way of coming to think so. The ways are answered apart and never added together. Leave out what changes by itself, such as a time or a process number, or nothing will ever be alike.
- **`worked`** says whether what happened means that the act worked, and **`right`** whether it means that the prediction came true. They are two questions: when a failure was predicted and came, the prediction was right and the act did not work.
- **`known_bad`** gives a case that went badly, with a prediction it proves wrong. Before the kind is registered, `worked` and `right` are both shown it, and must say no. Choose one that a careless judge would let through: an easy one lets a poor witness in.
- **`voice`** says what a case speaks with one voice with: twelve failures on one bad night are one voice. How often an act works is counted by voices.
- **`as_it_was`** says what the thing was, such as its version. When it differs, the thing has changed since, and what was seen before is kept apart.
- **`rule`** names a rule that stands here. Guess points to it, whole, and never counts it.
- **`NAME`** is in the names of the steps and in every row kept, so it never changes. **`DUE`**, **`SETTLES`** and **`LOOKS`** are kept with each prediction, for whoever must look.

A kind is about an act and what it is done to, and never about a person: not whether somebody is usually right, nor when is a good time to ask them. The crate cannot tell what a case is, so this is for the app to keep.

## Predicting

`<kind>.predict` takes `case`, `says`, `sure` (from 0 to 1, or null) and `by`, who expects it. It gives `case` and `open`, the open prediction. Carry `open` in the payload to whoever will see what happens.

When `can_be_seen` says that nothing could ever show whether a prediction was right, nothing is kept, `open` is null and the flow goes on, since the app may still have to act.

**Give an act a flow of its own when its failure should be learned from.** A flow that fails for good is taken back whole, and its predictions with it: see [Flows](flow.md). An act that does not work is best a result, such as `{ "opened": false }`, and not a failed step. When it can fail for good, the prediction stands only if the act is in another flow.

## Witnessing

`<kind>.witness` takes `case`, `open`, `happened`, `source`, who saw it, and `at`, when they saw it, in milliseconds. `at` comes from who saw it, and is not when the app was told.

- **It is told what happened, and never whether that was right.** That is worked out, from what the kind says.
- **The witness is not the predictor.** What `by` says of its own prediction is shown as its own word and counts for nothing.
- **A witness may stand alone,** with `open` null: something went badly, though nobody predicted anything. Give it a name in `sighting`, and it counts once however often it is told.
- **Send it as an event of its own, with no source.** rannoch takes a failed flow back by following sources, so a witness whose source is the act can undo the act when it fails for good. The open prediction in the payload is what joins the two.

## Asking

`<kind>.guess` is a step in a flow, and `<kind>.ask` a query. Both take `case`, and give `case` and:

- **`here_<way>`**, one for each way of being alike: whether anybody has seen how it went. They are at the top of the answer, where a flow's `if` can test one: `{ "if": { "here_place": true }, "next": "known" }`. There is none for all the ways together, since a new place is not known because its act was done elsewhere.
- **`ways`**, each answered apart: its `state`, its `acts`, which acts are `untried`, and how many old cases are `unreadable`.
- **`rule`**, the rule that stands here, if any.
- **`watching_since`**, when this machine first registered the kind. Before that it was not watching, so "never here" is only as old as this.

A way's `state` is the first of these that fits:

| `state` | Meaning |
|---|---|
| `witnessed` | Somebody has seen how it went, now or before the thing changed. |
| `can_never_be_seen` | Nothing could ever show how it goes. |
| `could_not_tell` | Somebody looked, and could not tell. |
| `never_here` | Nobody has been here. It is a whole answer, and often the most useful one. |
| `unreadable` | Something is kept, but none of it, or none of what somebody saw, reads as the kind's types any more. |
| `not_seen_yet` | It was predicted, and nobody has seen how it went. |

Each act says how many times it `worked`; each time it `failed`, with what happened, what was so at the time, who saw it and when; how many `could_not_tell`; what is `disputed`, where those who saw one thing differ; the predictor's `own_word`; how many predictions are `not_seen`, and how many of those `overdue`; when it was `last` seen; and, in `before`, how it went before the thing changed.

**How often it works** is in `often`, counted by `voices`: the `mean`, the range from `low` to `high` that holds it nineteen times in twenty, and where the share that worked would be `if_unseen_failed` and `if_unseen_worked`. It is null when nothing has been seen since the thing changed.

**A step's lists are short.** A step's answer is the next event's payload, so each list keeps the newest 3 of each different thing that happened, and 10 different ones, and `left_out` says how many it leaves out. The query's lists are whole.

**An app that changes its types keeps what it learned.** A case, or something that happened, that no longer reads is counted as `unreadable` and in nothing else, and the rest still answer.

## What predictions are worth

Two readings give what a kind's predictions can be judged by, each over a connection from `rannoch_store::Store::connection`, oldest first:

- **`claims::<K>`**: each prediction that said how sure it was, and whether it came true.
- **`misses::<K>`**: by how much each prediction of an amount was missed, with its `voice`. When several timed or counted one thing, it has one miss, the middle of theirs.

A prediction is judged only by what somebody else saw once it had been made. Left out are those nobody has seen the end of, those with only the predictor's own word, what was seen before it was predicted, and claims whose witnesses differ. `unreadable` says how many were left out because they no longer read as the kind's types.

Six methods say what those are worth, each for its own question. Guess does not choose among them, and none changes what is kept. Keep to one kind at a time: kinds put together, or compared, show skill that is not there.

| Question | Ask | When it does not answer |
|---|---|---|
| How often is it right, even after one answer? | `Beta::new(FLAT, right, answers)`, for its `mean` and its `range(0.95)` | It always answers, and after few answers the range is wide. |
| What has a claim of 0.9 meant? | `Meaning::learn(&claims)`, then `of(0.9)` | With no claims, none. |
| How much of the score is being too sure, how much is telling right from wrong, and how much could nobody have known? | `brier(&claims)`: `off`, `sorts` and `unavoidable` | With no claims, none. |
| Do its claims mean what they say? | `Drift::default()`, `answer` for each claim, and `moved` as often as you like | It is quiet until it is sure. It speaks of a claim that was never true as well as of one that stopped being. |
| Would this number hold up, had the cases been a little different? | `steady(&cases, stat, 0.95, 4000)`, each case with the name of its subject | None when all cases are alike. It is not for a few yes or no answers: `Beta` is. |
| What is the usual range of an amount? | `quantile_line(&rows, &amounts, 0.05)`, and again for 0.95 | With no amounts, none. |
| What range can I count on, nine times in ten? | `promise(&misses, 0.9)`: how far either side to go | With too few answers it says how many it needs: 9, for nine in ten. |
| Two disagree. Which has been right more often? | `tie(&first, &second, 0.95)` | It says that it cannot tell. |

**A promise fails without warning when what comes is unlike what came before.** It counts on the next answers being like the earlier ones. When times came in a pattern, a promise of nine in ten held for 168 of 200, and nothing said so.

## What nobody has looked at

A witness that has died cannot say so. `rannoch_uncertainty::waiting(&mut registry, 5)?` registers one more query for the app, `uncertainty.overdue`, which needs nothing of any witness. It gives, for each kind with any, `waiting`, the predictions that nobody but the predictor has seen the end of in time, the longest overdue first, and `left_out`, how many more there are. Each has all that whoever looks needs: its `id`, which is the `open` to give the witness, `about`, `says`, `sure`, `by`, what `settles` it, who `looks`, and when it was `due`. It gives 3 of each kind; asked for one, `{ "kind": "opening" }`, it gives all of it.

Looking for the overdue at set times, and telling somebody, is the app's.

## When something is taken back

What is kept is only added to. A step's down takes back what that step told, and nothing any other step did, and what was taken back says nothing more: every answer is as if only what still stands had ever been told. When a prediction is taken back, what others saw of it still counts, since it happened; only the claim, the predictor's own word, and the waiting go.

Silence is never kept. Whether a prediction is overdue is worked out when somebody asks, so a late witness always counts.

## An app on several machines

The crate moves nothing between machines. An app that joins them brings to each machine the rows of `_uncertainty_predicted`, `_uncertainty_seen` and `_uncertainty_alike` that it lacks, by their `row`, in any order: both then give the same answers, and one machine's silence never hides what another saw. It leaves `_uncertainty_watching` out, for that says since when one machine has been watching.

## What changed

The crate keeps a changelog: [`crates/rannoch-uncertainty/CHANGELOG.md`](../crates/rannoch-uncertainty/CHANGELOG.md).
