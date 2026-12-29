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

- **`act`** says which of the things that could be done this is: `layer 2`.
- **`alike`** names each way another case can be like this one, and what must then be the same: the same place, or the same way of coming to think so. The ways are answered apart and never added together. Leave out what changes by itself, such as a time or a process number, or nothing will ever be alike.
- **`worked`** says whether what happened means that the act worked, and **`right`** whether it means that the prediction came true. They are two questions: when a failure was predicted and came, the prediction was right and the act did not work.
- **`known_bad`** gives a case that went badly, with a prediction it proves wrong. Before the kind is registered, `worked` and `right` are both shown it, and must say no. Choose one that a careless judge would let through: an easy one lets a poor witness in.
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

## Asking

`<kind>.guess` is a step in a flow, and `<kind>.ask` a query. Both take `case`, and give `case` and `ways`. For each way of being alike, a way has every act that was done there: how many times it `worked`; each time it `failed`, with who saw it and when; what is `disputed` between two who saw it; how many `could_not_tell`; the predictor's `own_word`; and how many predictions are `not_seen` yet. When nobody has been here, a way has no acts.

`rannoch_uncertainty::claims::<K>` gives each prediction that said how sure it was, and whether it came true. Predictions of an amount, which `right` says were missed by so much, are not in it.

## What changed

The crate keeps a changelog: [`crates/rannoch-uncertainty/CHANGELOG.md`](../crates/rannoch-uncertainty/CHANGELOG.md).
