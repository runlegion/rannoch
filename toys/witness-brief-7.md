# Witness brief, seventh set

Five predictions were emitted to legion's uncertainty engine before their run. Judge each
against the evidence named. Paths are relative to this folder (`toys/`).

| Predictions | Text and ids | Evidence |
|---|---|---|
| Z1 to Z5 | zero/predictions.tsv (key, confidence, feature, text), zero/prediction-ids.tsv (key, confidence, id) | zero/results-run1.txt (two runs) and the source zero/src/main.rs |

Facts about method that the output does not show:

- The toy uses no rannoch crate. `walk_today` is a copy of rannoch's walk SQL (`walk` and
  `walk_step` in `crates/rannoch-graph/src/queries.rs`) and Z5's row read is a copy of `rows`
  in the same file, both on `origin/main` of the repository this worktree belongs to
  (`git show origin/main:crates/rannoch-graph/src/queries.rs`). Check the copies.
- Z5 sums the scorers' rows in the toy's own Rust, as the `learned` scorer is described to; it
  does not run rannoch's scorer.
- Z2's tree has one row a link and an index on (src, dst), which the toy creates itself.
- Nothing was added or changed after the first run.
