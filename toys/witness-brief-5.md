# Witness brief, fifth set

Four predictions were emitted to legion's uncertainty engine before their runs. Judge each
against the evidence named beside it. Paths are relative to this folder (`toys/`).

| Predictions | Text and ids | Evidence |
|---|---|---|
| W1 to W4 | lane/predictions-rows.tsv (key, confidence, feature, text), lane/prediction-ids-rows.tsv (key, confidence, id) | lane/results-rows.txt (three runs), and the source lane/src/bin/rows.rs |

Facts about method that the output does not show:

- The toy runs on branch toys/query-lane of rannoch, in the sibling worktree
  `../../query-lane` (from this folder: `/home/sean/projects/runlegion/rannoch/.claude/worktrees/query-lane`).
  The change under test is in commit 0226094 there: `Append::rows` in
  crates/rannoch-core/src/broker.rs, its implementation for `Events` in
  crates/rannoch-events/src/lib.rs, `Warm`'s in crates/rannoch-graph/src/hoods.rs, and
  `run_asked` in crates/rannoch-processor/src/lib.rs. You may read those.
- There was an earlier attempt, kept as lane/results-rows-hung.txt: the same four lines
  passed in two runs, but the program never shut down, because the broker kept the append
  alive. The fix is in the same commit. The three runs in lane/results-rows.txt are after it
  and each ends `stopped: clean`.
- Each `--- run` line is printed by the runner, not by the binary.
- An earlier prediction in this line of work (R6, already witnessed) said a store row from a
  run with no event fails the run by name. That behaviour was removed on purpose; these
  predictions replace it. Do not judge R6 again.
