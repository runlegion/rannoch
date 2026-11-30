# Witness brief

Sixteen predictions were emitted to legion's uncertainty engine before their runs. Judge each
against the raw run output named beside it, and nothing else. Paths are relative to this
folder (`toys/`).

| Prediction id | Emitted text is in | Raw evidence |
|---|---|---|
| 01a22d86-86cb-71e0-9ec4-f88db9ea5a65 | the engine (`legion uncertainty predictions`), key burst-small-limit-1 | hood/results-burst-limit.txt |
| 01a22d87-1c93-7a31-b7d4-94a9f25ed6a8 | the engine, key burst-vecdeque-1 | burst/results-rate.txt |
| 01a22d88-ec2d-7f51-a42a-03fd75270040 | the engine, key inplace-tests-1 | typed/results-inplace-workspace.txt, typed/typed-inplace.patch |
| 01a22d88-ec56-7722-a5ff-0790b8e80f8d | the engine, key inplace-scenarios-1 | typed/results-inplace.txt |
| the twelve ids in rest/prediction-ids.tsv | rest/predictions.tsv (key, confidence, feature, text) | rest/results-run.txt; for S10-like: hood/results-flowcost.txt and typed/results-run.txt, typed/results-round2.txt |

Facts about method that the output files do not show:

- inplace-tests-1: the first full run failed one test, rannoch-core's
  `no_real_time_call_outside_the_clock`, which runs clippy; clippy refused the new `Fold` type
  as too complex. A type alias was added to the patch, and the run in
  typed/results-inplace-workspace.txt is after that. The patch file is the final change.
- S10-like: the typed path was measured twice. typed/results-run.txt used a fold that looks up
  every column of a row in the node index (three for a triggers row). typed/results-round2.txt
  used a fold that looks up only the column a hood walks from (one). The JSON path in
  hood/results-flowcost.txt looks up every column. Lines T1a and T1b are the two cases.
- S4-cap: the 200 events were rows into in_area from the hood's root, not triggers rows.
- S3: the lookup is two calls on the hood (placement to entity, entity back to placements).
