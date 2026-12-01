# Witness brief, second set

Fifteen predictions were emitted to legion's uncertainty engine before their runs. Judge each
against the raw run output named beside it, and nothing else. Paths are relative to this
folder (`toys/`).

| Predictions | Text and ids | Raw evidence |
|---|---|---|
| D1 to D3, C1 to C3 (six) | views/predictions.tsv (key, confidence, feature, text), views/prediction-ids.tsv (key, confidence, id) | views/results-run1.txt (first run), views/results-run.txt (second run) |
| A1 to A6, B1 to B3 (nine) | lane/predictions.tsv, lane/prediction-ids.tsv | lane/results-run.txt |

Facts about method that the output files do not show:

- C2: the first run compared the shared cluster against hoods that kept only their nodes and
  hop counts, with no edges. The hoods of the earlier toys keep their edges. A second
  measurement, against hoods that keep their edges, was added after the first run was seen;
  the line marked "(added after the first run)" in views/results-run.txt is that one. Both
  lines are in that file.
- The views toy uses no rannoch crate: its graph is generated in an in-memory SQLite database.
- The lane toy runs on a changed copy of rannoch (branch toys/query-lane): a lane setting
  `events = false`, a `query` call on the sender, and a flow run that needs no event. The
  prediction texts name that branch.
- A5 and A6 predict what a gap in the design does today; a prediction that the query fails,
  or that no row is written, holds when that is what the output shows.
