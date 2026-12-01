# Witness brief, fourth set

Three predictions were emitted to legion's uncertainty engine before their runs. Judge each
against the raw run output named beside it, and nothing else. Paths are relative to this
folder (`toys/`).

| Predictions | Text and ids | Raw evidence |
|---|---|---|
| V1 to V3 | lane/predictions-carry.tsv (key, confidence, feature, text), lane/prediction-ids-carry.tsv (key, confidence, id) | lane/results-carry.txt (three runs) |

Facts about method that the output files do not show:

- The toy is lane/src/bin/carry.rs. You may read it to check what its lines count: the claim
  "no step reads the store" rests on the source of its two actions, `add` and the one named
  `twice` (the struct is called `Seen` in the file, a name left over from an earlier toy).
- Each `--- run` line prints the commit of branch toys/query-lane that the binary was built
  from at the time the line was printed; the binary itself does not print it.
