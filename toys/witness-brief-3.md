# Witness brief, third set

Seven predictions were emitted to legion's uncertainty engine before their runs. Judge each
against the raw run output named beside it, and nothing else. Paths are relative to this
folder (`toys/`).

| Predictions | Text and ids | Raw evidence |
|---|---|---|
| R1 to R7 | lane/predictions-report.tsv (key, confidence, feature, text), lane/prediction-ids-report.tsv (key, confidence, id) | lane/results-report.txt; for R5: lane/results-report-suite.txt |

Facts about method that the output files do not show:

- The toy (lane/src/bin/report.rs) runs on branch toys/query-lane of rannoch: the lane setting
  `events = false`, a `query` call on the sender, a flow run that needs no event, and two
  steps, `later` and `answer`.
- R2 and R3 are each reported two ways in the output: whether the answering flow saw the row
  when it ran (a step in that flow read the store), and whether the row was in the store when
  the caller got its answer. The predictions speak of the caller.
- R7 is measured in the same run as R3: the flow that stores a row has a step after its store
  step that reads the store.
- lane/results-report-suite.txt is a filtered excerpt of `cargo test --release --workspace
  --exclude rannoch-processor-onnx` on that branch: each `Running` line names a test binary,
  and the last line is a sum the predictor computed from the `test result` lines.
- R1 to R4, R6 and R7 were each run once.
