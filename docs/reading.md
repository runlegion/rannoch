# Reading your app's knowledge

An app writes its knowledge with events and reads it with queries ([query.md](query.md)).

## What an app sets up

1. **A lane for reads,** in the settings file: a lane with `events = false`, listing each read's type.

```toml
[lane.reads]
tys = [81, 82, 83]
events = false
```

2. **A step for each read,** wired like any other. It reads through its crate's `queries.rs` or calls the ontology crate, and gives its result with `Ctx::answer`.

## Asking

```rust
let answer = rannoch.sender().query(82, json!({ "node": customer, "at": at }))?;
match answer.await {
    Ok(Ok(values)) => { /* the step's result */ }
    Ok(Err(reason)) => { /* the query failed, and says why */ }
    Err(_) => { /* the step panicked */ }
}
```

## Reading inside a flow

A step handling an event reads its store the same way, through `queries.rs` or the ontology crate, and uses the answer itself to decide what to write and which outlet to use.

## Warm reads

rannoch-graph keeps warm walks in memory and folds in the rows each commit writes, so a repeated walk does not read the store (FR-RANNOCH-127). Each block's options and output are in rannoch-graph's crate documentation.

Requirements: FR-RANNOCH-134, FR-RANNOCH-125, FR-RANNOCH-127.
