# Reading your app's knowledge

An app writes its knowledge with events and reads it with queries. A query runs one step with no event, and the caller gets the step's result.

```
  caller --> query (type, data) --> reads lane --> the step for its type
  caller <-------------------- ctx.answer(result) <--------+
```

- A query is not an event: it has no id and no status, and it is never a row in `_events`.
- It runs on a lane with `events = false`, which lists each read's type in the settings file. Each query has its own run, so a slow one holds up no other.
- Its step takes the read's type, like any other step. It reads through its crate's `queries.rs` or the ontology crate, and gives its result with `Ctx::answer`.
- Its writes commit before it returns, and an event it emits is an ordinary event.

```toml
[lane.reads]
tys = [81, 82, 83]
events = false
```

```rust
let answer = rannoch.sender().query(82, json!({ "node": customer, "at": at }))?;
match answer.await {
    Ok(Ok(values)) => { /* the step's result */ }
    Ok(Err(reason)) => { /* the query failed, and says why */ }
    Err(_) => { /* the step panicked */ }
}
```

A step handling an event reads the store the same way, and uses what it reads to decide what to write and which type to emit. rannoch-graph keeps warm walks in memory and folds in the rows each commit writes, so a repeated walk does not read the store.

Requirements: FR-RANNOCH-134, FR-RANNOCH-125, FR-RANNOCH-127.
