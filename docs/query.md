# Query

A query runs one step with no event, and its caller gets the step's result. It runs on a lane that carries no events.

```
  caller --> query (ty, data) --> query lane --> the step for ty
  caller <------------- ctx.answer(result) <---------+
```

- A query is not an event: it has no id and no status, and it is never a row in `_events`.
- The step gives its result with `Ctx::answer`.
- Its writes commit before it returns. An event it emits is an ordinary event.
- Each query has its own run, so a slow one holds up no other.

Requirements: FR-RANNOCH-134.
