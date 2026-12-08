# Query

A query runs one processor with no event, and its caller gets that processor's result. It runs on a lane that carries no events.

```
  caller --> query (ty, data) --> query lane --> processor for ty
                                                     |
                     writes --> commit in the query's own transaction, before it returns
                     nexts --> ordinary events, through the inbox
                                                     |
  caller <------------- the processor's result <-----+
```

## Rules

- A query is not an event. It has no id and no status, and it is never a row in `_events`.
- The processor gives its result with `Ctx::answer` (toys/processor-root, round 7, H4).
- An event its processor emits is an ordinary event, kept and processed like any other.
- A query has no event, so its processor's writes commit in the query's own transaction and are in the store when it returns. A write the table refuses fails the query and writes nothing.
- Each query has its own run, so a slow one holds up no other.
- A processor means the same on a query lane as on any other, and a read gives the same result on either.
- The default lane and the scheduled lane always carry events.

Requirements: FR-RANNOCH-134. Design: RESEARCH 01a248a0-425c (the flow walk).
