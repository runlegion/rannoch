# Query

A query runs one processor with no event, and its caller gets that processor's result. It runs on a lane that carries no events.

```
  caller --> query (ty, data) --> query lane --> processor for ty
                                                     |
                     rows --> the append, as one write, before it returns
                     nexts --> ordinary events, through the inbox
                                                     |
  caller <------------- the processor's result <-----+
```

## Rules

- A query is not an event. It has no id and no status, and it is never a row in `_events`.
- An event its processor emits is an ordinary event, kept and processed like any other.
- Its rows are written through the append, as every row is, and are in the store when the query returns. A row the table refuses fails the query and writes nothing.
- Each query has its own run, so a slow one holds up no other.
- A processor means the same on a query lane as on any other, and a read gives the same result on either.
- The default lane and the scheduled lane always carry events.

Requirements: FR-RANNOCH-134. Design: RESEARCH 01a248a0-425c (the flow walk).
