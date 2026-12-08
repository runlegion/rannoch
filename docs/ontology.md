# Crafting an ontology

An app's ontology is what it knows: the things it knows about, the links between them, and when each was true. Every app on rannoch supplies one, in its own ontology crate. The crate owns the app's tables and the reads its app needs over them.

rannoch-graph gives the crate its building blocks: `as_of`, `why`, `walk`, `edges`, the scoring tools and the warm reads. They are functions over whatever tables and columns the crate names; rannoch-graph owns no tables, imposes no shape and runs no step. The app's own steps call the ontology crate, and the crate builds each read from the blocks.

What the tables are, what a row carries and how it is keyed are the app's choices. This page shows one app's choices, Westwind's, and what each cost or bought. The examples are proven on rannoch branch `toys/processor-root`, round 5 (`predictions-round5.md`), over Westwind, the team's sample database (RESEARCH 01a1b37a).

## Westwind's shape

```
  thing tables           one per kind:    customer, product, ord, ...
    id, at, <facts>, event                key: (id, at)

  fact tables            one per fact that changes:   price
    <thing>, at, <value>, event           key: (<thing>, at)

  link tables            one per kind of link:   placed, contains, supplied_by, ...
    src, dst, at, weight, [<facts>], event    key: (src, dst, at, weight)
```

- **A thing** is a row of its kind's table, keyed by its id and the time it is true from.
- **A fact that changes** gets its own table, so its history is rows. A product's name stays on `product`; its price, which changes, is `price`.
- **A link** is the rows of one link table with one `src` and one `dst`. Facts that belong to the link go on its rows: an order line is `contains`, from an order to a product, with its quantity, unit price and discount.
- **Every row carries** `at`, the time it is true from (valid time, in ms), and `event`, the id of the event that wrote it (its recorded time, since ids are UUIDv7). Westwind carries both because its reads use `as_of` and `why`; an app that asks neither question carries neither.

## Westwind's choices

1. **Rows are only added.** A changed fact is a new row at its own time. `as_of` reads the newest row at or before a time.
2. **A link ends with a row, not a delete.** Write a row with weight -1 against the +1 that started it; a walk follows a link only while its weights do not sum to zero. Use whole numbers, 1 and -1, so the sum is exactly zero.
3. **The key is the thing and its time, never the event.** A repeat of the same fact writes nothing (`ON CONFLICT DO NOTHING`), so replaying events changes nothing. The `event` column keeps the first writer.
4. **Every row names its event,** so `why` can walk from any fact back to the event that wrote it, and on through each event's source.
5. **Times come from the event, never the clock.** The valid time is in the payload; the recorded time is the event's id. A replay then writes the same rows.

What round 5 showed for choices 3 and 4:

| Run | Tables | `why` on a product |
|---|---|---|
| Load: 1,196 events | as written | the event that loaded it |
| Replay every event | no count changes | the same event |
| Rebuild `_events` and replay | no count changes | nothing: the row names an event the new log does not hold |

A trimmed lane (rannoch-events-trim) removes events the same way, so its facts lose their `why`. Trim only lanes whose provenance no one asks for.

## Westwind, from tables to a graph

Westwind is Northwind's shape: customers, orders, order details, products, categories, suppliers, employees, shippers. Neo4j's GraphAcademy publishes the same mapping for Northwind; here it is as Westwind's ontology crate holds it.

| Westwind table or column | In the ontology |
|---|---|
| `customers`, `employees`, `shippers`, `suppliers`, `categories`, `products`, `orders` | a thing table each (`ord` for orders) |
| `products.unit_price` | the fact table `price`, because a price changes |
| `orders.customer_id` | link `placed`, customer to order, at the order date |
| `orders.employee_id` | link `took`, employee to order |
| `orders.shipper_id` | link `shipped_by`, order to shipper |
| `order_details` (a join table) | link `contains`, order to product, with quantity, unit price and discount |
| `products.category_id` | link `in_category` |
| `products.supplier_id` | link `supplied_by` |
| `employees.reports_to` | link `reports_to`, employee to employee |

A producer reads each relational row and sends it as one event; one processor turns it into rows in that event's transaction. An order line reads its order's date from the store, so the line is true from the day the order was placed.

```rust
// Part of the ingest step (toys/processor-root, src/round5.rs): one relational row in, its facts
// and links out. `x` is the event's id, written into every row as its `event`.
"orders" => {
    let on = date_ms(s(r, "order_date"));
    run(q::INSERT_ORD, &[&id, &on, &x])?;
    link(ctx, "placed", s(r, "customer_id"), id, on, 1, x)?;
    link(ctx, "took", s(r, "employee_id"), id, on, 1, x)?;
    link(ctx, "shipped_by", id, s(r, "shipper_id"), on, 1, x)?;
}
"order_details" => {
    // A read of the store: the line is true from its order's date.
    let order = s(r, "order_id");
    let on: Option<i64> = db.query_row(q::ORDER_DATE, [order], |row| row.get(0)).map_err(e)?;
    let on = on.ok_or_else(|| format!("order {order} is not recorded yet"))?;
    run(q::INSERT_CONTAINS, &[&order, &s(r, "product_id"), &on, &r["quantity"].as_i64(),
        &r["unit_price"].as_f64(), &r["discount"].as_f64(), &x])?;
}
```

```sql
-- queries.rs, for the step above
INSERT_ORD:      INSERT INTO ord VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING
ORDER_DATE:      SELECT min(at) FROM ord WHERE id = ?1
INSERT_CONTAINS: INSERT INTO contains VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7) ON CONFLICT DO NOTHING
LINK:            INSERT INTO <link> (src, dst, at, weight, event) VALUES (?1, ?2, ?3, ?4, ?5) ON CONFLICT DO NOTHING
```

Ending a link, from the `supplier.set` step: read which supplier the link is with now, then write a -1 row against it and a +1 row for the new one, both at the change's time.

```sql
CURRENT_SUPPLIER: SELECT dst FROM supplied_by WHERE src = ?1 AND at <= ?2
                  GROUP BY dst HAVING sum(weight) != 0
``` Westwind's 1,196 rows became 40 customers, 9 employees, 3 shippers, 8 suppliers, 8 categories, 20 products, 20 prices and 320 orders, with 1,796 link rows.

Then the world changes, as two events:

- `price.raised` raises a product from 6 to 12 on 2025-09-01. Its processor emits `price.set`, which adds a `price` row at that date.
- `supplier.set` moves another product to a new supplier on 2025-09-01: a -1 row on the old `supplied_by` link and a +1 row on the new one.

Three questions the relational tables could not answer, each one read in Westwind's ontology crate, built from rannoch-graph's blocks. Each block is shown with what the crate names for it, in the notation rannoch-graph takes today; its Rust form follows rannoch#263.

**Why does an order line hold its price?**

```json
{"do": "as_of", "with": {"table": "price", "key": "product", "time": "at"}}
{"do": "why",   "with": {"table": "price", "key": "product", "event": "event"}}
```

`as_of` at 2025-08-15 gives 6, and at 2025-09-15 gives 12. `why` gives the `price.set` event, then its source, the `price.raised` event. Read against `contains`, it shows which lines hold the price of their day: 35 of the product's 52 lines.

**Who supplied what this customer bought, as of a date?**

```json
{"do": "walk", "with": {"walk": {"hops": 3, "cap": 10000, "via": {
  "placed":      {"from": "src", "to": "dst", "time": "at", "weight": "weight"},
  "contains":    {"from": "src", "to": "dst", "time": "at", "weight": "weight"},
  "supplied_by": {"from": "src", "to": "dst", "time": "at", "weight": "weight"}}}}}
```

As of 2025-08-31 the walk reaches the old supplier and not the new one; as of 2025-09-02, the new one and not the old. Nothing was updated: the walk reads the link's weights as of the time it is given.

**Who is above this employee?**

```json
{"do": "walk", "with": {"walk": {"hops": 5, "cap": 100,
  "via": {"reports_to": {"from": "src", "to": "dst"}}}}}
```

Their manager at 1 hop, and their manager's manager at 2.

## A table that should be a graph

When an app reaches for a table, ask what the rows are facts about. Each of these was asked for as a table:

| Asked for | As a graph |
|---|---|
| A `uses` table keyed by character, time and ability, holding the event's fields (warden) | The use is already an event. Its fact is a link, character to the place or placeable it touched, at the event's time. |
| A `news_cache` upserted by source URL (huttspawn) | An entry is a thing keyed by its URL; each fetch that finds it changed adds a row at its time. |
| The runtime keeping the last hash of a form (kelex) | A form is a thing; its contract hash is a fact that changes, one row per version. The step reads the newest. |
| A string table as one table of rows (kessel) | Each string is a fact about the node its id names, one row per locale and build. |

The signs of a table where a graph belongs: an update, a delete, an upsert, a "last value", or a key that includes the event.

## Statements about statements

When the app needs to say who said a fact and how sure they were, make the claim itself a thing: a `claim` row with its speaker, its sureness and its time, and links from the claim to what it is about. RDF 1.2's triple terms (a W3C Working Draft in 2026) do the same, giving each statement a reifier that further statements can describe. When nothing needs to be said about the fact, it stays a link with a weight.

## Current practice

Recent work on knowledge graphs, much of it for agent memory, has arrived where rannoch-graph already is:

- **Two times on every fact.** Zep's Graphiti keeps when an edge was true and when it was recorded, and invalidates an edge rather than deleting it; papers in 2026 (TOKI, TGMS) build operators and stores on the same two times. In Westwind: `at` and `event`, and the -1 row.
- **Every fact traces to its source.** Graphiti calls the raw input an episode. Here the episode is the event, and `why` walks to it.
- **The graph as a layer over tables.** SQL:2023's property graph queries (SQL/PGQ; DuckPGQ in DuckDB) define vertices and edges over ordinary tables. rannoch-graph's blocks do the same over the tables an ontology crate names.
- **Graphs built by models.** Extraction guided by the ontology, then resolving duplicate entities, kept in layers: source, mentions, resolved things. Here: the event is the source, a processor writes mentions, and a later step links them to the thing they name by its natural key.

## Naming columns

Every block reads the columns the ontology crate names for it. A walk given a column the table lacks fails, naming the column. `as_of`, `edges`, `why` and the scoring tools answer nothing instead, today: rannoch#264 makes them fail the same way. Until it lands, check each column name against the ontology crate's migrations.

## Sources

- Graphiti: https://github.com/getzep/graphiti
- TOKI, a bitemporal operator algebra for agent memory: https://arxiv.org/pdf/2606.06240
- TGMS, an agent-native bi-temporal graph system: https://arxiv.org/pdf/2607.10265
- RDF 1.2 Concepts, Working Draft 2026-03-28: https://www.w3.org/TR/2026/WD-rdf12-concepts-20260328/
- DuckDB graph queries (SQL/PGQ): https://duckdb.org/docs/current/guides/sql_features/graph_queries
- GraphAcademy, Northwind relational to graph: https://graphacademy.neo4j.com/courses/importing-relational-to-graph/2-modelling/3-identifying-nodes
- LLM-empowered knowledge graph construction, a survey: https://arxiv.org/pdf/2510.20345

Proof: rannoch branch `toys/processor-root`, round 5. Requirements: FR-RANNOCH-125 (rannoch-graph).
