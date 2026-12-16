//! This crate's SQL, over the tables and columns the app names; each name comes in quoted.

/// The row of `table` whose `key` is `?1` with the greatest `time` at or before `?3` when `time`
/// is text, else `?2`. Each column is read through the table's alias, so a column the table
/// lacks fails and is not read as a string.
pub(crate) fn as_of(table: &str, key: &str, time: &str) -> String {
    format!(
        "SELECT * FROM {table} t WHERE t.{key} = ?1
        AND t.{time} <= CASE typeof(t.{time}) WHEN 'text' THEN ?3 ELSE ?2 END
        ORDER BY t.{time} DESC LIMIT 1"
    )
}

/// The rows of `table` whose `from` is `?1` and whose `time` is at or before `?3` when `time` is
/// text, else `?2`, oldest first. Each column is read through the table's alias, so a column the
/// table lacks fails and is not read as a string.
pub(crate) fn edges(table: &str, from: &str, time: &str) -> String {
    format!(
        "SELECT * FROM {table} t WHERE t.{from} = ?1
        AND t.{time} <= CASE typeof(t.{time}) WHEN 'text' THEN ?3 ELSE ?2 END ORDER BY t.{time}"
    )
}

/// The greatest `event` among `table`'s rows whose `key` is `?1`, then its source chain through
/// `_events`, nearest first. Each column of `table` is read through its alias, so a column the
/// table lacks fails and is not read as a string.
pub(crate) fn why(table: &str, key: &str, event: &str) -> String {
    format!(
        "WITH RECURSIVE c(id, source, depth) AS (
        SELECT id, source, 0 FROM _events
            WHERE id = (SELECT max(t.{event}) FROM {table} t WHERE t.{key} = ?1)
        UNION ALL SELECT e.id, e.source, c.depth + 1 FROM _events e JOIN c ON e.id = c.source)
        SELECT id FROM c ORDER BY depth"
    )
}

/// The condition that a row of `table` aliased `alias` is at or before `?3` by its `time` column
/// when that is text, else `?2`, when `?2` is not null; none when the table names no `time`.
fn at(alias: &str, time: Option<&str>) -> String {
    time.map_or_else(String::new, |time| {
        let time = format!("{alias}.{time}");
        format!(
            " AND (?2 IS NULL
                OR {time} <= CASE typeof({time}) WHEN 'text' THEN ?3 ELSE ?2 END)"
        )
    })
}

/// The condition that the link of the row `e` of `table`, from `from` to `to`, is followed: the
/// weights of its rows, read as of `?2` by [`at`] when `time` is given, do not sum to zero. A NULL weight
/// adds 0. None when the table names no `weight`.
fn followed(table: &str, from: &str, to: &str, time: Option<&str>, weight: Option<&str>) -> String {
    weight.map_or_else(String::new, |weight| {
        format!(
            " AND (SELECT total(s.{weight}) FROM {table} s
                WHERE s.{from} = e.{from} AND s.{to} = e.{to}{}) <> 0",
            at("s", time)
        )
    })
}

/// One hop of a walk over `table`, from `from` to `to`, below `?4` hops and, when `time` is
/// given, over the rows whose `time` is at or before `?3` when it is text, else `?2`, when `?2`
/// is not null. When `weight` is given, a row is followed only while the weights of its link's
/// rows, those of `table` with its `from` and `to`, read as of `?2` the same way, do not sum to
/// zero; a NULL weight adds 0.
pub(crate) fn walk_step(
    table: &str,
    from: &str,
    to: &str,
    time: Option<&str>,
    weight: Option<&str>,
) -> String {
    let (at, followed) = (at("e", time), followed(table, from, to, time, weight));
    format!(
        " UNION SELECT CAST(e.{to} AS TEXT), w.depth + 1 FROM w JOIN {table} e
            ON e.{from} = w.node WHERE w.depth < ?4{at}{followed}"
    )
}

/// The far nodes of `?1` over `table`, from `from` to `to`, as text, a NULL `to` included when
/// `weight` is not given, and, when `time` is given, over the rows whose `time` is at or before
/// `?3` when it is text, else `?2`, when `?2` is not null. When `weight` is given, only the rows of a link [`walk_step`]
/// follows, which a NULL `to` is not. Each column is read through the table's alias, as
/// [`walk_step`] reads it, so a column the table lacks fails and is not read as a string.
pub(crate) fn hood_edges(
    table: &str,
    from: &str,
    to: &str,
    time: Option<&str>,
    weight: Option<&str>,
) -> String {
    let (at, followed) = (at("e", time), followed(table, from, to, time, weight));
    format!("SELECT CAST(e.{to} AS TEXT) FROM {table} e WHERE e.{from} = ?1{at}{followed}")
}

/// The nodes a walk from `?1` reaches over `steps`, each [`walk_step`], each at its fewest hops,
/// nearest first, at most `?5`.
pub(crate) fn walk(steps: &str) -> String {
    format!(
        "WITH RECURSIVE w(node, depth) AS (SELECT ?1, 0{steps})
        SELECT node, min(depth) AS d FROM w WHERE node <> ?1 GROUP BY node ORDER BY d, node
        LIMIT ?5"
    )
}

/// The rows of `table` that hold `?1` in `a` or `b`, read both ways: each row's other node, as
/// text, and its `weight`, 1 when the table names none and 0 when the weight is NULL. Each
/// column is read through the table's alias, so a column the table lacks fails and is not read
/// as a string.
pub(crate) fn rows(table: &str, a: &str, b: &str, weight: Option<&str>) -> String {
    let weight = weight.map_or_else(|| "1.0".to_owned(), |w| format!("coalesce(t.{w}, 0.0)"));
    format!(
        "SELECT CAST(t.{b} AS TEXT), {weight} FROM {table} t WHERE t.{a} = ?1
            UNION ALL SELECT CAST(t.{a} AS TEXT), {weight} FROM {table} t WHERE t.{b} = ?1"
    )
}
