//! This crate's SQL, checked by forgr against the app's schema.json.

/// The events at status 0 of `ty`, with no `run_at`, after the cursor `?1`, in id order, that no
/// status event has as its source: one `ty` of a lane other than the scheduled lane. Each row
/// ends with its data's size in bytes. The `ty` is in the text as an integer, so SQLite does not
/// prepare the statement again on each bind; a `u16` cannot put anything else in the text, and
/// each `ty` has its own cached statement.
pub(crate) fn lane(ty: u16) -> String {
    format!(
        "SELECT e.id, e.source, e.ty, e.data, e.run_at, e.status,
octet_length(e.data) FROM _events e WHERE e.status = 0 AND e.ty = {ty} AND e.id > ?1
AND e.run_at IS NULL
AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status <> 0)
ORDER BY e.id"
    )
}

/// The scheduled lane's events at status 0 after the cursor `?1`, in id order, that have no 2
/// and no -1: with `ty`, those of `ty` with no `run_at`; with none, those with a `run_at`. Each
/// row is the event's id and `run_at`.
pub(crate) fn scheduled(ty: Option<u16>) -> String {
    let range = match ty {
        Some(ty) => format!("_events e WHERE e.status = 0 AND e.ty = {ty} AND e.run_at IS NULL"),
        None => "_events e INDEXED BY _events_scheduled
WHERE e.status = 0 AND e.run_at IS NOT NULL"
            .to_owned(),
    };
    format!(
        "SELECT e.id, e.run_at FROM {range} AND e.id > ?1
AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status IN (2, -1))
ORDER BY e.id"
    )
}

/// The event of `ty` with no `run_at` that the newest 1 of `ty` is about, its row ending with its
/// 1's id. A 1 has no `run_at`, so the 1s of `ty` are one range of `_events_ty`, read back from
/// its end.
pub(crate) fn newest(ty: u16) -> String {
    format!(
        "SELECT e.id, e.source, e.ty, e.data, e.run_at, e.status, s.id
FROM _events s INDEXED BY _events_ty CROSS JOIN _events e ON e.id = s.source
WHERE s.status = 1 AND s.ty = {ty} AND s.run_at IS NULL AND e.run_at IS NULL
ORDER BY s.id DESC LIMIT 1"
    )
}

/// The events of `ty` with no `run_at` that have a 1 and no 2 and no -1, read through the 1s of
/// `ty`, one range of `_events_ty`, in the order of their 1s.
pub(crate) fn unfinished(ty: u16) -> String {
    format!(
        "SELECT e.id, e.source, e.ty, e.data, e.run_at, e.status
FROM _events s INDEXED BY _events_ty CROSS JOIN _events e ON e.id = s.source
WHERE s.status = 1 AND s.ty = {ty} AND s.run_at IS NULL AND e.run_at IS NULL
AND NOT EXISTS (SELECT 1 FROM _events d WHERE d.source = e.id AND d.status IN (2, -1))
ORDER BY s.id"
    )
}

/// Whether the event `?1` has a 2 or a -1.
pub(crate) const DONE: &str =
    "SELECT EXISTS (SELECT 1 FROM _events WHERE source = ?1 AND status IN (2, -1))";

/// The smallest `ty` above `?1` of an event at status 0 with no `run_at`: one step through the `ty`s the store
/// holds, one seek for each.
pub(crate) const NEXT_TY: &str =
    "SELECT ty FROM _events WHERE status = 0 AND run_at IS NULL AND ty > ?1 ORDER BY ty LIMIT 1";

/// A -1 with the id `?1` about the event `?2`, of `ty` `?3`, whose data is `?4` as a JSON string.
pub(crate) const BIN: &str = "INSERT INTO _events (id, source, ty, data, run_at, status)
VALUES (?1, ?2, ?3, json_quote(?4), NULL, -1)";

/// One event by its id.
pub(crate) const EVENT: &str =
    "SELECT id, source, ty, data, run_at, status FROM _events WHERE id = ?1";

/// Whether the event `?1` has a -1.
pub(crate) const FAILED: &str =
    "SELECT EXISTS (SELECT 1 FROM _events WHERE source = ?1 AND status = -1)";
