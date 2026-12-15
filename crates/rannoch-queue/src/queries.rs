//! This crate's SQL, checked by forgr against the app's schema.json.

/// The events at status 0 of `ty`, with no `run_at`, after the cursor `?1`, in id order, that
/// have no 2 and no -1: one `ty` of a lane's read. An event with a 1 and no result is among them,
/// so a lane that starts at the nil id reads it again in its turn. The `ty` is in the text as an
/// integer, so SQLite does not prepare the statement again on each bind; a `u16` cannot put
/// anything else in the text, and each `ty` has its own cached statement.
pub(crate) fn lane(ty: u16) -> String {
    format!(
        "SELECT e.id, e.source, e.ty, e.data, e.run_at, e.status
FROM _events e WHERE e.status = 0 AND e.ty = {ty} AND e.id > ?1
AND e.run_at IS NULL
AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status IN (2, -1))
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

/// The last event at status 0 after the cursor `?1` of one of a lane's ranges, whatever its
/// results: with `ty`, the events of `ty` with no `run_at`; with none, those with a `run_at`. In
/// the snapshot of a read that found nothing left to do, it is the last event that range passed.
pub(crate) fn last(ty: Option<u16>) -> String {
    let range = match ty {
        Some(ty) => format!("_events e WHERE e.status = 0 AND e.ty = {ty} AND e.run_at IS NULL"),
        None => "_events e INDEXED BY _events_scheduled
WHERE e.status = 0 AND e.run_at IS NOT NULL"
            .to_owned(),
    };
    format!("SELECT max(e.id) FROM {range} AND e.id > ?1")
}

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

/// Whether the event `?1` has a -1. Read by its source, so it costs the same whatever the record
/// holds.
pub(crate) const FAILED: &str = "SELECT EXISTS (SELECT 1 FROM _events INDEXED BY _events_source
WHERE source = ?1 AND status = -1)";

/// The reason the retry of the event `?1`, of `ty` `?2`, carries, when its retry is on disk: an
/// event of the same `ty` whose source it is, at 0, with a `run_at`, as the queue sends a retry.
/// A reason the queue wrote as a JSON string is read back as its text. Read by its source, so
/// it costs the same whatever the record holds.
pub(crate) const RETRY: &str =
    "SELECT CASE json_type(data) WHEN 'text' THEN data ->> '$' ELSE data END
FROM _events INDEXED BY _events_source
WHERE source = ?1 AND status = 0 AND ty = ?2 AND run_at IS NOT NULL LIMIT 1";

/// Whether the event `?1` has neither a 2 nor a -1 on disk.
pub(crate) const UNFINISHED: &str =
    "SELECT NOT EXISTS (SELECT 1 FROM _events WHERE source = ?1 AND status IN (2, -1))";

/// Whether the event `?1` has a 1 on disk: a run of it started before. Read by its source, so it
/// costs the same whatever the record holds.
pub(crate) const STARTED: &str = "SELECT EXISTS (SELECT 1 FROM _events INDEXED BY _events_source
WHERE source = ?1 AND status = 1)";
