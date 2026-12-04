//! This crate's SQL, checked by forgr against the app's schema.json.

/// The events at status 0 of `ty` `?2`, with no `run_at`, after the cursor `?1`, in id order, that
/// no status event has as its source: one `ty` of a lane other than the scheduled lane. Each row
/// ends with its data's size in bytes.
pub(crate) const LANE: &str = "SELECT e.id, e.source, e.ty, e.data, e.run_at, e.status,
octet_length(e.data) FROM _events e WHERE e.status = 0 AND e.ty = ?2 AND e.id > ?1
AND e.run_at IS NULL
AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status <> 0)
ORDER BY e.id";

/// The scheduled lane's events: those at status 0 with a `run_at`, after the cursor `?1`, in id
/// order, that no status event has as its source. Each row ends with its data's size in bytes.
pub(crate) const SCHEDULED: &str = "SELECT e.id, e.source, e.ty, e.data, e.run_at, e.status,
octet_length(e.data) FROM _events e INDEXED BY _events_scheduled
WHERE e.status = 0 AND e.run_at IS NOT NULL AND e.id > ?1
AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status <> 0)
ORDER BY e.id";

/// The smallest `ty` above `?1` of an event at status 0 with no `run_at`: one step through the `ty`s the store
/// holds, one seek for each.
pub(crate) const NEXT_TY: &str =
    "SELECT ty FROM _events WHERE status = 0 AND run_at IS NULL AND ty > ?1 ORDER BY ty LIMIT 1";

/// The id of the newest event at status 0 of `ty` `?1`, with no `run_at`, that has a 1: where a
/// lane's cursor resumes for that `ty`.
pub(crate) const RESUME: &str = "SELECT e.id FROM _events e WHERE e.status = 0 AND e.ty = ?1
AND e.run_at IS NULL
AND EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status = 1)
ORDER BY e.id DESC LIMIT 1";

/// A -1 with the id `?1` about the event `?2`, of `ty` `?3`, whose data is `?4` as a JSON string.
pub(crate) const BIN: &str = "INSERT INTO _events (id, source, ty, data, run_at, status)
VALUES (?1, ?2, ?3, json_quote(?4), NULL, -1)";

/// One event by its id.
pub(crate) const EVENT: &str =
    "SELECT id, source, ty, data, run_at, status FROM _events WHERE id = ?1";

/// Whether the event `?1` has a -1.
pub(crate) const FAILED: &str =
    "SELECT EXISTS (SELECT 1 FROM _events WHERE source = ?1 AND status = -1)";
