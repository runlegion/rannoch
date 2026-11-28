//! This crate's SQL, checked by forgr against the app's schema.json.

/// A lane's events at status 0 after the cursor `?1`, in id order: with `?2` set, the scheduled lane's, every event with a `run_at`; and every event
/// with no `run_at` whose `ty` is in the JSON array `?3`, or, with `?4` set, the default lane's,
/// whose `ty` is not in the JSON array `?5`. Each row ends with its data's size in bytes.
pub(crate) const LANE: &str = "SELECT e.id, e.source, e.ty, e.data, e.run_at, e.status,
octet_length(e.data) FROM _events e WHERE e.id > ?1 AND e.status = 0
AND CASE WHEN e.run_at IS NOT NULL THEN ?2
ELSE e.ty IN (SELECT value FROM json_each(?3))
OR (?4 AND e.ty NOT IN (SELECT value FROM json_each(?5))) END
ORDER BY e.id";

/// A -1 with the id `?1` about the event `?2`, of `ty` `?3`, whose data is `?4` as a JSON string.
pub(crate) const BIN: &str = "INSERT INTO _events (id, source, ty, data, run_at, status)
VALUES (?1, ?2, ?3, json_quote(?4), NULL, -1)";

/// One event by its id.
pub(crate) const EVENT: &str =
    "SELECT id, source, ty, data, run_at, status FROM _events WHERE id = ?1";

/// Whether the event `?1` has a -1.
pub(crate) const FAILED: &str =
    "SELECT EXISTS (SELECT 1 FROM _events WHERE source = ?1 AND status = -1)";

/// The cursor of the last checkpoint of the lane `?1`: the newest 2 with no source whose data
/// is `{"$checkpoint": {"lane": ?1, "cursor": <id>}}`.
pub(crate) const CHECKPOINT: &str = "SELECT json_extract(data, '$.\"$checkpoint\".cursor')
FROM _events WHERE status = 2 AND source IS NULL
AND json_extract(data, '$.\"$checkpoint\".lane') = ?1 ORDER BY id DESC LIMIT 1";

/// A checkpoint with the id `?1`, of `ty` `?2`, for the lane `?3` at the cursor `?4`.
pub(crate) const MARK: &str = "INSERT INTO _events (id, source, ty, data, run_at, status)
VALUES (?1, NULL, ?2, json_object('$checkpoint', json_object('lane', ?3, 'cursor', ?4)), NULL, 2)";

/// The number of `_events` rows at each status.
pub(crate) const REPORT: &str =
    "SELECT status, count(*) FROM _events GROUP BY status ORDER BY status";
