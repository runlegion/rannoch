//! This crate's SQL, checked by forgr against the app's schema.json.

/// A lane's events at status 0 after the cursor `?1`, in id order, that no status event has as
/// its source: with `?2` set, the scheduled lane's, every event with a `run_at`; and every event
/// with no `run_at` whose `ty` is in the JSON array `?3`, or, with `?4` set, the default lane's,
/// whose `ty` is not in the JSON array `?5`. Each row ends with its data's size in bytes.
pub(crate) const LANE: &str = "SELECT e.id, e.source, e.ty, e.data, e.run_at, e.status,
octet_length(e.data) FROM _events e WHERE e.id > ?1 AND e.status = 0
AND CASE WHEN e.run_at IS NOT NULL THEN ?2
ELSE e.ty IN (SELECT value FROM json_each(?3))
OR (?4 AND e.ty NOT IN (SELECT value FROM json_each(?5))) END
AND NOT EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status <> 0)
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

/// The 1s whose event has no 2 or -1: the 1's id, its event's id and the event's ty.
pub(crate) const ONES: &str = "SELECT s.id, s.source, s.ty FROM _events s WHERE s.status = 1
AND NOT EXISTS (SELECT 1 FROM _events r WHERE r.source = s.source AND r.status IN (2, -1))";

/// Every row in the tree below `?1`, read from the tree's ids into `_events` by primary key.
pub(crate) const TREE: &str = "WITH RECURSIVE tree(id) AS (
    SELECT id FROM _events WHERE source = ?1
    UNION SELECT e.id FROM _events e JOIN tree t ON e.source = t.id
) SELECT e.id FROM tree CROSS JOIN _events e ON e.id = tree.id";

/// The number of `_events` rows at each status.
pub(crate) const REPORT: &str =
    "SELECT status, count(*) FROM _events GROUP BY status ORDER BY status";
