//! This crate's SQL, checked by forgr against the app's schema.json.

/// The events at 0 whose id is below `?1` and that have a 2, deleted with their status rows:
/// the rows whose source is one of them and whose status is not 0.
pub(crate) const TRIM: &str = "WITH done(id) AS (SELECT e.id FROM _events e
WHERE e.status = 0 AND e.id < ?1
AND EXISTS (SELECT 1 FROM _events s WHERE s.source = e.id AND s.status = 2))
DELETE FROM _events WHERE id IN done OR (status <> 0 AND source IN done)";

/// The event `?1`, when it has a 2, deleted with its status rows: the rows whose source is it
/// and whose status is not 0.
pub(crate) const TRIM_DONE: &str = "WITH done(id) AS (SELECT ?1
WHERE EXISTS (SELECT 1 FROM _events s WHERE s.source = ?1 AND s.status = 2))
DELETE FROM _events WHERE id IN done OR (status <> 0 AND source IN done)";

/// The ty and `run_at` of the event `?1`, the 0 whose lane decides whether it is trimmed.
pub(crate) const LANE_OF: &str = "SELECT ty, run_at FROM _events WHERE id = ?1 AND status = 0";
