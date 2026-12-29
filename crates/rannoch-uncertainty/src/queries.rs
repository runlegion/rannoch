//! This crate's SQL, checked by forgr against `rannoch-core`'s schema for tests.
//!
//! A row is only ever added. A row of weight 1 keeps something, and a row of weight -1 with the
//! same id, or for a sighting the same step, takes it back: what is kept stands while its
//! weights sum above zero.

/// Notes that this machine is watching for the kind `?1` from `?2`, if it was not already.
pub(crate) const WATCH: &str = "INSERT INTO _uncertainty_watching (kind, at) VALUES (?1, ?2)
ON CONFLICT DO NOTHING";

/// What the rows of the prediction `?1` weigh, and how many there are.
pub(crate) const PREDICTION: &str = "SELECT coalesce(sum(weight), 0), count(*)
FROM _uncertainty_predicted WHERE id = ?1";

/// Keeps a prediction.
pub(crate) const PREDICT: &str = "INSERT INTO _uncertainty_predicted
(row, id, kind, weight, about, says, sure, by_whom, at, due, settles, looks)
VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)";

/// Takes back the prediction `?2`.
pub(crate) const WITHDRAW: &str = "INSERT INTO _uncertainty_predicted (row, id, kind, weight)
VALUES (?1, ?2, ?3, -1)";

/// What the rows that the step `?1` wrote weigh, and how many there are. A step tells of one
/// sighting.
pub(crate) const TELLING: &str = "SELECT coalesce(sum(weight), 0), count(*)
FROM _uncertainty_seen WHERE step = ?1";

/// Keeps what the step `?3` tells of a sighting.
pub(crate) const TELL: &str = "INSERT INTO _uncertainty_seen
(row, id, step, kind, weight, predicted, about, happened, source, at)
VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, ?7, ?8, ?9)";

/// Takes back what the step `?3` told of the sighting `?2`, naming the prediction it answered.
pub(crate) const UNTELL: &str = "INSERT INTO _uncertainty_seen
(row, id, step, kind, weight, predicted) VALUES (?1, ?2, ?3, ?4, -1, ?5)";

/// Keeps one way in which a case can be like another.
pub(crate) const ALIKE: &str = "INSERT INTO _uncertainty_alike (row, id, step, kind, way, alike)
VALUES (?1, ?2, ?3, ?4, ?5, ?6) ON CONFLICT DO NOTHING";

/// The predictions of the kind `?1` that stand and are alike in the way `?2`, by `?3`, oldest
/// first: each one's id, its case, and when its answer is due.
pub(crate) const PREDICTIONS: &str = "SELECT p.id, max(p.about), max(p.due)
FROM _uncertainty_alike a JOIN _uncertainty_predicted p ON p.id = a.id
WHERE a.kind = ?1 AND a.way = ?2 AND a.alike = ?3
GROUP BY p.id HAVING sum(p.weight) > 0 ORDER BY max(p.at), p.id";

/// The sightings that answer a prediction of the kind `?1` alike in the way `?2`, by `?3`, and
/// that some step still stands by: the prediction, the case, what happened, who saw it, when,
/// and whether who saw it is who predicted. One sighting is one row, however many steps told it,
/// but for one told with its case in two shapes, which is a row for each.
pub(crate) const ANSWERS: &str =
    "SELECT s.predicted, s.about, max(s.happened), max(s.source), min(s.at),
max(s.source) = (SELECT max(p.by_whom) FROM _uncertainty_predicted p WHERE p.id = s.predicted)
FROM _uncertainty_alike a JOIN _uncertainty_seen s ON s.predicted = a.id
WHERE a.kind = ?1 AND a.way = ?2 AND a.alike = ?3 AND s.weight = 1
AND (SELECT sum(t.weight) FROM _uncertainty_seen t WHERE t.step = s.step) > 0
GROUP BY s.predicted, s.id, s.about ORDER BY min(s.at), s.id";

/// The sightings of the kind `?1` that stand alone, answering no prediction, alike in the way
/// `?2`, by `?3`, and that some step still stands by: each one's id, the case, what happened, who
/// saw it and when. One that was told with different endings, or with its case in two shapes, is a
/// row for each.
pub(crate) const ALONE: &str = "SELECT s.id, s.about, s.happened, max(s.source), min(s.at)
FROM _uncertainty_alike a JOIN _uncertainty_seen s ON s.id = a.id AND s.step = a.step
WHERE a.kind = ?1 AND a.way = ?2 AND a.alike = ?3 AND s.predicted IS NULL AND s.weight = 1
AND (SELECT sum(t.weight) FROM _uncertainty_seen t WHERE t.step = s.step) > 0
GROUP BY s.id, s.happened, s.about ORDER BY min(s.at), s.id, s.happened";

/// When this machine began watching for the kind `?1`.
pub(crate) const WATCHING: &str = "SELECT at FROM _uncertainty_watching WHERE kind = ?1";

/// The predictions of the kind `?1` that stand and said how sure, oldest first, with each thing
/// somebody other than the predictor saw of them once they were made: the prediction, how sure,
/// what it said, and what happened.
pub(crate) const CLAIMS: &str = "SELECT p.id, p.sure, p.says, max(s.happened)
FROM _uncertainty_predicted p JOIN _uncertainty_seen s ON s.predicted = p.id
WHERE p.kind = ?1 AND p.weight = 1 AND p.sure IS NOT NULL
AND p.at = (SELECT max(q.at) FROM _uncertainty_predicted q WHERE q.id = p.id AND q.weight = 1)
AND (SELECT sum(q.weight) FROM _uncertainty_predicted q WHERE q.id = p.id) > 0
AND s.weight = 1 AND s.source <> p.by_whom
AND (SELECT sum(t.weight) FROM _uncertainty_seen t WHERE t.step = s.step) > 0
GROUP BY p.id, s.id HAVING min(s.at) >= p.at ORDER BY p.at, p.id, s.id";

/// The predictions that stand, whose answer was due before `?1`, and that nobody but the
/// predictor has seen the end of, of the kind `?2` or, when it is null, of every kind; the longest
/// overdue first.
pub(crate) const OVERDUE: &str = "SELECT p.id, p.kind, p.about, p.says, p.sure, p.by_whom,
p.settles, p.looks, p.due
FROM _uncertainty_predicted p
WHERE p.weight = 1 AND p.due < ?1 AND (?2 IS NULL OR p.kind = ?2)
AND p.at = (SELECT max(q.at) FROM _uncertainty_predicted q WHERE q.id = p.id AND q.weight = 1)
AND (SELECT sum(q.weight) FROM _uncertainty_predicted q WHERE q.id = p.id) > 0
AND NOT EXISTS (SELECT 1 FROM _uncertainty_seen s
WHERE s.predicted = p.id AND s.weight = 1 AND s.source <> p.by_whom
AND (SELECT sum(t.weight) FROM _uncertainty_seen t WHERE t.step = s.step) > 0)
GROUP BY p.id ORDER BY p.due, p.id";
