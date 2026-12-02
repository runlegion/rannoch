//! This crate's SQL, checked by forgr against the app's schema.json.

/// The events at 0 whose id is below `?1` and that have a 2, deleted with their status rows:
/// the rows whose source is one of them and whose status is not 0.
pub(crate) const TRIM: &str = "WITH done(id) AS (SELECT e.id FROM _events e
WHERE e.status = 0 AND e.id < ?1
AND EXISTS (SELECT 1 FROM _events s INDEXED BY _events_source WHERE s.source = e.id AND s.status = 2))
DELETE FROM _events WHERE id IN done OR (status <> 0 AND source IN done)";

/// The event `?1`, when it has a 2, deleted with its status rows: the rows whose source is it
/// and whose status is not 0.
pub(crate) const TRIM_DONE: &str = "WITH done(id) AS (SELECT ?1
WHERE EXISTS (SELECT 1 FROM _events s INDEXED BY _events_source WHERE s.source = ?1 AND s.status = 2))
DELETE FROM _events WHERE id IN done OR (status <> 0 AND source IN done)";

/// The ty and `run_at` of the event `?1`, the 0 whose lane decides whether it is trimmed.
pub(crate) const LANE_OF: &str = "SELECT ty, run_at FROM _events WHERE id = ?1 AND status = 0";

#[cfg(test)]
mod tests {
    use super::{TRIM, TRIM_DONE};

    /// The plan SQLite makes for `sql` against rannoch's schema, one line for each step.
    fn plan(sql: &str, keys: &[&dyn rusqlite::ToSql]) -> Vec<String> {
        let store = rannoch_core::forgr::empty_store();
        let mut select = store.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let plan: Vec<String> = select
            .query_map(keys, |r| r.get(3))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        println!("{}", plan.join("\n"));
        plan
    }

    #[tokio::test(start_paused = true)]
    async fn trim_finds_an_events_2_by_the_event_not_by_reading_every_2() {
        let one = plan(TRIM_DONE, &[&uuid::Uuid::nil().to_string()]);
        let by_age = plan(TRIM, &[&uuid::Uuid::nil().to_string()]);
        for plan in [one, by_age] {
            // The 2 is looked up by its source, one event at a time; SQLite words an EXISTS
            // read of `s` as "SEARCH s EXISTS USING INDEX ...".
            assert!(
                plan.iter()
                    .any(|step| step == "SEARCH s EXISTS USING INDEX _events_source (source=?)"),
                "{plan:#?}"
            );
            assert!(
                !plan
                    .iter()
                    .any(|step| step.contains(" s ") && step.contains("_events_status_id")),
                "{plan:#?}"
            );
        }
    }
}
