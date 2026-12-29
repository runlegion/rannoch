//! Rows already kept, as this app or an older one of it kept them, made with forgr's factories.
#![allow(dead_code, reason = "each test binary uses its own part")]

use rannoch_core::clock::{new_id, now};
use rannoch_core::forgr::{_uncertainty_alike, _uncertainty_predicted, _uncertainty_seen};
use rusqlite::Connection;
use serde_json::Value;

use super::Result;

/// Things of one kind that are alike in one way.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Alike<'a> {
    pub(crate) kind: &'a str,
    pub(crate) way: &'a str,
    pub(crate) by: &'a str,
}

impl Alike<'_> {
    fn keep(&self, conn: &Connection, id: &str, step: &str) -> Result<()> {
        _uncertainty_alike::factory()
            .row(format!("{id}/{step}/{}/{}", self.way, self.by))
            .id(id)
            .step(step)
            .kind(self.kind)
            .way(self.way)
            .alike(self.by)
            .insert(conn)?;
        Ok(())
    }

    /// A prediction of `about` by `by`, due now; its id.
    pub(crate) fn predicted(&self, conn: &Connection, about: &Value, by: &str) -> Result<String> {
        self.predicted_due(conn, about, by, now().as_millisecond())
    }

    /// As `predicted`, its answer due at `due`.
    pub(crate) fn predicted_due(
        &self,
        conn: &Connection,
        about: &Value,
        by: &str,
        due: i64,
    ) -> Result<String> {
        self.claimed(conn, about, (by, due), (&Value::Bool(true), None))
    }

    /// As `predicted_due`, saying `says`, and how sure when it is given.
    pub(crate) fn claimed(
        &self,
        conn: &Connection,
        about: &Value,
        (by, due): (&str, i64),
        (says, sure): (&Value, Option<f64>),
    ) -> Result<String> {
        let (id, at) = (new_id().to_string(), now().as_millisecond());
        let row = _uncertainty_predicted::factory()
            .row(format!("{id}/0"))
            .id(id.as_str())
            .kind(self.kind)
            .weight(1)
            .about(about.to_string())
            .says(says.to_string())
            .by_whom(by)
            .at(at)
            .due(due)
            .settles("whether it opened")
            .looks("whoever stands there");
        match sure {
            Some(sure) => row.sure(sure),
            None => row,
        }
        .insert(conn)?;
        self.keep(conn, &id, &id)?;
        Ok(id)
    }

    /// What `source` saw at `at` of the prediction `of`, or of `about` alone.
    pub(crate) fn seen(
        &self,
        conn: &Connection,
        (about, of): (&Value, Option<&str>),
        happened: &Value,
        (source, at): (&str, i64),
    ) -> Result<()> {
        self.told(conn, (about, of, None), happened, (source, at))
    }

    /// As `seen`, under the name `name` when it stands alone.
    pub(crate) fn told(
        &self,
        conn: &Connection,
        (about, of, name): (&Value, Option<&str>, Option<&str>),
        happened: &Value,
        (source, at): (&str, i64),
    ) -> Result<()> {
        let step = new_id().to_string();
        let id = match (of, name) {
            (Some(of), _) => format!("{of}|{source}|{happened}"),
            (None, Some(name)) => format!("{source}|{name}"),
            (None, None) => step.clone(),
        };
        let row = _uncertainty_seen::factory()
            .row(format!("{id}/{step}/0"))
            .id(id.as_str())
            .step(step.as_str())
            .kind(self.kind)
            .weight(1)
            .about(about.to_string())
            .happened(happened.to_string())
            .source(source)
            .at(at);
        if let Some(of) = of {
            row.predicted(of).insert(conn)?;
        } else {
            row.insert(conn)?;
            self.keep(conn, &id, &step)?;
        }
        Ok(())
    }
}
