//! The report: the lanes' own state, kept by their dispatchers as they read, start and finish
//! events, and answered from it alone, never from a table.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use serde::Serialize;
use tokio::time::Instant;
use uuid::Uuid;

use crate::Row;

/// Every lane's state, by the lane's place among the lanes, and the events in flight.
#[derive(Debug, Default)]
pub(crate) struct Board(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    lanes: Vec<Lane>,
    /// The events the lanes have read and not finished, in id order.
    flights: BTreeMap<Uuid, Flight>,
}

#[derive(Debug)]
struct Lane {
    name: String,
    cursor: String,
    /// The lane's last checkpoint, once one is written.
    checkpoint: Option<Uuid>,
    /// The runs the lane has finished since the queue started.
    finished: u64,
}

#[derive(Debug)]
struct Flight {
    source: Option<Uuid>,
    ty: u16,
    lane: usize,
    /// When its run started; `None` while it waits.
    started: Option<Instant>,
}

/// The report's answer: each lane, and the events in flight as a tree by source id.
#[derive(Debug, Serialize)]
struct Answer<'a> {
    lanes: Vec<LaneAnswer<'a>>,
    events: Vec<Node<'a>>,
}

#[derive(Debug, Serialize)]
struct LaneAnswer<'a> {
    lane: &'a str,
    cursor: &'a str,
    checkpoint: Option<String>,
    counts: Counts,
}

#[derive(Debug, Default, Serialize)]
struct Counts {
    waiting: u64,
    running: u64,
    finished: u64,
}

/// An event in flight, with the events in flight whose source it is.
#[derive(Debug, Serialize)]
struct Node<'a> {
    id: String,
    ty: u16,
    lane: &'a str,
    status: &'static str,
    run_ms: u128,
    events: Vec<Node<'a>>,
}

impl Board {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds the lane `name`, its cursor before the first event; its place among the lanes.
    pub(crate) fn lane(&self, name: &str, cursor: &str) -> usize {
        let mut state = self.state();
        state.lanes.push(Lane {
            name: name.to_owned(),
            cursor: cursor.to_owned(),
            checkpoint: None,
            finished: 0,
        });
        state.lanes.len() - 1
    }

    /// Lane `lane` read `rows`, up to `cursor`: each waits.
    pub(crate) fn read<'a>(&self, lane: usize, cursor: &str, rows: impl Iterator<Item = &'a Row>) {
        let mut state = self.state();
        if let Some(at) = state.lanes.get_mut(lane) {
            cursor.clone_into(&mut at.cursor);
        }
        for row in rows {
            let flight = Flight {
                source: row.source,
                ty: row.ty,
                lane,
                started: None,
            };
            state.flights.insert(row.id, flight);
        }
    }

    /// The run of `id` started now.
    pub(crate) fn start(&self, id: Uuid) {
        if let Some(flight) = self.state().flights.get_mut(&id) {
            flight.started = Some(rannoch_core::clock::elapsed());
        }
    }

    /// `id` is no longer in flight: done with before it ran, or, when `ran`, its run finished.
    pub(crate) fn done(&self, id: Uuid, ran: bool) {
        let mut state = self.state();
        let Some(flight) = state.flights.remove(&id) else {
            return;
        };
        if let (true, Some(lane)) = (ran, state.lanes.get_mut(flight.lane)) {
            lane.finished += 1;
        }
    }

    /// The report, as JSON: per lane its cursor, last checkpoint and counts, and the events in
    /// flight as a tree under their sources, each with its lane, status and run time.
    pub(crate) fn answer(&self) -> String {
        let state = self.state();
        let now = rannoch_core::clock::elapsed();
        let mut counts: Vec<Counts> = state.lanes.iter().map(|_| Counts::default()).collect();
        for flight in state.flights.values() {
            if let Some(at) = counts.get_mut(flight.lane) {
                match flight.started {
                    Some(_) => at.running += 1,
                    None => at.waiting += 1,
                }
            }
        }
        let lanes = state.lanes.iter().zip(counts).map(|(lane, mut counts)| {
            counts.finished = lane.finished;
            LaneAnswer {
                lane: &lane.name,
                cursor: &lane.cursor,
                checkpoint: lane.checkpoint.map(|id| id.to_string()),
                counts,
            }
        });
        // Each event in flight under its source when that is in flight too, else at the top.
        let mut under: BTreeMap<Option<Uuid>, Vec<Uuid>> = BTreeMap::new();
        for (id, flight) in &state.flights {
            let source = flight.source.filter(|s| state.flights.contains_key(s));
            under.entry(source).or_default().push(*id);
        }
        let events = node_list(&state, &under, None, now);
        let answer = Answer {
            lanes: lanes.collect(),
            events,
        };
        serde_json::to_string(&answer).unwrap_or_default()
    }
}

/// The events in flight under `source`, or at the top for `None`, each with the tree of events
/// in flight below it.
fn node_list<'a>(
    state: &'a State,
    under: &BTreeMap<Option<Uuid>, Vec<Uuid>>,
    source: Option<Uuid>,
    now: Instant,
) -> Vec<Node<'a>> {
    let ids = under.get(&source).map_or(&[][..], Vec::as_slice);
    let nodes = ids
        .iter()
        .filter_map(|id| Some((*id, state.flights.get(id)?)));
    nodes
        .map(|(id, flight)| Node {
            id: id.to_string(),
            ty: flight.ty,
            lane: state.lanes.get(flight.lane).map_or("", |l| &l.name),
            status: if flight.started.is_some() {
                "running"
            } else {
                "waiting"
            },
            run_ms: flight
                .started
                .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
                .as_millis(),
            events: node_list(state, under, Some(id), now),
        })
        .collect()
}
