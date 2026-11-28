# Generated from FR-RANNOCH-132 (revision 6). Do not hand-edit.
Feature: Events move through lanes: the inbox stamps, the broker makes each lane durable in batches, and each lane has its own cursor

  @module-rannoch-core @criterion-01a2213c-d71c-7f33-8a94-5eb888c8b826
  Scenario: Each event goes to its lane, and run_at events to the scheduled lane
    Given a settings file whose lane table lists ty 12 in lane 'items', a ty 30 that no lane lists, and a ty 12 event with a run_at an hour away
    When events of ty 12 and 30 and the scheduled event are sent, and the clock advances an hour
    Then the ty 12 event is in lane 'items', the ty 30 event in the default lane, and the scheduled event in the scheduled lane, run only once its run_at comes and after the other lanes' due events

  @module-rannoch-core @criterion-01a2213c-d71c-7f33-8a94-5eeece98fdb2
  Scenario: A lane's cursor does not wait on another lane
    Given lane 'big' holding a run that does not finish and lane 'small' with 12,000 events behind it
    When the dispatchers run
    Then every 'small' event is dispatched while the 'big' run is still going

  @module-rannoch-core @criterion-01a2214e-8662-7f93-aff9-aab7cdb5f352
  Scenario: A lane reads in bounded chunks
    Given a lane with a 1 MB memory limit and 50 MB of its events waiting in _events
    When its dispatcher runs
    Then it never holds more than 1 MB of read events, and every event is dispatched

  @module-rannoch-core @criterion-01a2213c-d71c-7f33-8a94-5f0bd7caa3a9
  Scenario: The report is a tree of what is in flight
    Given a root event whose flow has sent two more events, one running and one waiting
    When a report event is sent
    Then its answer gives each lane's cursor, checkpoint and counts, and the three events as a tree under the root by source id, each with its lane, status and run time, without reading _events
