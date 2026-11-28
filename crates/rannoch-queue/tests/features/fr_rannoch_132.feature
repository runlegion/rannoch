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

  @module-rannoch-core @criterion-01a2213c-d71c-7f33-8a94-5ef49deb402f
  Scenario: A restart resumes each lane from its checkpoint
    Given a store whose lanes have checkpoints and events after them, some finished and some not
    When rannoch opens again
    Then each lane's cursor starts at its checkpoint and dispatches every event after it again, and no hunt runs

  @module-rannoch-core @criterion-01a2214e-8662-7f93-aff9-aab7cdb5f352
  Scenario: A lane reads in bounded chunks
    Given a lane with a 1 MB memory limit and 50 MB of its events waiting in _events
    When its dispatcher runs
    Then it never holds more than 1 MB of read events, and every event is dispatched
