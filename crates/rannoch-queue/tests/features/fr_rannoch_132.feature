# Generated from FR-RANNOCH-132 (revision 6). Do not hand-edit.
Feature: Events move through lanes: the inbox stamps, the broker makes each lane durable in batches, and each lane has its own cursor

  @module-rannoch-core @criterion-01a2213c-d71c-7f33-8a94-5eb888c8b826
  Scenario: Each event goes to its lane, and run_at events to the scheduled lane
    Given a settings file whose lane table lists ty 12 in lane 'items', a ty 30 that no lane lists, and a ty 12 event with a run_at an hour away
    When events of ty 12 and 30 and the scheduled event are sent, and the clock advances an hour
    Then the ty 12 event is in lane 'items', the ty 30 event in the default lane, and the scheduled event in the scheduled lane, run only once its run_at comes and after the other lanes' due events

  @module-rannoch-core @criterion-01a2213c-d71c-7f33-8a94-5eeece98fdb2
  Scenario: A lane's cursor does not wait on another lane
    Given lane 'big' holding a run that does not finish and lane 'small' with 12 events behind it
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
    Then its answer gives each lane's cursor and counts, and the three events as a tree under the root by source id, each with its lane, status and run time, without reading _events

  @module-rannoch-core @criterion-01a2214e-8662-7f93-aff9-aae6ae6e7fab
  Scenario: The 1 is sent when the event is read
    Given a lane holding three events
    When its dispatcher reads the first to process it
    Then only the first has a 1, and the others have none until each is read

  @module-rannoch-core @criterion-01a2213c-d71c-7f33-8a94-5ef49deb402f
  Scenario: A restart resumes each lane from its last read
    Given a store with events each lane has read and events it has not
    When rannoch opens again
    Then each lane's cursor resumes from its last read, and no hunt runs

  # Hand-written for FR-RANNOCH-129's criteria (#194).

  @module-rannoch-queue @criterion-01a21e2b-b8d8-7660-9d83-1dd1af0972c2
  Scenario: The queue only adds rows to _events
    Given a store that notes each change to a row of _events or removal of one
    When the queue runs an event that succeeds, one that fails until its chain is dead, and one with no flow
    Then the queue has added rows, and changed and deleted none

  @module-rannoch-queue @criterion-01a21e2b-b8d8-7660-9d83-1dfefdd28a6c
  Scenario: Each retry comes due later than the one before it
    Given a flow that fails every time, in a lane whose batches, and so each failed attempt's -1, land well after the attempt's retry comes due
    When an event is sent and its attempts fail
    Then each retry is a new event, and each retry's run_at is later than the one before it

  @module-rannoch-queue @criterion-01a21e2b-b8d8-7660-9d83-1e0a7441b2d2
  Scenario: Every -1 carries its reason
    Given a flow that fails every time, a flow that panics, and a ty with no flow
    When an event of each is sent, and the failing one's chain runs out of attempts
    Then the dead letter is a -1, and every -1 carries its reason

  @module-rannoch-queue @criterion-01a21e2b-b8d8-7660-9d83-1e16e2ee5fef
  Scenario: Every event has the event that added it as its source
    Given a flow that succeeds, a flow that fails every time, and a ty with no flow
    When an event of each is sent and the queue has done with them
    Then every event but the three sent has a source, the event that added it
    And each event the queue added itself has its own: each 1 the event it read, the -1 the event with no flow, and the retry the attempt that failed before it

  # Hand-written for #231.

  @module-rannoch-queue @criterion-231-c1
  Scenario: A lane starts its held events in id order
    Given a lane whose dispatcher has read several events
    When it starts them
    Then their 1s are sent in id order

  @module-rannoch-queue @criterion-231-c2
  Scenario: The scheduled lane starts the first held event that is due
    Given the scheduled lane holds an event not yet due before one that is due
    When it starts its next event
    Then the 1 it sends is for the one that is due
