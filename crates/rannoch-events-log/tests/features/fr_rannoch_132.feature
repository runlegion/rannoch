# Generated from FR-RANNOCH-132 (revision 6). Do not hand-edit.
Feature: Events move through lanes: the inbox stamps, the broker makes each lane durable in batches, and each lane has its own cursor

  @module-rannoch-core @criterion-01a2214e-8662-7f93-aff9-aac41f1f2677
  Scenario: A private lane keeps nothing in the log and trims behind itself
    Given a lane 'private' with the events log off and trim on, and a lane 'open' with the log on
    When events run in both lanes
    Then only 'open' events are in the log file, and 'private' events are gone from _events once their rows are durable
