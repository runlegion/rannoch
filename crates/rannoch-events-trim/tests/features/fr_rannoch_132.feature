# Generated from FR-RANNOCH-132 (revision 6). Do not hand-edit.
Feature: Events move through lanes: the inbox stamps, the broker makes each lane durable in batches, and each lane has its own cursor

  @module-rannoch-core @criterion-01a2214e-8662-7f93-aff9-aac41f1f2677
  Scenario: A private lane keeps nothing in the log and trims behind itself
    Given a lane 'private' with the events log off and trim on, and a lane 'open' with the log on
    When events run in both lanes
    Then only 'open' events are in the log file, and 'private' events are gone from _events once their rows are durable

  # Hand-written for #232.

  @module-rannoch-events-trim @criterion-232-c1
  Scenario: Trim finds an event's 2 by the event, not by reading every 2
    Given the query that trims one event and the query that trims by age
    When SQLite plans each against rannoch's schema
    Then in each plan the status rows, alias s, are read with SEARCH s USING INDEX _events_source (source=?)
    And no step of either plan reads s through _events_status_id

  @module-rannoch-events-trim @criterion-232-c2
  Scenario: Trim deletes only an event that has a 2, with its status rows
    Given an event with a 2 and an event with only a 1, both in a trimmed lane
    When their batch commits
    Then the first and its status rows are gone and the second is untouched
