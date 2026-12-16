# Generated from FR-RANNOCH-153 (revision 9). Do not hand-edit.
Feature: A lane runs its events one at a time, in order, from where it left off

  @module-rannoch-queue @criterion-01a26dfa-fb9e-7ee3-9ba1-68315658b4e2
  Scenario: A lane runs its events in order, one at a time
    Given a lane with one worker and a hundred events sent to it
    When the queue runs
    Then the events run in id order
    And each event's 1 is sent after the result of the event before it

  @module-rannoch-queue @criterion-01a26dfa-fba0-76ee-ab4b-162fe3cc4c23
  Scenario: A slow lane does not hold up another
    Given a step on one lane that does not finish
    And fifty events sent to another lane
    When the queue runs
    Then all fifty finish

  @module-rannoch-queue @criterion-01a26dfa-fba2-77b4-a302-bd8c75f08638
  Scenario: A lane for long work runs several at once
    Given a lane with four workers and a step that takes a long time
    When eight events are sent to it
    Then four run at once
    And their 1s are sent in id order

  @module-rannoch-queue @criterion-01a26dfa-fba4-7750-8a5d-329a10966edc
  Scenario: A lane goes on from where it was
    Given a lane that has finished sixty of a hundred events and is stopped
    When the queue starts again
    Then the other forty run in id order
    And none of the sixty runs again

  @module-rannoch-queue @criterion-01a26dfa-fba6-73f1-98c9-8b7472e74a3f
  Scenario: An event caught in flight runs again
    Given the queue stopped while an event had its 1 and no 2 or -1
    When the queue starts again
    Then that event runs once more
    And the events after it run in id order

  @module-rannoch-queue @criterion-01a26dfa-fba9-70a8-a077-4b480b9d45c6
  Scenario: A scheduled event waits for its time
    Given an event sent with a run_at an hour away
    When less than an hour has passed
    Then it has not run
    And once the hour has passed, it runs

  @module-rannoch-queue @criterion-01a26dfa-fbab-7826-b8d7-4d56bd7c4189
  Scenario: The record's size does not slow a lane
    Given a record of ten thousand finished events and one of a hundred thousand
    When a lane that has started reads its next event on each
    Then neither takes more than twice the store's steps on the larger record

  @module-rannoch-queue @criterion-01a27c40-8f11-7b40-a699-22de5ae820cf
  Scenario: A lane picks up a batch
    Given a lane with one worker and a batch of eight, and twenty events sent to it
    When the queue runs
    Then the lane reads its events eight at a time
    And the events run in id order
    And each event's 1 is sent after the result of the event before it

  @module-rannoch-queue @criterion-01a27c40-8f11-7b40-a699-22de5ae820cf
  Scenario: A lane stopped with events picked up
    Given a lane with a batch of eight that is stopped after it has run three of them
    When the queue starts again
    Then the other five run once each, in id order
    And none of the three runs again
