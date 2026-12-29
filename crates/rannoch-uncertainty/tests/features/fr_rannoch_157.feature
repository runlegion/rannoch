# Generated from FR-RANNOCH-157 (revision 12). Do not hand-edit.
Feature: An app says what it expects, and a witness says what happened

  @module-rannoch-uncertainty @criterion-01a2c35d-4af5-7eb9-89db-53ea94063719
  Scenario: What one agent learned, the next one knows
    Given an app whose agents open places, and an agent about to try layer 2 on a place nobody has been to
    When the agent says it is 0.9 sure that layer 2 will open it, in a step that fails once and runs again, and tries
    And the place does not open, and the place itself tells the app so, a minute later and in an event of its own
    And another agent is about to try the same place
    Then that agent is told that layer 2 was tried there once and failed, when, and who saw it
    And the app can see that a claim of 0.9 did not come true
    And when the first agent now says that it did open after all, its word is shown as its own, and nothing else changes

  @module-rannoch-uncertainty @criterion-01a2c35d-4af5-7d21-a597-bd4f801b7fad
  Scenario: Sean says never do that
    Given an agent that asked Sean something through the dialog, and predicted nothing
    When Sean says that it went badly, and two events carry the same words to the app
    And another agent is about to ask through the dialog
    Then it is told that this failed once, in what way, and that Sean said so
    And nobody's predictions are judged any better or worse for it

  @module-rannoch-uncertainty @criterion-01a2c35d-4af5-7706-bea3-d626081e4141
  Scenario: A witness that likes long answers
    Given an app that judges its answers by their length, and that knows of a long answer that was wrong
    When the app starts
    Then it is told that this witness cannot say no, and which kind it belongs to
    And no flow of the app can predict that kind of thing
    When it is given a witness that can say no, but a number that something else already has
    Then it is told so, and still no flow can predict that kind of thing

  @module-rannoch-uncertainty @criterion-01a2c35d-4af5-7bd6-8e32-166c4f73f2cb
  Scenario: Nobody will ever know
    Given a flow that predicts and then acts, about something that can never be seen
    When an event runs through the flow
    Then the act is done, and nothing is retried or taken back
    And nothing about it is ever listed as overdue
    And whoever asks about it is told that it can never be seen
