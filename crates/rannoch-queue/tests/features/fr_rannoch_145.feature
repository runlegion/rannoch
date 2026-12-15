# Generated from FR-RANNOCH-145 (revision 8). Do not hand-edit.
Feature: A builder wires processors into a flow, and an event runs through it

  @module-rannoch-queue @criterion-01a26d20-89e0-74eb-bc99-84f9e72ed251
  Scenario: Data passes down a flow from step to step
    Given a flow of several steps
    When the app sends an event for the first step
    Then each step is given what the step before it made
    And the app can read the last step's result when the run ends

  @module-rannoch-queue @criterion-01a26d20-89e0-74eb-bc99-84fabcc4796d
  Scenario: The record is the replay
    Given a run of a flow that has ended
    When someone reads the record of events from the last step back to the first
    Then they find every step that ran, in order, with what each was given
