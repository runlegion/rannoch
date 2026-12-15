# Generated from FR-RANNOCH-148 (revision 8). Do not hand-edit.
Feature: An app reads by asking a query and waiting for the answer

  @module-rannoch-core @criterion-01a26d0a-29e1-7507-bd1c-a2596a177eeb
  Scenario: An app reads by asking and waiting
    Given an app with a query processor
    When the app asks it a question and waits
    Then the app gets the answer
    And the record of events is unchanged
