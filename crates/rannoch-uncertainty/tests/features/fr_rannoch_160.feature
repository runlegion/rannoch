# Generated from FR-RANNOCH-160 (revision 8). Do not hand-edit.
Feature: What nobody has looked at is shown, even when the witness has died

  @module-rannoch-uncertainty @criterion-01a2c35d-4d50-7bea-9e48-8d1e3499be45
  Scenario: The checks died in the night
    Given an app whose agent predicts, and whose witness died in the night with 5,000 predictions of one kind waiting, and one of another
    When somebody asks in the morning what is overdue
    Then they are given the one, and the longest overdue of the 5,000, and told how many more there are
    And each says what was claimed and how sure, by whom, about what, what would settle it, who should have looked, and when it was due
    And one that is not due until tomorrow is not among them
    When they look at the one, and tell the app what they saw
    Then it is no longer overdue, and the next agent to ask is told how it went
    And when the agent that predicted says of another that it surely came true, that one is still overdue
