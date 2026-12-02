# Generated from FR-RANNOCH-134 (revision 13). Do not hand-edit.
Feature: A lane can carry queries: a flow run with no event, whose values return to its caller

  @module-rannoch-core @criterion-01a233e0-3495-7a23-97bf-5795ef78b0d1
  Scenario: The default and the scheduled lane always carry events
    Given settings that mark the default lane as carrying no events, and settings that mark the scheduled lane so
    When rannoch opens with each
    Then each open fails with Config
