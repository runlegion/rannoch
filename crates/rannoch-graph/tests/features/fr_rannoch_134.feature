# Generated from FR-RANNOCH-134 (revision 13). Do not hand-edit.
Feature: A lane can carry queries: a flow run with no event, whose values return to its caller

  @module-rannoch-graph @criterion-01a2324e-cd48-7622-8310-6003fb248cbd
  Scenario: A read gives the same result on either kind of lane, and they share what is warm
    Given an app whose tables hold rows, with the same walk as a flow on a lane that carries events and as a flow on a lane that carries none
    When the app reads one node by an event and by a query
    Then both give the same walk
    And when a row is then written to the table outside the append, a second read of that node by either still gives the first walk
