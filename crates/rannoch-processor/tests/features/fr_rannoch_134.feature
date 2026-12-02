# Generated from FR-RANNOCH-134 (revision 13). Do not hand-edit.
Feature: A lane can carry queries: a flow run with no event, whose values return to its caller

  @module-rannoch-processor @criterion-01a2324e-cd48-7622-8310-5fcdc8646902
  Scenario: A query runs its flow and its caller gets the flow's values
    Given settings that list a ty in a lane that carries no events, and a flow for that ty whose step adds two numbers
    When the app asks a query of that ty with two numbers
    Then the caller gets the flow's values: the two numbers and their sum

  @module-rannoch-processor @criterion-01a2324e-cd48-7622-8310-5fd283b44371
  Scenario: A query is no row in _events, and an event its flow sends is an ordinary event
    Given a flow, on a lane that carries no events, whose step sends an event of another ty that has a flow
    When the app asks a query of the first ty
    Then _events holds no row of the query's ty
    And the event its flow sent has a 1 and a 2

  @module-rannoch-processor @criterion-01a2327f-1e5c-75a1-9dc7-16fcde247036
  Scenario: A query whose flow stores has its rows in the store when it returns
    Given a flow, on a lane that carries no events, whose step stores a row, and another whose step stores a row its table refuses
    When the app asks a query of each
    Then the first caller gets the flow's values and the row is in the store when it has them
    And the second query fails and its table holds no row
    And _events holds no row for either query

  @module-rannoch-processor @criterion-01a2324e-cd48-7622-8310-5ff9de02d8f6
  Scenario: A slow query holds up no other
    Given a lane that carries no events with a flow whose step waits a minute and a flow whose step does not wait
    When the app asks several queries of the first and then one of the second, and no time passes
    Then the second's caller has its answer and none of the first's has
    And when a minute passes every one of the first's callers has its answer

  @module-rannoch-processor @criterion-01a2332f-8808-75d2-a256-2db23a375818
  Scenario: Shutdown takes no new query and lets a running one finish
    Given a query whose flow stores a row, sends an event and is still running
    When shutdown begins
    Then a new query is refused
    And the running query's caller gets its values, its row is in the store and its event is in _events
    And shutdown returns only after that
