# Generated from FR-RANNOCH-127 (revision 11). Do not hand-edit.
Feature: Warm neighbourhoods are core to rannoch-graph

  @module-rannoch-graph @criterion-01a22c7a-85b6-79a1-a1cd-17765e220d2d
  Scenario: Every walk is warm
    Given an app whose tables hold rows, with no hood warm
    When the app walks a node
    Then the walk is kept as a hood without the app asking for one

  @module-rannoch-graph @criterion-01a22c7a-85b6-79a1-a1cd-178c5112d72c
  Scenario: A walk from inside a warm hood reads the hood
    Given a hood warm from a walk of a node to three hops
    When a row is written to one of its tables outside the append, and the app then walks a node the hood holds at one hop, over the same relations, to two hops
    Then the walk gives what that node reached before the row was written

  @module-rannoch-graph @criterion-01a22c7a-85b6-79a1-a1cd-17946c243340
  Scenario: An idle hood is released
    Given a warm hood, a decay time of 30 seconds, and a row then written to its table outside the append
    When 31 seconds pass with no walk of it, and the app walks its node again
    Then the walk holds the row written outside the append

  @module-rannoch-graph @criterion-01a22c7a-85b6-79a1-a1cd-17af6dda9e68
  Scenario: Each walk of a hood resets its decay
    Given a warm hood, a decay time of 30 seconds, and a row then written to its table outside the append
    When the app walks its node after 29 seconds, and again after 29 more
    Then neither walk holds the row written outside the append

  @module-rannoch-graph @criterion-01a2324e-cd96-7632-b600-e54f2802cc94
  Scenario: A committed row that touches a warm hood is folded in
    Given a warm hood
    When an event's flow stores a row from a node inside the hood, and a query's flow stores another
    Then the next walk of the hood's node holds both far nodes, and equals a walk made with no hood warm

  @module-rannoch-graph @criterion-01a2324e-cd96-7632-b600-e55ca5c27566
  Scenario: A row that touches no hood changes none
    Given a warm hood, and a row then written to its table outside the append
    When an event's flow stores a row from a node the hood does not hold
    Then the next walk of the hood's node gives what it gave before both rows

  @module-rannoch-graph @criterion-01a2324e-cd96-7632-b600-e56c6ec79b26
  Scenario: Readers of a warm hood do not wait on each other
    Given a warm hood, and a walk of it by one caller that has not returned
    When a second caller walks it
    Then the second caller has its answer before the first returns

  @module-rannoch-graph @criterion-01a23350-de27-7803-a387-e09b9125f0e1
  Scenario: The first walk reads the store and later ones do not
    Given an app whose tables hold rows, with no hood warm
    When the app walks a node, a row is then written to the table outside the append, and the app walks the node again with the same relations
    Then the second walk equals the first

  @module-rannoch-graph @criterion-01a23350-de27-7803-a387-e0ab9d514286
  Scenario: The decay time comes from the settings file
    Given settings whose rannoch-graph section gives a decay time of 5 seconds, and settings that give none
    When a hood is warmed under each and left unwalked
    Then the first is released after 5 seconds and the second after 30
