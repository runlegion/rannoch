# Generated from FR-RANNOCH-154 (revision 4). Do not hand-edit.
Feature: A warm hood is kept current from what processors write

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a6d344e2f4a1
  Scenario: Every walk is warm
    Given an app whose tables hold rows, with no hood warm
    When the app walks a node
    Then the walk is kept as a hood without the app asking for one

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a6e46b7dfe7c
  Scenario: A walk from inside a warm hood reads the hood
    Given a hood warm from a walk of a node to three hops
    When the ontology writes a row to one of its tables and does not report it, and the app then walks a node the hood holds at one hop, over the same relations, to two hops
    Then the walk gives what that node reached before the row was written

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a6fb8eebb870
  Scenario: An idle hood is released
    Given a warm hood, a decay time of 30 seconds, and a row then written to its table and not reported
    When 31 seconds pass with no walk of it, and the app walks its node again
    Then the walk holds the row that was not reported

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a704496fcfa9
  Scenario: Each walk of a hood resets its decay
    Given a warm hood, a decay time of 30 seconds, and a row then written to its table and not reported
    When the app walks its node after 29 seconds, and again after 29 more
    Then neither walk holds the row that was not reported

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a715dd8f16ca
  Scenario: A processor's write that touches a warm hood is folded in
    Given a warm hood
    When one step's up writes a link from a node inside the hood, another step's down takes back a link inside it, and a third step's up writes a link and then fails
    Then after each of the three, the next walk of the hood's node equals a walk made with no hood warm

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a72c0895ab43
  Scenario: A write that touches no hood changes none
    Given a warm hood, and a row then written to its table and not reported
    When a step's up writes, and reports, a row from a node the hood does not hold
    Then the next walk of the hood's node gives what it gave before both rows

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a731ea4dd0f0
  Scenario: Readers of a warm hood do not wait on each other
    Given a warm hood, and a walk of it by one caller that has not returned
    When a second caller walks it
    Then the second caller has its answer before the first returns

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a7498d553157
  Scenario: The first walk reads the store and later ones do not
    Given an app whose tables hold rows, with no hood warm
    When the app walks a node, a row is then written to the table and not reported, and the app walks the node again with the same relations
    Then the second walk equals the first

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a7525ca3392a
  Scenario: The decay time comes from the settings file
    Given settings whose rannoch-graph section gives a decay time of 5 seconds, and settings that give none
    When a hood is warmed under each and left unwalked
    Then the first is released after 5 seconds and the second after 30

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a76c45de45c2
  Scenario: A step's result is never ahead of the hood
    Given a warm hood and a step whose up writes a link from a node inside it
    When a reader walks the hood's node at the moment the step's 2 is in the record, and in a second case its -1
    Then the walk holds the step's link

  @module-rannoch-graph @criterion-01a276bc-bf04-70a0-bca4-a715dd8f16ca
  Scenario: What a run wrote before it panicked is folded in
    Given a warm hood
    When one step's up writes a link from a node inside the hood and then panics, and another step's down takes back a link inside it and then panics
    Then after each of the two, the next walk of the hood's node equals a walk made with no hood warm
    And each panic has the queue's -1 and no retry
