# Generated from FR-RANNOCH-145 (revision 8). Do not hand-edit.
Feature: A builder wires processors into a flow, and an event runs through it

  @module-rannoch-flow @criterion-01a26d20-89e0-74eb-bc99-84f6c77a1a78
  Scenario: A builder wires a flow in a file
    Given an app builder who has written a flow file that wires three of the app's processors one after another
    When the app starts and sends an event for the first
    Then the three processors run in the order the file gives, and the run ends after the third

  @module-rannoch-flow @criterion-01a26d20-89e0-74eb-bc99-84f745f3a290
  Scenario: A flow chooses its way by a step's result
    Given a flow file in which a checking step is followed by one processor when its result says ok and by another otherwise
    When the app sends one event the check accepts and one it does not
    Then the accepted one goes on to the first processor and the other one to the second

  @module-rannoch-flow @criterion-01a26d20-89e0-74eb-bc99-84f85bb0db3d
  Scenario: A builder rewires a flow without a build
    Given a running app whose flow file sends a step's result to one processor
    When the builder edits the file to send it to another of the app's processors, and restarts the app without building it
    Then the next event's run follows the edited file
