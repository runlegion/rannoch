# Generated from FR-RANNOCH-147 (revision 13). Do not hand-edit.
Feature: A flow that fails is retried cleanly, or taken back

  @module-rannoch-queue @criterion-01a26d20-8a39-72e1-8ddf-bd59882a297a
  Scenario: A step that stumbles is run again cleanly
    Given a flow whose step adds to the app's knowledge and fails the first time it runs
    When the app sends an event and the step's retry works
    Then the app's knowledge holds what the step adds once, not twice
    And the flow goes on to the step that follows

  @module-rannoch-queue @criterion-01a26d20-8a39-72e1-8ddf-bd5af3d9531d
  Scenario: A flow that cannot finish is taken back
    Given a flow of several steps that each add to the app's knowledge, whose last step never works
    When the app sends an event and the last step has used all its attempts
    Then nothing follows the last step
    And the app's knowledge holds nothing the run added

  @module-rannoch-queue @criterion-01a26d20-8a39-72e1-8ddf-bd5beadf3620
  Scenario: A taken-back flow is in the record
    Given a flow that could not finish and was taken back
    When someone reads the record of events
    Then they find, for every step that ran, that it was taken back, the last step first

  @module-rannoch-queue @criterion-01a26d20-8a39-72e1-8ddf-bd5cdec3ab24
  Scenario: A failed taking back is one and done
    Given a flow being taken back, one of whose steps cannot be taken back
    When that step's taking back fails
    Then it is not tried again
    And an error is logged
