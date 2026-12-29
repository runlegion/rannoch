# Generated from FR-RANNOCH-159 (revision 11). Do not hand-edit.
Feature: What was taken back says nothing, and two machines come to the same answer

  @module-rannoch-uncertainty @criterion-01a2c35d-4c80-7842-b015-9882079c95ec
  Scenario: One heard, the other did not
    Given two machines that both know of a prediction, now overdue on both
    And that the first hears that it worked, while the second hears nothing
    And that both hear of another act that failed, the second an hour after the first
    When what each has kept is brought to the other, in either order
    Then both say that the first act worked, that the second failed once, and when it was seen to
    And neither says that anything is overdue
    And bringing them together again changes nothing
    And each still says since when it has itself been watching

  @module-rannoch-uncertainty @criterion-01a2c35d-4c80-7f2a-969a-0e16ad084abf
  Scenario: It was told, and then taken back
    Given a failure told of by two events, and a success told of by one, each after a prediction that is past its time
    When the flow of one of the two fails for good, and so does the flow that told of the success
    Then the failure still counts, once, with the time and the words of the telling that stands
    And the success is gone: its prediction waits to be seen again, and is overdue
    And what the predictions are worth is judged without it
    When the flow that predicted the failure is itself taken back
    Then the failure still counts, since it happened, and nobody's prediction is judged by it, and nothing about it is waiting to be seen

  @module-rannoch-uncertainty @criterion-01a2c35d-4c80-7adb-a4db-3b1dd25376d7
  Scenario: The witness falls over
    Given an act that is done, and a witness of it sent as an event of its own
    When the witness fails for good
    Then the act stands, and its prediction is still waiting to be seen
