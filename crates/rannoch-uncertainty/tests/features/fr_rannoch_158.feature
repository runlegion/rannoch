# Generated from FR-RANNOCH-158 (revision 11). Do not hand-edit.
Feature: An app asks whether it has been here before, and how it went

  @module-rannoch-uncertainty @criterion-01a2c35d-4bb2-70ed-8395-eb68c12d54c5
  Scenario: Going back to a place
    Given an app with a flow that asks have we been here, goes one way for places it knows and another for new ones, and then tries a layer
    When it goes to a new place whose lock is opened by layer 3
    Then it is told that it was never here and that nothing has been tried, and it tries layers until layer 3 opens it
    When it goes back, then it takes the way for places it knows, is told that layers 1 and 2 failed and layer 3 worked, and opens it first time
    When it goes to another new place, then it takes the way for new places, though layer 3 is known to have worked elsewhere
    When the first place has its lock changed and the app is told of it
    Then all that was seen there is given as from before the change, no rate is given for now, and the app finds its way in again
    And when the old lock is put back, what was known of it is there again

  @module-rannoch-uncertainty @criterion-01a2c35d-4bb2-7060-9dd2-a903e0c79582
  Scenario: Reading what happened before deciding
    Given an act done many times: it worked on three nights, failed twelve times on one bad night, failed once in a way no other did, was seen to work by one log and to fail by another, was told of twice under one name with different endings, once could not be told by whoever looked, and twice nobody looked
    And a rule of Sean's that stands for it
    When somebody about to do it again asks, and waits for the answer
    Then they are told how often it works, with the bad night weighing as one voice, and how far the two that nobody saw could move that
    And they are given every failure, the odd one among them, with what was so at the time
    And the two logs that disagree are shown side by side, and so are the two endings told under one name, and none of them is in a count
    And they are told that once somebody looked and could not tell
    And they are told since when this app has been watching, which a night told of from before that has not moved
    And they are pointed to Sean's rule, which is in no count
    And they are told which acts nobody has tried here, and not which to choose
    And asking has added no event
    And when a flow asks the same thing, it is told the same, with its lists cut short, the odd failure still there, and how many were left out

  @module-rannoch-uncertainty @criterion-01a2c35d-4bb3-7e8e-a38e-edee5a01ede2
  Scenario: Two ways of being alike that cross
    Given an agent about to say what a field of the game means, because two values are equal
    And that reading this field from a log worked, and that going by equal values failed for this field and for another
    When it asks how that went before
    Then by the field it is told that a log worked here and equal values did not
    And by the grounds it is told that equal values have failed twice, and where
    And no number adds the two together

  @module-rannoch-uncertainty @criterion-01a2c35d-4bb3-7a0b-80af-d54bc21b094f
  Scenario: The app grew a field
    Given an app with a year of experience, that now needs a field its oldest cases do not have
    When it asks how a thing went before
    Then it is told what the readable cases say, and how many could not be read
    And of a thing whose every case is too old to read, it is told just that, and not that it was never here
