# Generated from FR-RANNOCH-161 (revision 10). Do not hand-edit.
Feature: An app learns what its predictions are worth, by six methods

  @module-rannoch-uncertainty @criterion-01a2c35d-4e05-7f7d-b429-43e0aca9bddf
  Scenario: An agent that becomes too sure
    Given an agent that says 0.9 every time, and has been right nine times in ten for 200 answers
    And some of its oldest claims are in a shape that the app no longer reads
    When the app asks what its 0.9 has meant
    Then it is told about 0.9, and that nothing says otherwise, and how many claims could not be read
    And it is judged only by what somebody else saw after it had spoken: not by what nobody has seen, nor by its own word, nor by what had already happened, nor where two witnesses disagree
    When it then comes to be right only six times in ten
    Then within 200 more answers the app is told that its claims do not mean what they say
    And it is told how much of the agent's score is being too sure, how much is telling right from wrong, and how much nobody could have known

  @module-rannoch-uncertainty @criterion-01a2c35d-4e05-70d0-bcc4-6d3a6812ac84
  Scenario: How long will it take
    Given an app that predicts how long its work takes, and has seen 8 pieces of work finish
    When it asks how far off to expect the next one, nine times in ten
    Then it is told that this is too few, and how many it needs
    When 200 more have finished, with times no pattern explains
    Then it is given the usual range, and a range to count on, and about nine in ten of the next 200 fall inside that
    And a piece of work that two clocks timed a little differently counts once
    And it is told whether the average would hold up, had the work been a little different

  @module-rannoch-uncertainty @criterion-01a2c35d-4e05-7922-8658-70f2a817b4d4
  Scenario: Two say different things
    Given two models that say different things about the same act, one right 3 times of 3 and the other 2 of 3
    When the app asks which to believe
    Then it is told that nobody can tell yet
    When the first has been right 45 times of 50, and the second 30 of 50
    Then it is told the first, and how sure that is
