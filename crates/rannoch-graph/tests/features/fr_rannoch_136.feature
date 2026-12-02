# Generated from FR-RANNOCH-136 (revision 3). Do not hand-edit.
Feature: A link is no longer true when its rows' weights sum to zero, and walks and hoods follow only the links that are

  @module-rannoch-graph @criterion-01a237c6-c32f-774a-b5a4-1205ed5f9cc4
  Scenario: A link whose rows sum to zero is not followed
    Given a via table that names a weight, with rows x to y of weight 1 and -1, and x to z of weight 1
    When the app walks from x one hop
    Then the walk reaches z and not y

  @module-rannoch-graph @criterion-01a237c6-c32f-7fab-92f4-f0fec8512521
  Scenario: A walk as of a time before the ending row still follows the link
    Given a via table that names a weight and a time, with a row x to y of weight 1 at 100 and a row x to y of weight -1 at 200
    When the app walks from x one hop as of 150, and again as of 250
    Then the walk as of 150 reaches y, the walk as of 250 does not
    And both rows are still in the table

  @module-rannoch-graph @criterion-01a237c6-c32f-711a-88ee-506357340946
  Scenario: A walk over links some of which have ended equals a plain calculation
    Given two via tables that name a weight and a time, filled at random with rows of weight 1 and -1
    When the app walks from several roots, 1 to 3 hops, with and without a cap, as of several times and with none, with one table's from and to swapped
    Then each walk gives the nodes, hops and order a plain Rust walk over the same rows gives

  @module-rannoch-graph @criterion-01a237c6-c32f-7800-adea-3a65259a5687
  Scenario: A via table with no weight is walked as before
    Given a via table that names no weight, with two rows x to y
    When the app walks from x one hop
    Then the walk reaches y

  @module-rannoch-graph @criterion-01a237c6-c32f-76ff-b278-bda2e55d10db
  Scenario: A null weight counts as 0
    Given a via table that names a weight, with a row x to y whose weight is null, and rows x to z of weight null and 1
    When the app walks from x one hop, and scores x with learned
    Then the walk reaches z and not y
    And learned scores z 1 and gives y no score above 0

  @module-rannoch-graph @criterion-01a237c6-c32f-791b-89b5-49ba4f8faaad
  Scenario: A hood stays equal to the store when links it holds end
    Given warm hoods of 3 hops over a via table that names a weight
    When events store rows one at a time, about a third of them ending a link
    Then after each, every hood equals the same walk read fresh from the store

  @module-rannoch-graph @criterion-01a237c6-c32f-7a43-bec2-77077bc19b88
  Scenario: PageRank passes nothing from a node whose weights sum to zero
    Given a via table that names a weight, with rows x to y of weight 1 and -1, and x to z of weight 1 and -1
    When the app scores x with pagerank
    Then every score is a finite number
