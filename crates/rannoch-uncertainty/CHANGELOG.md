# Changelog

What changed in rannoch-uncertainty, for whoever builds an app on it. The format is that of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the crate has rannoch's version.

Every pull request that changes this crate adds to `## [Unreleased]`, in words an app's author would use. A release moves those lines under its version and date.

## [Unreleased]

### Added

- An app describes each kind of thing it does as a `Kind`, and `register` gives that kind three steps for its flows and one query, all four or none.
- `<kind>.predict` keeps what somebody expects before a thing is done, with how sure they are when they say so, and gives an open prediction to carry to the witness.
- `<kind>.witness` keeps what somebody saw: what happened, who saw it and when. It answers an open prediction, or stands alone. It is never told whether anything was right.
- `<kind>.guess`, a step, and `<kind>.ask`, a query, say what happened before, for each way the kind says another case can be like this one: which acts were done, how often each worked, and each time it did not, with who saw it and when.
- Guess says where a case stands in each way of being alike: witnessed, can never be seen, could not tell, never here, unreadable, or not seen yet. A flow's `if` can branch on `here_<way>`, one for each way.
- Guess says how often an act works, with a range, and how far what nobody saw could move it. Many events in one `voice` count as one.
- Guess says which acts are untried, what those who saw one thing dispute, how many predictions are overdue, which rule stands, and since when this machine has been watching.
- When the thing changes, as `as_it_was` says, what was seen before is given apart, and leaves the counts.
- A step's lists are short and say how many they leave out. The query's are whole.
- Kept cases that an app's types no longer read are counted as unreadable, and the rest still answer.
- `Beta` says how often something is right, with a range, even after one answer.
- `waiting` registers `uncertainty.overdue`, a query for the predictions nobody has looked at in time, of every kind, with what would settle each and who looks. It answers even when the witness has died.
- When a flow is taken back, what it told goes with it and counts for nothing, and what others told stays. When a prediction is taken back, what others saw of it still counts.
- An app that joins machines brings the rows each lacks, in any order, and leaves `_uncertainty_watching` out. The machines then give the same answers.
- What a predictor says of its own prediction is shown as its own word, and counts for nothing.
- `claims` gives each prediction that said how sure it was, and whether it came true, and `misses` by how much each prediction of an amount was missed. Both say how many they could not read.
- `Meaning` says what a claim has meant: when it says 0.9, how often it came true. With no claims there is none.
- `brier` says how much of a score is being too sure, how much is telling right from wrong, and how much nobody could have known. With no claims there is none.
- `Drift` says when claims do not mean what they say, and may be asked after every answer. It is quiet until it is sure.
- `steady` says whether a number would hold up with slightly different cases. It gives no range when all cases are alike.
- `quantile_line` gives the usual range of an amount. With no amounts, or not one row for each, it gives none.
- `promise` gives a range to count on, such as nine times in ten. With too few answers it says how many it needs.
- `tie` says which of two that disagree has been right more often, or that it cannot tell.
- A kind names a case it knows to be bad. A kind whose witness cannot say no to it is refused when the app starts, and none of its steps can be used.
- The crate's tables come with its own migration. An app has them only when it adds the crate to its `build.rs`.
