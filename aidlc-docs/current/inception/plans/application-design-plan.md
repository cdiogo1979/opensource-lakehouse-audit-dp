# Application Design Plan — Spark Lineage Audit

Answered with the recommended options under the user's standing instruction ("consider recommended actions approved and proceed").

- [x] Components, methods, services, dependencies
- [x] Decisions AD-1 to AD-8
- [x] Security compliance

## Question 1
How does bronze read the event files?

A) A Spark file stream (`text`, `wholetext`) on the bucket, with the key fields parsed by Spark SQL functions and appended to bronze without collecting to the driver (Recommended)
B) A driver-side listing and download through an S3 client
X) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 2
How does silver keep a run whose events arrive in parts (START, RUNNING, COMPLETE)?

A) Field-wise merge on the run ID: earliest start, latest end, the state of the most advanced event (terminal over running, then newest), other fields kept once known (Recommended)
B) Keep only the latest event per run
X) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 3
How are the three silver tables fed?

A) Three `availableNow` streams on the one bronze table, one checkpoint per silver table (Recommended)
B) One stream writing all three tables in each micro-batch
X) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 4
Schedule?

A) `lineage_audit` at minute 5 (the other sources run at 20, 35 and 50), views refreshed at minute 15 (Recommended)
B) Every 15 minutes
X) Other (please describe after [Answer]: tag below)

[Answer]: A
