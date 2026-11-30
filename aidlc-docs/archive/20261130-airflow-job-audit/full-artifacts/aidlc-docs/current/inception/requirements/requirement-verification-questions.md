# Requirement Verification Questions — Airflow Job Audit

Intent `20261130-airflow-job-audit`. Context: probe P-1 in `aidlc-state.md`. Answer with a letter after `[Answer]:`.

## Question 1
Which Airflow data should the audit product capture?
A) DAG runs, task attempts (current and earlier tries) and Airflow's audit log (user, CLI and API actions)
B) DAG runs and task attempts only
C) A, plus the task log files (Spark output): large, and can contain data values
D) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 2
Which DAGs?
A) Every DAG of every product (platform-wide audit, like the StarRocks and Polaris sources)
B) Only the audit product's own DAGs
C) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 3
How should the audit product read Airflow's metadata (Airflow's database is on an internal network)?
A) As for Polaris: the platform adds read-only views in Airflow's database, a TLS-only read-only login, a StarRocks JDBC catalog `airflow_audit`, and `platform_sources.airflow_audit` grants; the bronze task uses `lakehouse_starrocks.connect()`
B) Airflow's REST API with a read-only Airflow account for the writer (new credentials in runs and Jupyter)
C) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 4
`dag_run.conf` (trigger-time task arguments) can hold values. How should it be handled?
A) Full in silver (owners, developers); gold shows only the argument names
B) Never stored
C) Stored everywhere
D) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 5
Airflow keeps its metadata forever today. Should the platform add retention there?
A) No change in this intent (the audit product keeps its own copy; Airflow cleanup is a separate decision)
B) The platform runs `airflow db clean` for rows older than 90 days
C) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question 6
What should gold offer?
A) Runs per DAG and day (by state, run type, duration, delay from schedule), task failures and retries per task and day, manual actions per user (triggers, clears, pauses), and a failed-runs detail view
B) Bronze and silver only for now
C) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question: Security Extensions
A) Yes — enforce all SECURITY rules as blocking constraints
B) No — skip all SECURITY rules
X) Other

[Answer]: A

## Question: Resiliency Extensions
A) Yes — apply the resiliency baseline
B) No — skip the resiliency baseline (PoC)
X) Other

[Answer]: B

## Question: Property-Based Testing Extension
A) Yes — all PBT rules
B) Partial — pure functions and serialization round-trips
C) No
X) Other

[Answer]: B
