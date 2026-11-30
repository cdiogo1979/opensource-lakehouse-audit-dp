# Application Design Plan — Airflow Job Audit

Inputs: requirements (approved), execution plan, `knowledge/polaris/` (pattern). Facts: `dag_run` key `id` (int); `task_instance` key `id` (uuid), natural key `(dag_id, task_id, run_id, map_index)` with `try_number`; `task_instance_history` one row per earlier try, unique `(dag_id, task_id, run_id, map_index, try_number)`; `log` key `id`; all but `log` carry `updated_at`.

## Plan
- [x] Answer the questions
- [x] Generate components, component-methods, services, component-dependency, application-design (Security compliance)

## Question 1 — Silver merge for runs and attempts (they change after the first pull)
A) MERGE on the key: insert when absent, update when the incoming `updated_at` is newer (latest version only); the audit log stays insert-only
B) Keep every version (insert-only history) and let gold pick the latest per key
[Answer]: A

## Question 2 — Task attempts
A) One silver table `airflow_task_attempt`, key `(dag_id, run_id, task_id, map_index, try_number)`, fed by the current task instances and their history (an attempt moves from current to history when retried; same key, so the latest version wins)
B) Two silver tables (current, history)
[Answer]: A

## Question 3 — Schedule
A) `airflow_audit` at minute 35 (apart from `starrocks_audit` at 20 and `polaris_audit` at 50), views refreshing at minute 45; manual `airflow_deploy`
B) Other minute (describe)
[Answer]: A

## Question 4 — Shared logic
A) New `notebooks/common/airflow_audit.py` (contracts, mapping, DAG-id parsing, actors), reusing `audit_sql` and the generic parts of `polaris_audit` unchanged (it imports, never the reverse)
B) Generalize a shared `audit_common.py` first (touches both existing sources)
[Answer]: A
