# Services — Airflow Job Audit

| Workflow | Schedule | Tasks |
|---|---|---|
| `airflow_audit` | `35 * * * *` | `airflow_audit_brz_load` (bronze) → `airflow_audit_load` (silver, `runs_after`) |
| `airflow_deploy` | manual | `airflow_audit_brz_create` |
| Gold views | refresh hourly from minute 45 | deployed with the bundle (a view whose silver doesn't exist yet waits for the next run) |

One Airflow, so prod and uat (Airflow, as `srv-audit-writer`) and dev (Jupyter, as the user) pull the same stream. The workflow audits itself too (its own runs appear an hour later). Failure rule as `polaris`: a failing source doesn't stop the others; the task then fails.
