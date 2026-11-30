# Build and Test Summary — `airflow` (intent 20261130-airflow-job-audit)

## Local
- **pytest:** 434 passed (52 unit and 8 Hypothesis property tests for `airflow_audit.py`, notebooks with fakes, workflows and views; all earlier suites). One Hypothesis case corrected a test expectation: a secret flag given as another secret flag's value.
- **Static checks:** ruff, black, flake8 and bandit are clean (run as `python3 -m`; the script's PATH tools belong to a broken virtualenv).
- **Validator:** the platform's `lakehouse_dags.validate .` reports `OK: 6 workflow(s), 13 materialized view(s)`.

## uat (2026-11-30, after PR #10 merged into `uat`)
| Id | Check | Result |
|---|---|---|
| U-1 | `audit-uat-airflow_deploy` (14:44) | success: four bronze tables |
| U-2 | `audit-uat-airflow_audit` (scheduled 14:43) | success. The bronze task's first try failed because it started a minute before the deploy created the tables; its retry at 14:48 succeeded; silver and the view deploy succeeded |
| U-3 | Bronze vs source | runs 278/280, task instances 2308/2324, history 187/187, log 5227/5266 (the source rows not yet pulled were written after the pull) |
| U-4 | Silver keys | unique: runs 278, tries 2492 (current 2308, history 184; 3 history tries share their key with a current row and are merged), log 5227 |
| U-5 | Latest version | 0 runs and 0 tries whose state or `updated_at` differ from a source row unchanged since the watermark (14:48:01) |
| U-6 | Classification | scheduled → `scheduler` (220), CLI `default` → `platform_service` (42), UI → `person` (16). Scope: audit uat/prod, default uat/prod. Log: `task_state` 4061, `cli` 1135, `user_action` 31 (persons) |
| U-7 | Redaction | CLI `--password` values `***`; 0 commands with a visible password; `conf_argument_names` from `task_args` (`tpch_region_load.silver_lookback_days`) |
| U-8 | Gold | the four views deployed in `audit_lhuat`, ASYNC, active, last refresh SUCCESS; results plausible (runs and failures per day, tasks by failures, actions by person, failed runs with failed tasks; no argument values) |
| U-9 | Upsert (manual `audit-uat-airflow_audit`, 15:00) | success in 35 s; 4 runs and 31 tries pulled again; run 280 (the 14:43 load, `running` at the first pull) now `success` with the newer `updated_at`, `first_copied_at` kept (14:48:00), same `event_date`; silver still one row per key (283 runs, no duplicate tries), 0 mismatches against the source up to the watermark, 0 missing runs, log 5366 distinct |

## Finding surfaced by the new gold views (outside this intent)
`mv_airflow_run_day` shows `audit-*-starrocks_audit` failing nearly every hour from 2026-11-27 to the morning of 2026-11-30 (11-28: 48 of 48 runs), mostly in `submit_starrocks_audit_event_fe_brz_load`, with some `stop_cluster` failures. The `stop_cluster` failures match the seven idle run containers found by the platform's Build and Test. The task logs of those days are gone (not persisted), so the cause can't be confirmed; candidates are broken single-file mounts and stale Polaris credentials after the host slept. Since Airflow's recreation at 13:37, the 14:20 runs have succeeded. Reported to the user as a follow-up.
