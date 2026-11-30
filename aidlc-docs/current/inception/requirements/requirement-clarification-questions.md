# Requirement Clarification Questions — Polaris Catalog Audit

Intent `20261126-polaris-catalog-audit`. The Resiliency Baseline (enabled, Requirements Analysis) requires these decisions from the user before requirements are final (RESILIENCY-02, -03, -04, -08, -14, -15). They were missed before the first approval of `requirements.md` (2026-11-26) and are asked now; the answers amend it. Also one question on the Security Baseline's scope on this platform (SECURITY-01, -14). Context: the platform runs on one Docker host (Rancher Desktop); CI is Jenkins (`audit/audit_ci`), Airflow deploys from git branches (`audit-uat`, `audit-main`), and promotion is a uat → main pull request.

## Question: RTO/RPO Goals and Disaster Recovery Strategy (RESILIENCY-02)
What are your Recovery Time Objective (RTO) and Recovery Point Objective (RPO) goals?

A) RPO/RTO: Hours — Backup & Restore strategy. Lowest cost ($). Data backed up, no services deployed. Redeploy from IaC and restore from backups on failure. Suitable for non-critical workloads.

B) RPO/RTO: 10s of minutes — Pilot Light strategy. Cost: $$. Data live, services idle. Infrastructure deployed but not running, scaled up on failover. Suitable for important workloads.

C) RPO/RTO: Minutes — Warm Standby strategy. Cost: $$$. Data live, services run at reduced capacity. Scaled up during failover. Suitable for business-critical applications.

D) RPO/RTO: Near real-time — Multi-site Active/Active strategy. Highest cost ($$$$). Data live, live services in multiple regions simultaneously. Suitable for mission-critical, zero-downtime requirements.

E) N/A — Single-region deployment is acceptable, no cross-region DR needed. Rely on multi-zone availability within one region.

X) Other (please describe after [Answer]: tag below)

[Answer]: A

## Question: Change Management Process (RESILIENCY-03)
How should production changes for this workload be governed?

A) Use our existing organizational change management process — provide the name/tool (e.g., ServiceNow, Jira Change, internal CAB). AI-DLC will reference it and ensure deployable artifacts fit that process (change records, approval gates).

B) No formal process exists yet — AI-DLC should propose a lightweight change management process (change record + approval + rollback note) for the team to adopt.

C) N/A — this workload is exempt from formal change management (e.g., internal tooling). Document the exemption rationale.

X) Other (describe after [Answer]: tag below)

[Answer]: X) Existing process: feature branch → PR to `uat` → validate in uat → PR to `main` (user answer)

## Question: CI/CD and Deployment Tooling (RESILIENCY-04)
What CI/CD tooling and deployment process should this workload use?

A) Use our existing CI/CD pipeline — provide the tool (e.g., GitHub Actions, GitLab CI, Jenkins, CodePipeline). AI-DLC will produce artifacts compatible with it.

B) No pipeline exists — AI-DLC should propose a CI/CD pipeline definition appropriate to the chosen IaC and runtime.

X) Other (describe after [Answer]: tag below)

[Answer]: A) Jenkins (`audit/audit_ci`) plus the Airflow git bundles

## Question: Rollback Mechanism (RESILIENCY-04)
How should a failed production deployment be rolled back?

A) Redeploy previous IaC/artifact version (version-pinned rollback)

B) Blue/green swap back to the previous environment

C) Canary auto-rollback on health/metric regression

D) Database-aware rollback required (schema/data migration reversal) — flag for explicit design

E) Use our organization's existing rollback procedure — provide reference

X) Other (describe after [Answer]: tag below)

[Answer]: A) Revert or redeploy the previous commit

## Question: Deployment Style (RESILIENCY-04)
What deployment strategy is acceptable for this workload's risk profile?

A) Direct / in-place (lowest cost, highest blast radius) — acceptable for non-critical workloads

B) Rolling (gradual instance replacement)

C) Blue/green (zero-downtime cutover, higher cost)

D) Canary (progressive traffic shift with automated rollback)

X) Other (describe after [Answer]: tag below)

[Answer]: A

## Question: Regional Topology (RESILIENCY-08)
Does this workload require multi-region deployment, or is single-region with multi-zone redundancy sufficient?

A) Single-region, multi-zone — tolerates zone failure, not full-region failure. Lower cost. (Aligns with RTO/RPO options A/B/E.)

B) Multi-region active-passive — survives region failure with failover. Higher cost. (Aligns with Warm Standby / Pilot Light cross-region.)

C) Multi-region active-active — survives region failure with no downtime. Highest cost. (Aligns with Active/Active.)

X) Other (describe after [Answer]: tag below)

[Answer]: X) Single host (one Docker host, no zones or regions; local platform), accepted

## Question: Incident Response Process (RESILIENCY-15)
How are production incidents handled for this workload?

A) Use our existing incident response process — provide the reference (e.g., PagerDuty runbooks, internal IR/on-call process). AI-DLC will align alerting and runbooks to it.

B) No formal process exists — AI-DLC should propose a lightweight incident response and Correction of Errors (COE) process for adoption.

X) Other (describe after [Answer]: tag below)

[Answer]: B

## Question: Resiliency Testing Approach (RESILIENCY-14)
How will resiliency mechanisms (failover, recovery) be validated?

A) Use our existing DR testing / game day / chaos engineering practice — provide the reference. AI-DLC will document test scenarios that fit it.

B) No practice exists — AI-DLC should propose a DR testing schedule and chaos experiment plan for adoption.

C) Defer execution to a separately scheduled validation activity — capture test scenarios and owners now; the Deploy handoff may document the steps but does not execute them.

X) Other (describe after [Answer]: tag below)

[Answer]: C

## Question: Security Baseline scope on this platform (SECURITY-01, SECURITY-14)
Some SECURITY rules concern the whole platform rather than this product: encryption at rest of RustFS and the Polaris database, TLS on every database connection (the Polaris database is plain Postgres on an internal Docker network), and alerting on authentication failures. How should this intent treat them?

A) Enforce them on what this intent adds: the new StarRocks → Polaris-database connection uses TLS (the paired intent enables TLS on `polaris-db`), credentials stay in the platform; the existing platform-wide gaps (encryption at rest, alerting) are recorded as platform exceptions with an owner, not fixed here

B) Enforce them all in the paired intent, including encryption at rest and alerting for the platform

C) Treat all of them as platform exceptions for this local platform (document, no TLS change)

X) Other (describe after [Answer]: tag below)

[Answer]: A
