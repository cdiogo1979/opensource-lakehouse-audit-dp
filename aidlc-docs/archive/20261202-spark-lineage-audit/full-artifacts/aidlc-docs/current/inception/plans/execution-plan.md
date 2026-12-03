# Execution Plan — Spark Lineage Audit

Intent `20261202-spark-lineage-audit`. Inputs: [requirements.md](../requirements/requirements.md) (approved 2026-12-02, refined with the source contract verified by the platform's Build and Test), canonical `knowledge/opensource-lakehouse/` and `knowledge/airflow/` (the pattern followed). Approved under the user's standing instruction ("consider recommended actions approved") with the requirements approval.

## Scope and impact
- New subproject `lineage`: one bronze table from the platform's lineage bucket, three silver tables, three gold views, two workflows, tests, docs; shared logic in a new `notebooks/common/lineage_audit.py` reusing `audit_sql` and `polaris_audit` helpers.
- New source type for this product: files in RustFS read through S3A with the platform's reader key (the other three sources are StarRocks tables or catalogs).
- Paired platform intent `20261202-spark-openlineage-capture` (Build and Test passed; its PR merges together with this intent's).
- Risk: Medium (new file-stream source; field-wise merge of partial run events). Rollback: revert; every table and view is new.

## Stages
| Stage | Decision | Rationale |
|---|---|---|
| User Stories | SKIP | Personas are the audit groups |
| Application Design | EXECUTE | New subproject, new source type and contract |
| Units Generation | SKIP | One unit `lineage` |
| Functional Design | EXECUTE | Event parsing, dataset resolution, run merge rules, gold edges; PBT-01 |
| NFR Requirements, NFR Design | SKIP | Resiliency off; security applied in design and code |
| Infrastructure Design | SKIP | Platform side in the paired intent |
| Code Generation, Build and Test | EXECUTE | Local tests, then uat and production |
| Deploy | EXECUTE | PR handoff, deploy order |

## Canonical Knowledge Impact Inventory
| Path | Action | Reason |
|---|---|---|
| `knowledge/opensource-lakehouse/application-design.md` | UPDATE | Fourth subproject, platform contract row, config key `lineage_source`, schedule |
| `knowledge/lineage/application-design.md` | CREATE | New subproject |
| `knowledge/lineage/functional-design/spark-lineage.md` | CREATE | New component `spark-lineage` |
| `knowledge/starrocks/…`, `knowledge/polaris/…`, `knowledge/airflow/…` | RETAIN | Unchanged |

## Sequence
```mermaid
flowchart LR
    RA[Requirements] --> WP[Workflow Planning] --> AD[Application Design] --> FD[Functional Design] --> CG[Code Generation] --> BT[Build and Test: local, uat, prod] --> DP[Deploy handoff] --> CL[Close both intents]
```
Text: Requirements, Workflow Planning, Application Design, Functional Design, Code Generation, Build and Test (local, uat, prod), Deploy handoff, then closure of this intent and the paired platform intent; the user merges both branches after closure.
