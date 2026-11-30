# Execution Plan — Polaris Catalog Audit

Intent `20261126-polaris-catalog-audit`. Inputs: [requirements.md](../requirements/requirements.md) (approved 2026-11-26, amended the same day with the resiliency and security decisions), canonical knowledge `aidlc-docs/knowledge/opensource-lakehouse/` and `aidlc-docs/knowledge/starrocks/`.

## Detailed Analysis Summary

### Transformation Scope
- **Transformation Type**: a new subproject `polaris` in the audit repository, beside `starrocks`; no change to the shared foundation's contracts.
- **Primary Changes**: bronze deploy and pull notebooks for three source tables, silver processing (normalization, actor and scope inference, scan-filter masking, dedup by source id), an hourly workflow, four gold views, tests, docs.
- **Related Components**: `notebooks/common/audit_sql.py` (reused: `actor_type`, `infer_scope`, `utc_naive`, `canonical_json`, `chunked`, `deduplicate`, `ddl_columns`; not changed); `lakehouse_starrocks.connect()` (platform, reused); the paired platform intent (D-1).

### Change Impact Assessment
- **User-facing changes**: Yes. New silver tables for owners and developers, four masked views for analysts.
- **Structural changes**: Yes. New subproject `polaris`.
- **Data model changes**: Yes. Three bronze tables, three silver tables, four views.
- **API changes**: Yes, one cross-repository contract: the StarRocks catalog, database and table (or view) names and columns the platform exposes, and the `platform_sources.polaris_audit` grant (Application Design).
- **NFR impact**: Yes. Freshness, no loss or duplicates within 30 days, filter privacy, least privilege, TLS on the new connection, resiliency decisions (backup and restore, single host).

### Component Relationships
- **Primary component**: `polaris` subproject (new): `workflows/polaris/`, `notebooks/workload/polaris/`, `materialized_views/polaris/`, `tests/polaris/`.
- **Shared components**: `notebooks/common/` (`audit_sql`, `job_runtime`, `cli`, `config_loader`): used as-is.
- **Supporting components**: `Jenkinsfile`, `scripts/code_quality.sh`, `tests/workload_foundation/`: unchanged.
- **External dependency**: `opensource-lakehouse-infra` paired intent: Polaris listener and metrics persistence, Spark reporting, 30-day purge, TLS on `polaris-db`, read-only login, StarRocks JDBC catalog and driver lock, `platform_sources.polaris_audit`.

| Component | Change type | Reason | Priority |
|---|---|---|---|
| `polaris` subproject | Major (new) | The intent's purpose | Critical |
| `notebooks/common/audit_sql.py` | None | Reused | — |
| README, AGENTS.md | Minor | Name the new subproject and its source | Important |
| Platform (paired intent) | Major, other repository | Capture and exposure | Critical end-to-end; not for this repository's tests |

### Risk Assessment
- **Risk Level**: Medium. Two repositories, and the source's real content is unverified (P-1: event types recorded, Spark reports actually sent, principal names, `jsonb` through the JDBC catalog, TLS on `polaris-db`).
- **Rollback Complexity**: Easy. New tables, DAG and views only; revert the commit (rollback decision).
- **Testing Complexity**: Moderate. Fixtures and Hypothesis locally; end-to-end after the paired intent.

## Workflow Visualization

```mermaid
flowchart TD
    Start(["User Request"])

    subgraph INCEPTION["INCEPTION PHASE"]
        WD["Workspace Detection<br/><b>COMPLETED</b>"]
        RE["Reverse Engineering<br/><b>SKIP</b>"]
        RA["Requirements Analysis<br/><b>COMPLETED</b>"]
        US["User Stories<br/><b>SKIP</b>"]
        WP["Workflow Planning<br/><b>IN PROGRESS</b>"]
        AD["Application Design<br/><b>EXECUTE</b>"]
        UG["Units Generation<br/><b>SKIP</b>"]
    end

    subgraph CONSTRUCTION["CONSTRUCTION PHASE"]
        FD["Functional Design<br/><b>EXECUTE</b>"]
        NFRA["NFR Requirements<br/><b>EXECUTE</b>"]
        NFRD["NFR Design<br/><b>EXECUTE</b>"]
        ID["Infrastructure Design<br/><b>SKIP</b>"]
        CG["Code Generation<br/><b>EXECUTE</b>"]
        BT["Build and Test<br/><b>EXECUTE</b>"]
    end

    subgraph DEPLOY["DEPLOY PHASE"]
        Deploy["Deploy<br/><b>PREPARE HANDOFF</b>"]
    end

    Start --> WD
    WD --> RA
    RA --> WP
    WP --> AD
    AD --> FD
    FD --> NFRA
    NFRA --> NFRD
    NFRD --> CG
    CG --> BT
    BT --> Deploy
    Deploy --> End(["Complete"])

    style WD fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style RA fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style WP fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style CG fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style BT fill:#4CAF50,stroke:#1B5E20,stroke-width:3px,color:#fff
    style AD fill:#FFA726,stroke:#E65100,stroke-width:3px,stroke-dasharray: 5 5,color:#000
    style FD fill:#FFA726,stroke:#E65100,stroke-width:3px,stroke-dasharray: 5 5,color:#000
    style NFRA fill:#FFA726,stroke:#E65100,stroke-width:3px,stroke-dasharray: 5 5,color:#000
    style NFRD fill:#FFA726,stroke:#E65100,stroke-width:3px,stroke-dasharray: 5 5,color:#000
    style RE fill:#BDBDBD,stroke:#424242,stroke-width:2px,stroke-dasharray: 5 5,color:#000
    style US fill:#BDBDBD,stroke:#424242,stroke-width:2px,stroke-dasharray: 5 5,color:#000
    style UG fill:#BDBDBD,stroke:#424242,stroke-width:2px,stroke-dasharray: 5 5,color:#000
    style ID fill:#BDBDBD,stroke:#424242,stroke-width:2px,stroke-dasharray: 5 5,color:#000
    style Deploy fill:#CE93D8,stroke:#6A1B9A,stroke-width:3px,color:#000
    style Start fill:#CE93D8,stroke:#6A1B9A,stroke-width:3px,color:#000
    style End fill:#CE93D8,stroke:#6A1B9A,stroke-width:3px,color:#000
    style INCEPTION fill:#BBDEFB,stroke:#1565C0,stroke-width:3px,color:#000
    style CONSTRUCTION fill:#C8E6C9,stroke:#2E7D32,stroke-width:3px,color:#000
    style DEPLOY fill:#E1BEE7,stroke:#6A1B9A,stroke-width:3px,color:#000

    linkStyle default stroke:#333,stroke-width:2px
```

### Text alternative
```text
INCEPTION:    Workspace Detection (COMPLETED) -> Reverse Engineering (SKIP)
              -> Requirements Analysis (COMPLETED) -> User Stories (SKIP)
              -> Workflow Planning (IN PROGRESS) -> Application Design (EXECUTE)
              -> Units Generation (SKIP: one unit, polaris)
CONSTRUCTION: Functional Design (EXECUTE, after the paired intent's live checks)
              -> NFR Requirements (EXECUTE) -> NFR Design (EXECUTE)
              -> Infrastructure Design (SKIP) -> Code Generation -> Build and Test
DEPLOY:       Deploy handoff (PR request, deploy instructions, runbook)
```

## Phases to Execute

### INCEPTION PHASE
- [x] Workspace Detection (COMPLETED)
- [x] Reverse Engineering (SKIPPED): canonical knowledge is current (closed 2026-11-26).
- [x] Requirements Analysis (COMPLETED, approved 2026-11-26; amended with the resiliency and security decisions)
- [x] User Stories (SKIPPED): the personas are the existing audit groups, and their access is fixed by FR-6.
- [x] Execution Plan (IN PROGRESS)
- [ ] Application Design — EXECUTE
  - **Rationale**: a new subproject and a new cross-repository contract (catalog, tables or views, columns and grants the platform exposes; bronze and silver tables; which notebook owns which table; where Polaris-specific logic lives next to `audit_sql`). The paired platform intent builds against it.
- [ ] Units Generation — SKIP
  - **Rationale**: one unit, **`polaris`** (FR-3 to FR-7), following the repository layout.

### CONSTRUCTION PHASE
- [ ] Functional Design — EXECUTE
  - **Rationale**: real rules: mapping events and reports to silver, actor and scope inference from principals and namespaces, the Iceberg filter-expression masker (a different grammar from SQL), dedup and watermarks, gold aggregates; PBT-01 properties. It starts after the paired intent's live checks (P-1), so the mapping uses the real event types and principal names.
- [ ] NFR Requirements — SKIP (changed 2026-11-26: Resiliency Baseline off, PoC; security rules applied in Functional Design and Code Generation)
  - **Original rationale (superseded)**
  - **Rationale**: the Security and Resiliency baselines are on: workload criticality and impact (RESILIENCY-01), recovery targets per component (RESILIENCY-02), monitoring and alerting (RESILIENCY-05, SECURITY-14 within scope), logging without secrets (SECURITY-03), the platform exceptions with owners. PBT-09 framework: Hypothesis (already used).
- [ ] NFR Design — SKIP (as NFR Requirements)
  - **Original rationale (superseded)**
  - **Rationale**: turns those into concrete patterns: fail-closed source checks, run failure visibility, catch-up and rebuild procedures, the resiliency test scenarios (RESILIENCY-14, deferred execution), the lightweight runbook and COE note (RESILIENCY-15). Kept short; may be merged into one document with NFR Requirements if they turn out small.
- [ ] Infrastructure Design — SKIP
  - **Rationale**: this repository owns no infrastructure; TLS, the login, the JDBC catalog, the purge and the grants are designed in the paired platform intent against this intent's Application Design.
- [ ] Code Generation — EXECUTE (ALWAYS)
  - **Rationale**: the `polaris` subproject, tests, README and AGENTS.md updates, on branch `polaris-catalog-audit`.
- [ ] Build and Test — EXECUTE (ALWAYS)
  - **Rationale**: local tests, code quality, workflow validation; dev checks in Jupyter against the real source once the paired intent has delivered; uat after the PR.

### DEPLOY PHASE
- [ ] Deploy — EXECUTE (ALWAYS)
  - **Rationale**: PR request and ordered instructions (paired intent first, `polaris_deploy` workflow for the bronze tables, uat then main), plus the runbook and the deferred resiliency test scenarios.

## Canonical Knowledge Impact Inventory
| Canonical path | Action | Requirement and owning component | Reason |
|---|---|---|---|
| `aidlc-docs/knowledge/opensource-lakehouse/application-design.md` | UPDATE | FR-2.3, FR-3.1, FR-6.2; repository level | Subprojects list gains `polaris`; the platform contract gains the `polaris_audit` source and its catalog; security section gains the platform exceptions (SECURITY-01, -14) with owner |
| `aidlc-docs/knowledge/opensource-lakehouse/functional-design/workload-foundation.md` | RETAIN | — | Helpers unchanged |
| `aidlc-docs/knowledge/opensource-lakehouse/functional-design/jenkins-deployment.md` | RETAIN | — | CI and bundles unchanged; new workflow files are picked up as they are |
| `aidlc-docs/knowledge/starrocks/application-design.md` | RETAIN | — | The `starrocks` subproject is unchanged; `audit_sql` is reused, not modified |
| `aidlc-docs/knowledge/starrocks/functional-design/query-audit.md` | RETAIN | — | Rules reused (actors, scope) are referenced from the new design, not changed |
| `aidlc-docs/knowledge/polaris/application-design.md` | CREATE | FR-1 to FR-7; new `polaris` subproject | AGENTS.md requires one application design per subproject |
| `aidlc-docs/knowledge/polaris/functional-design/catalog-audit.md` | CREATE | FR-3 to FR-5, NFR-2, NFR-4, NFR-7, NFR-8; component `catalog-audit` | One consolidated functional design for the Polaris pipeline, including its NFR decisions; new boundary: no existing component owns Polaris audit data |

## Package Change Sequence
1. **Application Design** (this repository): fixes the exposure contract.
2. **Paired platform intent** (`opensource-lakehouse-infra`): starts after Application Design approval. First the live checks (P-1: enable persistence in dev, run a Spark read and write, inspect the three tables and the JDBC catalog over TLS), whose results feed this intent's Functional Design; then the rest of FR-1, FR-2.
3. **Functional Design, NFR Requirements, NFR Design, Code Generation** (this repository, branch `polaris-catalog-audit`).
4. **Integration**: dev checks in Jupyter, then the change process: PR to `uat` → validate → PR to `main`.

## Estimated Timeline
- **Stages to execute**: 7 (Application Design, Functional Design, NFR Requirements, NFR Design, Code Generation, Build and Test, Deploy).
- **Estimated duration**: about 2 to 3 working sessions here; end-to-end depends on the paired intent.

## Success Criteria
- **Primary goal**: every Spark table read and write and every catalog change made through Polaris is queryable in the audit product within about an hour, with the full scan filter only for owners and developers and masked views for analysts.
- **Key deliverables**: `polaris` subproject (deploy, bronze, silver, workflows, views, tests); the exposure contract for the platform intent; canonical knowledge for `polaris`; runbook and resiliency test scenarios.
- **Quality gates**: `scripts/code_quality.sh all` clean; pytest green, including Hypothesis properties (PBT Partial); workflow and view files valid; no literal survives filter masking in the tested properties; re-running bronze and silver is idempotent; security and resiliency compliance summaries with no open blocking finding.
- **Integration testing**: dev and uat after the paired intent; otherwise recorded as a verification limitation.
- **Release handoff**: PR request and ordered deploy instructions.

## Extension Compliance (this stage)
- **Security**: no artifact here defines stores, policies or code; SECURITY-01 to -15 are N/A for the plan itself. The rules are assigned to stages: SECURITY-06, -11 at Application Design; SECURITY-03, -05, -13, -15 at Functional Design and Code Generation; SECURITY-01 (TLS, new path), -14 (within scope) and the platform exceptions at NFR stages and in the paired intent; SECURITY-02, -04, -08, -12 N/A (no web endpoints or login code here); SECURITY-09, -10 at Code Generation (no new dependency expected).
- **Resiliency**: RESILIENCY-02, -03, -04, -08, -14, -15 decided by the user (requirements amendment); RESILIENCY-01, -05, -06, -07, -09, -10, -11, -12, -13 assigned to NFR Requirements and NFR Design. No blocking finding.
- **PBT (Partial)**: properties identified at Functional Design (PBT-01), framework Hypothesis (PBT-09).
