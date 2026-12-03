# Execution Plan — `20261203-audit-semantic-models`

## Stages
- **Execute:** Code Generation (four models, tests, README); Build and Test (Ossie validator, tests, read-only production checks).
- **Skip:**
  - User Stories: owners, developers and the agent are the only users, and the requirements already list their questions.
  - Application Design and Units: no new component; one data file per subproject.
  - Functional Design, NFR, Infrastructure: no new logic or infrastructure.

## Canonical knowledge impact
| Path | Action | Reason |
|---|---|---|
| `aidlc-docs/knowledge/opensource-lakehouse/application-design.md` | UPDATE | The platform contract gains `semantic_models/` (Ossie documents, deployed by the platform) |
| `aidlc-docs/knowledge/<project>/application-design.md` (four) | UPDATE | Each subproject names its model and what it leaves out |
| `aidlc-docs/knowledge/<project>/functional-design/*.md` | RETAIN | The tables don't change; the models follow them |

## Sequence
1. Models generated from the table definitions in `notebooks/common/`, so names and types match the code; descriptions from the functional designs.
2. Tests in `tests/semantic_models/` tie each model to those definitions.
3. Production checks (keys, joins, metrics, examples) are run read-only by the user; anything found is fixed before the PR.
