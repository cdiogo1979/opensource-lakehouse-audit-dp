# Functional Design Plan — `polaris` (catalog-audit)

Intent `20261126-polaris-catalog-audit`. Inputs: requirements (FR-3 to FR-7, NFR-1 to NFR-7), Application Design (C1–C6, AD-1 to AD-9), the paired platform intent's live results (`aidlc-state.md`), canonical `knowledge/starrocks/functional-design/query-audit.md` (rules reused). Answers: recommended options, approved under the user's standing instruction ("consider recommended actions approved and proceed", 2026-11-26).

## Facts from the live source (2026-11-26)
- Events come in `BEFORE_`/`AFTER_` pairs sharing `request_id`; a call that fails or is denied has only its `BEFORE_` row.
- Scan filters arrive already sanitized by Iceberg: literals are `"(hash-<8 hex>)"`, `"(date-today)"`, `"(date-<n>-days-from-now)"` and similar; column references are `ref(name="<column>")`.
- Principals: Keycloak usernames, `srv-<product>-writer`, `service-account-srv-starrocks`, `root`.
- StarRocks also sends scan reports (as `service-account-srv-starrocks`, `metadata` without `engine-name`); Spark's carry `engine-name: spark`.
- `UPDATE_TABLE` events carry the whole commit request as text (`update_table_request`), `AFTER_LOAD_TABLE` the table schema.

## Plan
- [x] Answer the questions below (recommended options)
- [x] Generate `construction/polaris/functional-design/business-logic-model.md`, `business-rules.md`, `domain-entities.md`
- [x] PBT-01 properties
- [x] Validate against requirements and Application Design

## Question 1 — How should silver model the BEFORE/AFTER pairs?
A) One silver row per event (both phases), with `phase` and `operation`; gold pairs them by `request_id` (an `AFTER` means completed, a `BEFORE` alone means failed or denied). Insert-only, no state across batches (recommended)
B) One row per call, merged in silver (needs updates or state across batches)

[Answer]: A

## Question 2 — What should silver keep of `additional_properties`?
A) The extracted fields (namespace, object name, table UUID, snapshot, location, format version) as columns, plus the whole object as JSON text in `properties` (owners and developers only; never in gold) (recommended)
B) Only the extracted fields

[Answer]: A

## Question 3 — Filter masking, given Iceberg's sanitizing?
A) Still mask (NFR-4): every quoted value that isn't a column reference (`ref(name="…")`), and every bare number, becomes `?`; so Iceberg's `"(hash-…)"` and `"(date-…)"` placeholders become `?` too (a hash of a short value can be guessed). `filter_expression` (as sent) stays in silver only (recommended)
B) Trust Iceberg's sanitizing and show the filter in gold as sent

[Answer]: A

## Question 4 — StarRocks' own scans and catalog calls?
A) Kept, with `actor_type = platform_service` (the principal is `service-account-srv-starrocks`, prefix stripped for the actor rule); gold views carry `actor_type`, so they can be filtered (recommended)
B) Dropped in silver

[Answer]: A

## Question 5 — Operation categories for events?
A) `read` (LOAD_, REFRESH_, CHECK_EXISTS_, LIST_, GET_ except GET_CONFIG, LOAD_CREDENTIALS, GET_APPLICABLE_POLICIES), `write` (UPDATE_TABLE, COMMIT_TRANSACTION), `ddl` (CREATE_/DROP_/RENAME_/REGISTER_ of tables, views, namespaces and generic tables, REPLACE_VIEW, UPDATE_NAMESPACE_PROPERTIES), `admin` (catalogs, principals, roles, grants, policies, credentials rotation and reset), `config` (GET_CONFIG), `other`; gold's catalog-change view shows `ddl` and `admin` (recommended)
B) No categories; gold filters event types directly

[Answer]: A
