<!--
SYNC IMPACT REPORT
==================
Version change: 0.0.0 (template) → 1.0.0 (initial ratification)
Modified principles: None (all new — first fill of template)
Added sections:
  - I. Bundle-First Architecture
  - II. Environment Parity
  - III. Workflow Idempotency
  - IV. Test-First Data Pipelines
  - V. Observability & Alerting
  - Deployment Policy
  - Development Workflow
  - Governance
Removed sections: N/A
Templates requiring updates:
  - ✅ .specify/templates/plan-template.md — Constitution Check gates align with principles below
  - ✅ .specify/templates/spec-template.md — Requirements section compatible; no structural changes needed
  - ✅ .specify/templates/tasks-template.md — Task phases compatible; no structural changes needed
Follow-up TODOs:
  - TODO(RATIFICATION_DATE): Confirm exact project kick-off date if different from 2026-04-16
-->

# Speckaroo Constitution

## Core Principles

### I. Bundle-First Architecture

All deployable artifacts — workflows, jobs, clusters, libraries, and permissions — MUST be
defined as Databricks Asset Bundles (DAB) in version-controlled YAML configuration files.
No resource MAY be created, modified, or deleted through the Databricks UI or REST API
directly unless it is immediately captured back into the bundle.

- Bundle configuration MUST live under `databricks.yml` (root) and/or modular sub-bundle
  files under `resources/`.
- Cluster policies and compute definitions MUST be parameterized per target environment;
  no hard-coded cluster IDs.
- Secret references MUST use Databricks secret scopes; plaintext credentials in bundle
  YAML are prohibited.

**Rationale**: UI-driven changes create invisible drift between environments and are
unreproducible. Treating the bundle as the single source of truth ensures auditability,
peer review, and reliable rollback.

### II. Environment Parity

Three bundle targets MUST exist: `dev`, `staging`, and `prod`. Each target MUST define
equivalent workflow topology with environment-appropriate compute sizing and data paths.

- Data paths (catalog, schema, volume) MUST be parameterized using bundle variables;
  target-specific values MUST be declared in `targets` blocks, not in shared config.
- Promotion from `dev` → `staging` → `prod` MUST be achieved solely via
  `databricks bundle deploy --target=<env>`; no manual resource copying.
- A `staging` deployment MUST successfully complete before any `prod` deployment is
  permitted.

**Rationale**: Environment parity eliminates "works in dev" surprises and makes promotion
a deterministic, reviewable operation.

### III. Workflow Idempotency

Every Databricks workflow and notebook task MUST be idempotent: re-running the same job
with the same inputs MUST produce the same outputs without side effects.

- Tasks that write data MUST use overwrite, merge, or upsert semantics; append-only
  writes require explicit justification in the spec.
- Intermediate checkpoints and Delta table versioning SHOULD be used to support safe
  retries and partial-failure recovery.
- Workflow parameters MUST be declared explicitly; undeclared global state is prohibited.

**Rationale**: Databricks jobs frequently retry on transient failures. Non-idempotent
pipelines corrupt data silently; idempotency makes retries safe by design.

### IV. Test-First Data Pipelines

Transformation logic MUST have unit tests written and reviewed before implementation
begins. Integration tests against a `dev` workspace MUST pass before a PR can merge.

- Unit tests for notebook/library logic MUST be runnable locally without a live cluster
  (mock or fixture data).
- Integration tests MUST deploy to the `dev` target via DAB and execute at least one
  end-to-end workflow run.
- Test coverage for transformation functions MUST be ≥ 80%; new untested paths require
  explicit sign-off.

**Rationale**: Data bugs are expensive and silent. Early test investment prevents
production data quality incidents and makes refactoring safe.

### V. Observability & Alerting

Every production workflow MUST have failure alerting configured. Tasks MUST emit
structured logs with job_run_id, task_key, and record counts at entry and exit.

- Workflow-level email or webhook alerts MUST be configured in the bundle for `prod`
  targets on failure and on SLA breach (run duration threshold).
- Task-level metrics (rows read, rows written, rows rejected) MUST be logged to a
  dedicated audit Delta table per workflow.
- Dashboards or monitoring queries MUST be included in the bundle as a `dashboards`
  resource or referenced in `resources/monitoring.yml`.

**Rationale**: Databricks workflows run unattended; silent failures cause downstream
data trust issues. Baked-in observability means issues are caught before users notice.

## Deployment Policy

- `databricks bundle validate` MUST pass with zero errors before any PR is opened.
- `databricks bundle deploy` to `prod` MUST only be triggered from the CI/CD pipeline
  (GitHub Actions / Azure DevOps); no local `prod` deploys are permitted.
- Bundle schema version MUST be pinned in `databricks.yml`; upgrades require a dedicated
  PR with a migration note.
- Destructive bundle operations (`bundle destroy`) against `staging` or `prod` require
  two-person approval and MUST be documented in the incident log.

## Development Workflow

- Every feature MUST be developed on a feature branch following `###-feature-name`
  convention and reviewed via pull request before merging to `main`.
- PR gate checklist:
  1. `databricks bundle validate` passes.
  2. Unit tests pass locally.
  3. Integration tests pass against the `dev` target.
  4. Constitution Check in `plan.md` is completed with no unresolved violations.
  5. At least one peer review approval.
- Notebooks used as workflow tasks MUST NOT contain exploratory/scratch code; they MUST
  be parameterized, logged, and testable entry points only.
- Shared utilities MUST be packaged as Python wheels or Databricks libraries, not
  copied between notebooks.

## Governance

This constitution supersedes all other development practices for this project. Any
deviation from its principles requires:

1. A written justification added to the `Complexity Tracking` table in `plan.md`.
2. Approval from the project lead before implementation begins.
3. A follow-up ticket to remove the deviation when conditions change.

Amendments to this constitution MUST:

- Increment the version according to semantic versioning rules (see header).
- Update `LAST_AMENDED_DATE` to the amendment date.
- Be accompanied by a PR that propagates changes to affected templates.

All PRs and code reviews MUST verify compliance with these principles. Complexity MUST
be justified; when in doubt, choose the simpler path.

**Version**: 1.0.0 | **Ratified**: 2026-04-16 | **Last Amended**: 2026-04-16
