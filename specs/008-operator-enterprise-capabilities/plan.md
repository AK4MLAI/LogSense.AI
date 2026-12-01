# Implementation Plan: Operator and Enterprise Capabilities

**Branch**: `main` (Git) | **Spec Kit feature**: `008-operator-enterprise-capabilities` | **Date**: 2026-12-01 | **Spec**: [spec.md](./spec.md)

**Input**: Epic 8 specification resolved through the active feature directory.

## Summary

Add a separately deployed operator service to the existing LogSense package. It reads `logs-root-cause-analyzed` through its own consumer group and projects versioned, policy-filtered findings and evidence into SQLite. A single authenticated HTTP interface provides finding review, pipeline status, and audited administration. A deployment supervisor applies validated settings at controlled startup only. The operator service does not publish to analysis topics, run analysis rules, or remediate monitored systems.

## Technical Context

**Language/Version**: Python 3.13 or later, matching the package. Windows x64 is the reference deployment.

**Primary Dependencies**: Reuse `confluent-kafka`, `PyYAML`, `simplejson`, and the stdlib SQLite driver. Plan a separate `operator` extra with FastAPI, Uvicorn, and `PyJWT[crypto]`; `pytest` and the existing schema tools for tests. The package's existing commands do not depend on the operator extra.

**Storage**: Local SQLite WAL databases for projections and the separate control/audit journal, with durable commits before Kafka checkpoint confirmation. Keep no complete event archive. Keep retention, index, schema upgrade, backup, and file-access rules in the contracts.

**Testing**: Broker-free synthetic input, controlled clocks, real temporary SQLite files, signed test tokens, and HTTP/config/lifecycle tests; live Kafka isolation and replay tests; bounded-query benchmark and timed operator handoff. No external IdP or destination is required for the reference validation.

**Target Platform**: Windows x64, single operator supervisor and API instance, one analysis result consumer group, and a dedicated local Kafka broker for validation. Non-local operation requires approved TLS, identity, network, and storage policies.

**Project Type**: A service within the existing Python package; versioned HTTP/JSON is the sole operator workflow surface. A foreground console entry point is used to host, not to bypass, the API.

**Performance Goals**: SC-002 reference: at least 95 of 100 successful requests complete within two seconds with 10,000 retained synthetic findings. Default 50 and maximum 200 entries per page, a 31-day maximum query range, a two-second database work deadline, and a 10-second default shutdown grace. Health samples every five seconds; transition visibility within a 15-second freshness bound. Measure on Windows x64 with at least four logical cores, 8 GiB RAM, local SSD, loopback HTTPS and Kafka; record actual host and fixture details. This is not a production capacity claim.

**Constraints**: Keep prior pipeline contracts and delivery semantics. No raw text copy or raw-message search, inferred causality, fabricated telemetry, hot reload, general command execution, integration destination, multi-tenancy, ML/LLM/RAG, or new external storage system. Authenticate every endpoint, filter data before pagination, and never leak restricted evidence through links or error distinctions.

**Scale/Scope**: One configured final result source in the reference deployment. Normalize earlier findings from its embedded supported enrichments; independent upstream sources are deferred. The optional managed upstream configuration adapter is for Epic 7 only; otherwise report external components from configured telemetry. Approval and work for any future outbound connector remain separate.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Before research: Pass.** The [constitution](../../.specify/memory/constitution.md) is an unratified template with no project-specific mandates. Apply the spec's gates for unchanged upstream analysis, protected access, safe evidence, bounded operation, durable audit, and explicit failure reporting.
- **After design: Pass.** The [intake contract](./contracts/result-intake.md) preserves independent pipeline delivery and durable replay. The [data model](./data-model.md) and [API contract](./contracts/operator-api.md) preserve uncertainty, limit disclosure, and bound work. The [control contract](./contracts/deployment-control.md) requires authorization and audit before managed effects. The [quickstart](./quickstart.md) covers SC-001 through SC-006. No exceptions or unresolved design clarifications.

## Project Structure

### Documentation (this feature)

```text
specs/008-operator-enterprise-capabilities/
|-- spec.md
|-- plan.md
|-- research.md
|-- data-model.md
|-- quickstart.md
`-- contracts/
    |-- operator-api.md
    |-- result-intake.md
    `-- deployment-control.md
```

### Source Code (repository root)

```text
pyproject.toml                          # Operator extra and service entry point
README.md                               # Installation and operating-guide links
src/logsense_agent/
|-- event_codec.py                      # Reuse base-envelope parsing
|-- stream_config.py                    # Reuse transport settings validation
|-- identity/transport.py               # Reuse checkpoint and quarantine behavior
|-- stream_runtime.py                   # Reuse report counters; opt-in host hooks only
|-- root_cause/                         # Use existing settings loader; gated host adapter if managed
`-- operator/
    |-- cli.py
    |-- api.py
    |-- access.py
    |-- projection.py
    |-- intake.py
    |-- store.py
    |-- status.py
    `-- control.py
tests/
|-- unit/test_operator_projection.py
|-- unit/test_operator_store.py
|-- unit/test_operator_api.py
|-- unit/test_operator_control.py
|-- unit/test_operator_status.py
|-- integration/test_operator_kafka.py
|-- integration/test_operator_acceptance.py
`-- fixtures/operator/
```

**Structure Decision**: Put the operator host, admission/projection, authorization, read model, and deployment control in one optional package module. Reuse shared codecs and broker behavior without forcing the publish-an-enrichment runtime on a read-side consumer. Keep HTTP requests and maintenance out of the pipeline and use separate bounded execution lanes for intake, queries, and admin work.

## Design and delivery sequence

1. Establish safe supported-block projection, stable identities, evidence linking, durable disposition, and bounded retention. Verify replay, expiry, and uncertain checkpoint boundaries (FR-001, FR-004, FR-008, FR-013).
2. Provide typed and versioned query/status contracts with deny-by-default authorization, policy-safe responses, and deterministic pagination. Verify direct requests, cross-scope references, and the query baseline (FR-002 through FR-007, FR-011).
3. Implement restart-only configuration, immutable revisions, supervisor lifecycle, and durable audit. Verify denied requests, failure truthfulness, and rollback without changing analysis semantics (FR-009, FR-010, FR-012).
4. Prove isolation and zero default external delivery; add release acceptance and upgrade/operating documentation (FR-008, FR-014, FR-015; SC-001 through SC-006).

## Complexity Tracking

No constitution violations or exceptions. Local persistence and a separate control journal are needed for replay, independent retention, and audit-before-effect; they are embedded, not new services.
