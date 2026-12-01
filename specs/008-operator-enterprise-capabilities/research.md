# Phase 0 Research: Operator and Enterprise Capabilities

## R1. Operator surface and service boundary

**Decision**: Provide a separately supervised, versioned HTTP/JSON API with FastAPI/Uvicorn as an optional install. Keep a single Windows-reference server instance; offload bounded database and broker work from the server event loop. The service entry point starts the host, not an administrative data bypass.

**Rationale**: A service provides a consistent authorization boundary for searches, evidence, and administration. The separately owned result consumer can fail, lag, or stop without calling back into analysis. No first-release UI or new deployment language is required. A direct CLI would need access to protected local data and would not by itself enforce caller-specific views.

**Alternatives considered**: A web UI plus an API (additional surface and no first-release requirement), a CLI over direct files (no shared security boundary), and embedding handlers in an analysis process (creates an avoidable failure dependency). See [FastAPI deployment concepts](https://fastapi.tiangolo.com/deployment/concepts/) and [Uvicorn settings](https://www.uvicorn.org/settings/).

## R2. Persistence, queries, and retention

**Decision**: Use stdlib SQLite on a local disk, WAL with `synchronous=FULL`, one write/checkpoint owner per database, independent read-only connections, and separate projection and administrative journals. Require a SQLite build with the [WAL-reset fix](https://sqlite.org/wal.html#the_wal_reset_bug) before live operation; the current local Python 3.13.7 reports SQLite 3.50.4 and is below that floor. Use an indexed keyset search with finite range, response, concurrency, and time limits. Keep retention anchored to immutable upstream times and retain no complete raw-event archive.

**Rationale**: Kafka replay cannot efficiently provide structured, paginated searches or independent evidence retention. SQLite provides local transactions and concurrent readers without a new external service. Persist partition progress with the projection before confirming the existing Kafka checkpoint; after a backup restore, detect a broker offset ahead of durable local progress rather than skipping entries. Use short transactions; WAL checkpointing is maintenance, not a second ingest acknowledgement. Authorization belongs in the indexed query, not after paging.

**Alternatives considered**: A broker-only scan (unbounded work and coarse retention), flat files (no transactional indexing), and a new SQL or search service (not established for this pilot). See [SQLite durability settings](https://sqlite.org/pragma.html#pragma_synchronous), [keyset queries](https://sqlite.org/rowvalue.html#scrolling_window_queries), and the [shared Kafka checkpoint contract](../002-identity-sensing/contracts/delivery.md).

## R3. Projection and evidence provenance

**Decision**: Consume the final enriched stream with an independent group. Recognize entity keys and versions defined by the upstream contracts; normalize each supported enrichment independently. Select only explicitly approved fields and preserve role, origin, qualifiers, and upstream occurrence references. Resolve evidence by exact source and event identity, not by timestamp or correlation similarity.

**Rationale**: The [root-cause contract](../007-root-cause-recoverability/contracts/root-cause-event.md) preserves earlier additions on the carrier and distinguishes cause status from recovery. The [pattern contract](../005-pattern-anomaly-novelty/contracts/pattern-event.md) supplies a native finding identity that may outlive a carrier. The [correlation contract](../006-transaction-request-correlation/contracts/correlation-event.md) supplies a run-local group and explicit witness references, not a durable operation key. One stream covers normal first-release provenance without cross-stream joins or duplicate ingest. A changed assessment on a distinct carrier remains historical, not an update to a guessed incident record.

**Alternatives considered**: Ingest each stream separately (optional later, requires explicit lineage and duplicate policy), infer links from shared trace or time (incorrect), and persist full envelopes (unnecessary exposure and storage).

## R4. Identity, authorization, and protected diagnostics

**Decision**: Use deployment-issued short-lived signed bearer tokens over verified TLS. Verify with a locally provisioned public key set, fixed RS256, explicit issuer and audience, and required time and subject claims. Map verified principals to local capabilities and data scopes that are not taken from request-supplied roles or proxy headers. Protect readiness and liveness as well as operator data; use a probe-only service principal.

**Rationale**: The project has no application account store. Local verification avoids adding an IdP network dependency to each request. Signing stays with the approved issuer; the reference deployment uses ephemeral test identities rather than a second production authentication path. Keep transport access, content visibility, and administrative grants distinct.

**Alternatives considered**: Shared API keys (weak attribution), proxy identity headers (requires a separate authenticated trust boundary), and per-request remote token introspection (unneeded availability dependency for the selected token type). See [RFC 8725](https://www.rfc-editor.org/rfc/rfc8725), [RFC 9068 validation](https://www.rfc-editor.org/rfc/rfc9068.html#section-4), and [PyJWT usage](https://pyjwt.readthedocs.io/en/stable/usage.html).

## R5. Restart, audit, and operational status

**Decision**: Stage immutable sanitized revisions, preflight through existing loaders, and apply through a supervised stop/start boundary. Journal request, authorization, preflight, and startup outcome; never change pointers or release a prepared runtime without its required durable audit. Use the existing Epic 7 validator for an explicitly managed analysis stage only. Gather status from local dependency checks, consumer positions, and bounded trusted stage reports.

**Rationale**: Prior stages load configuration on launch and keep bounded run-local analysis state. An independently restarted operator service must not reset that state. Explicit lifecycle intent, idempotent retries, an auditable release boundary, and separate readiness avoid reporting a successful change merely because a restart was requested. Use sanitized typed facts rather than opening raw logs. A dead stage, idle stage, and unavailable reporter are different conditions.

**Alternatives considered**: Hot edits (changes state mid-window), arbitrary remote commands (unbounded authority), a separate audit file and mutable config pointer (not atomic), using request timeout or absence of failures as readiness (unreliable), and exporting all raw reports to operators (unnecessary disclosure). See [SQLite atomic commit](https://sqlite.org/atomiccommit.html), [OWASP audit logging guidance](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html), and [Epic 7 lifecycle and reporting](../007-root-cause-recoverability/contracts/cli-delivery.md#reporting).

## R6. Release envelope and optional delivery

**Decision**: Measure one Windows x64, single-instance deployment using Kafka isolation tests and a 10,000-finding query exercise. Ship no outbound connector, no delivery queue, and no notification code path by default. Keep the requirements for a separately approved integration explicit.

**Rationale**: The spec requires usable operator workflows and measurable acceptance, not a speculative provider. Zero delivery is verifiable without credentials or network calls. Any later connector must have bounded retries, duplicate suppression, configured data approval, and separate failure handling before activation.

**Alternatives considered**: Adding a generic webhook before approval (unneeded outbound surface and delivery semantics), assuming all upstream telemetry is available (misleading), and committing to a production throughput or retention SLA before deployment sizing (unsupported).
