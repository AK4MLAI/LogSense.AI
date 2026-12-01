# Feature Specification: Operator and Enterprise Capabilities

**Feature Branch**: `main` (current branch; no feature branch created)

**Created**: 2026-12-01

**Status**: Draft

**Input**: Epic 8: Make the results of LogSense Epics 1-7 operationally accessible, observable, configurable, and reviewable without changing how those epics analyze events.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Review a finding and its evidence (Priority: P1)

As an incident investigator, I want to find the relevant analysis and inspect the observations for and against it, so I can decide what to investigate without mistaking a candidate cause for a fact.

**Why this priority**: Findings have limited operational value if investigators cannot find them, verify the evidence, or see the uncertainty.

**Independent Test**: Load synthetic pattern, correlation, and root-cause results from two environments, including a candidate with contrary evidence, a later assessment for the same operation, and evidence with different access and retention states. Use a finding-review account to search and inspect the results.

**Acceptance Scenarios**:

1. **Given** retained results with overlapping timestamps and scopes, **When** I combine supported filters and page through the results, **Then** I see only authorized matches in the documented order, with no gaps or duplicate entries while the result set is unchanged. Finding details show the scope and time, supplied severity and status, and applicable pattern, correlation, cause, and recovery information.
2. **Given** an upstream candidate with a confidence or strength label, a conflicting observation, and a separate recovery assessment, **When** I open its detail, **Then** I can distinguish observations from inferences, see the original qualification and both sides of the evidence, and read recovery separately from cause. A later assessment does not overwrite the retained earlier assessment.
3. **Given** evidence that is retained, expired, missing, or not authorized for my account, **When** I follow its reference, **Then** retained, authorized evidence resolves to the correct record. Authorized viewers see a missing or expired indication when the reason is known and an unavailable indication otherwise. Unauthorized viewers receive no restricted values or confirmation that a restricted record exists.

---

### User Story 2 - Diagnose the pipeline without confusing it with application health (Priority: P1)

As an on-call operator, I want to know whether LogSense is ready and keeping up, so I can distinguish an analysis outage or data delay from an incident in a monitored application.

**Why this priority**: Responders must be able to tell the difference between no findings and missing or stale analysis.

**Independent Test**: Run healthy, idle, starting, degraded, and recovering conditions against a synthetic event stream. Interrupt a required dependency, delay result intake, and independently surface an application finding.

**Acceptance Scenarios**:

1. **Given** an application failure finding and a pipeline that is processing normally, **When** I inspect the operator capability, **Then** pipeline health is separate from application findings. Status shows readiness, component and dependency state, measured processing activity, and the time of the last successful processing when known.
2. **Given** a running process that cannot reach a required dependency, **When** I inspect status, **Then** it is live but not ready, the dependency failure is identifiable, and stale or unavailable observations are not presented as current or as zero. A healthy idle pipeline is distinguishable from one whose result intake is delayed.
3. **Given** a storage, result intake, query, retention, or diagnostics failure, **When** it occurs, **Then** it produces a safe, actionable diagnostic and affected requests or views show an error or degraded state rather than a false success. Upstream analysis continues independently of operator-side failure; after recovery, available backlog is processed and any known unrecovered gap is visible.

---

### User Story 3 - Change settings and operate LogSense safely (Priority: P1)

As a deployment administrator, I want to review the active configuration, validate a proposed revision, and activate it through a documented lifecycle, so I can operate LogSense without silently changing analysis behavior or losing oversight of changes.

**Why this priority**: Invalid settings or untraceable administrative changes can interrupt operations and undermine trust in results.

**Independent Test**: Use synthetic settings and accounts with different grants to inspect the active revision, attempt an unauthorized change, validate an invalid and a valid candidate, activate the valid revision at restart, and stop with pending work. Review health, configuration, and audit records.

**Acceptance Scenarios**:

1. **Given** a valid active revision, **When** I submit settings with an invalid field or unsupported value, **Then** validation identifies the setting and safe corrective information, the candidate cannot become active, and the active revision remains unchanged. If no valid configuration exists at startup, the capability does not report ready.
2. **Given** a validated revision, **When** I activate it through the approved lifecycle, **Then** the old revision remains active until the documented restart, the new revision is identifiable only after successful activation, and the outcome is recorded. The operator can determine how the change affects existing analysis state and how to restore the previous valid revision after failure.
3. **Given** an anonymous user, a status-only operator, a finding reviewer, and a configuration administrator, **When** they attempt protected actions, **Then** only explicitly granted capabilities succeed. Administrative attempts produce audit outcomes without copying sensitive settings or evidence into the record.
4. **Given** a controlled shutdown with pending work, **When** the administrator requests a stop, **Then** new work is no longer accepted by the stopping capability, pending work has the documented bounded opportunity to finish, and unfinished work is reported without a false completion.
5. **Given** the required audit record cannot be captured, **When** an administrator requests a configuration change, **Then** the change does not take effect and the administrator receives an explicit failure.

---

### User Story 4 - Govern retention and approved delivery (Priority: P2)

As a deployment administrator, I want to control how long operational data remains available and to enable external delivery only when approved, so LogSense can fit the deployment's data policies without putting core processing at risk.

**Why this priority**: Investigation depends on predictable evidence availability; notification failures and unauthorized disclosure should not become pipeline incidents.

**Independent Test**: Set short, distinct retention periods against a controlled clock. If an integration is approved, use a test destination, replay an eligible notification, and simulate destination failure without stopping upstream analysis.

**Acceptance Scenarios**:

1. **Given** a finding, an evidence record, and an audit record with different configured expiry times, **When** each reaches its expiry, **Then** it is no longer retrievable through the operator capability, eligible for cleanup per policy, and any still-visible finding pointing to expired evidence shows that limitation to authorized viewers.
2. **Given** no approved destination, **When** findings are produced, **Then** no external delivery occurs. If an approved destination is configured and enabled, only approved data is delivered; replay within the documented suppression window does not repeat a confirmed notification. A failed delivery is visible and follows bounded retries without stopping core processing.

### Edge Cases

- An optional upstream field that is not supplied stays absent or is labeled as not provided; missing severity, evidence, status, or recovery information is not synthesized. An unsupported or malformed result is reported separately from a valid result with no finding.
- Replayed results do not multiply findings; distinct upstream observations and later snapshots remain separate. An invalid filter, unsupported search field, or invalid page request yields an explicit error. No matches is not an error and does not imply the pipeline is healthy.
- If an optional diagnostic is unsupported, it is not shown as a zero reading. Unavailable or stale readings are identified without treating the monitored application as unhealthy.
- Evidence can expire between opening a finding and following its reference. Evidence outside the deployment's scope of access cannot be disclosed through list counts, error text, or reference details.
- A configuration that cannot be activated or an administrative operation that cannot be audited must not be reported as successful. A process stopped by an external failure is not presented as a completed controlled shutdown.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The operator capability MUST accept supported results from configured analysis sources. The root-cause and recoverability output is the primary first-release source; pattern, anomaly, novelty, and correlation findings MUST be viewable when carried in supported results. Independently configured upstream result sources MAY supplement the primary source. The capability MUST preserve the upstream identity, record version, and evidence references; repeated delivery of the same upstream result MUST NOT create another visible entry or merge distinct snapshots. Malformed or unsupported results MUST follow the documented failure policy and MUST NOT be displayed as valid findings. (Story 1)
- **FR-002**: Authorized users MUST be able to retrieve a finding list and details. Details MUST preserve upstream values where supplied: type, status, severity, application, service, component, environment, event or analysis window, correlation or operation scope, pattern evidence, candidate causes, confidence or strength, recovery assessment, and supporting and contradicting references. The presentation MUST distinguish observed facts from inferences, retain uncertainty, present recovery separately, and never label a candidate cause as confirmed. The same workflows MUST work for supported results regardless of the originating application's language. (Story 1)
- **FR-003**: Finding queries MUST combine filters for time range, application or service, component, environment, finding type, severity, finding status, correlation group, root-cause analysis status, and recovery status where the fields are supplied. A field filter matches only results with an applicable value. Queries MUST enforce a documented default and finite maximum page size, use deterministic order and continuation for unchanged results, reject unsupported filters and invalid page requests explicitly, and distinguish no results from query failure. Arbitrary search of raw message text is out of scope. (Story 1)
- **FR-004**: A finding's evidence references MUST resolve to the original supporting or contradicting records when retained and authorized. Authorized viewers MUST see missing or expired evidence distinguished when known, and otherwise see that it is unavailable. Access policies MUST apply to list results, counts, finding details, evidence references, and event fields, without disclosing the existence or contents of restricted records to unauthorized viewers. (Story 1)
- **FR-005**: The capability MUST distinguish liveness from readiness during startup, normal operation, and shutdown. It MUST report configuration validity and the status of required event transport, required result storage, and critical components relevant to operator workflows. Pipeline health MUST be shown separately from findings about monitored applications. A failure of an optional service MUST NOT by itself make core analysis unready. (Story 2)
- **FR-006**: The operational view MUST expose input and completed output counts, processing rate, processing and publication failures, delay or backlog relative to available inputs, last successful processing time when known, and active configuration revision. For stages that report bounded state, it MUST also show usage relative to capacity and eviction counts. Each reported measurement MUST have a documented scope and measurement interval or freshness rule. Unsupported measures MUST be identified as unsupported or omitted with documentation; missing or stale observations MUST NOT look like zero or current health. (Story 2)
- **FR-007**: Result intake, storage, query, retention, diagnostic, and integration failures MUST surface with an affected operation, failure category, and a safe troubleshooting reference where available. Operational records MUST also cover lifecycle transitions, configuration validation, processing and publication failures, and reported capacity and eviction events. Failure responses MUST be distinguishable from empty results or success, and logs and responses MUST omit secrets, unrelated raw log contents, and sensitive fields not permitted by policy. (Stories 2-4)
- **FR-008**: Finding queries, data cleanup, and external delivery MUST be bounded and MUST NOT block upstream analysis when operator components are slow, unavailable, or under load. Result intake MUST use the established delivery, retry, and invalid-result policy, and MUST NOT report progress for unconfirmed work as complete. After an interruption, retained results MUST be recoverable within the available source history, while detected gaps outside that history MUST be reported rather than silently presented as complete coverage. (Stories 1 and 2)
- **FR-009**: Authorized administrators MUST be able to inspect sanitized effective settings and active revision, stage a versioned candidate, and validate it before activation. Validation MUST identify invalid fields, unsupported values, and unmet requirements without disclosing secrets. Scope includes operator settings and the supported upstream settings managed by the deployment, without adding or changing analysis rules of its own. Invalid candidates MUST NOT displace a valid active revision; initial startup without valid settings MUST remain unready. Secrets MUST use approved secret references, not plaintext in ordinary settings or values returned to operators. (Story 3)
- **FR-010**: The capability MUST support documented startup, controlled shutdown, and restart-based activation of validated revisions. Revision changes MUST NOT silently alter running analysis. Instructions MUST identify the effects of state-changing settings on grouping, baselines, correlation, and analysis history, and how to restore the last valid revision. Shutdown MUST stop accepting new work for the stopping capability, give pending work a documented finite grace period, and report unfinished work. (Story 3)
- **FR-011**: Protected operations MUST authenticate the caller using the deployment's approved identity mechanism and check authorization for each requested action, including direct requests. Deployments MUST be able to assign permissions separately for status, findings and evidence, configuration, and lifecycle administration, and for integration management where enabled. Unknown identities and unspecified permissions MUST be denied; denied requests MUST NOT expose protected data. (Stories 1-4)
- **FR-012**: The approved administrative workflow MUST audit accepted and rejected actions for configuration staging, validation and activation, lifecycle administration, and integration or access-control changes where managed. Each audit record MUST identify actor, action, timestamp, target, and outcome; use the authenticated user or attributable service identity when known and record unknown otherwise. Changes that require audit MUST NOT take effect if a required audit record cannot be captured, and the failure MUST be reported. Audit records MUST be access-controlled and MUST NOT contain secrets or raw evidence. (Stories 3 and 4)
- **FR-013**: Deployments MUST define finite retention for findings, evidence made available by this capability, audit records, and other operational records, within approved policy. Retention MUST control visibility at expiry and cleanup MUST follow the documented schedule; cleanup failures MUST be observable. Findings and evidence MAY expire independently; retention MUST NOT alter upstream source records, and historical findings MUST remain distinguishable from current operational state. (Stories 1 and 4)
- **FR-014**: External integrations MUST be disabled unless explicitly approved and configured. For each approved integration, document eligible inputs, permitted outputs, destination, delivery status, retry limits, and the duplicate-suppression window. Record delivery outcomes; isolate failures from core analysis; and prevent repeated confirmed notifications for the same finding occurrence and destination within that window. Raw sensitive log content MUST NOT be sent without explicit approval. No specific destination or provider is required in the first release. (Story 4)
- **FR-015**: The release MUST include installation, upgrade, configuration, activation and rollback, startup and shutdown, status and metrics interpretation, finding and evidence review, access control, audit, retention, and troubleshooting instructions. Automated unit and end-to-end verification MUST cover the required behaviors and failure cases using synthetic records, controlled times, and controlled dependencies without production logs or an external inference service. Approved integrations, if any, MUST also be tested for delivery, failure isolation, and restricted content. (Stories 1-4)

### Key Entities

- **Finding**: A versioned upstream result or distinct finding within it, with identity, scope, time, type, status, and any confidence or recovery assessment supplied upstream.
- **Evidence Reference**: An association to an upstream record that supports or contradicts a finding, with availability and access determined independently of the finding.
- **Operational Status**: A time-qualified view of liveness, readiness, component and dependency status, supported metrics, and current configuration revision, separate from application findings.
- **Configuration Revision**: A versioned set of supported settings with validation and activation outcomes; an active revision is distinct from a staged candidate.
- **Access Grant**: A deployment assignment that permits an identity to use specified operator capabilities and permitted data.
- **Audit Record**: A record of a relevant administrative action and outcome, with actor, timestamp, and target.
- **Retention Policy**: The deployment's authorized availability and cleanup periods for findings, evidence, audit, and operational records.
- **Integration Delivery**: An authorized transfer to an approved destination, with eligible data, attempt outcomes, and duplicate-suppression status.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: With 1,000 distinct synthetic findings spanning the supported result types and later snapshots, plus repeated deliveries of those results, 100% of authorized matching findings are retrievable exactly once across an unchanged paginated search. All retrieved details preserve the upstream status and qualification; all retained, authorized evidence references in the fixture resolve to the correct source record. No candidate is displayed as confirmed.
- **SC-002**: From a retained set of 10,000 synthetic findings, at least 95 of 100 finding-list or detail requests, including combined filters and continuation requests, return the requested results within 2 seconds on the documented first-release reference deployment. This baseline does not promise a production capacity limit.
- **SC-003**: In a controlled exercise covering startup, healthy idle operation, application failure, backlog, required dependency loss, and recovery, each condition is distinguishable within the documented status refresh interval. Injected operator storage and query outages, and external delivery outages if an integration is approved, do not interrupt upstream processing of 1,000 test events; resulting degraded status and any known gap are visible.
- **SC-004**: All invalid configuration and unauthorized requests in the release acceptance suite are rejected without a change to the active revision or disclosure of restricted data. Each audited scenario records the expected actor (or explicitly unknown actor), action, timestamp, target, and outcome. A valid revision becomes active only through the documented restart.
- **SC-005**: Every record in the controlled retention exercise becomes unavailable at its configured expiry; retained findings distinguish expired evidence when known. A disabled integration sends zero notifications; where a destination is approved, repeated delivery attempts for an already confirmed notification do not create an additional notification within the configured suppression window.
- **SC-006**: At least 4 of 5 representative operators, using only the supplied operating instructions and no facilitator help, can distinguish a pipeline issue from an application finding, locate supporting or contradicting evidence for a candidate, and correctly describe its uncertainty and recovery status within 5 minutes each.

## Assumptions

- The first release is single-deployment and uses one supported operator workflow surface; there is no promise of a dedicated web UI or multiple surfaces. Planning selects the surface, placement, and storage based on the workflows, reusing approved capabilities when they meet the requirements.
- The shared event model and the outputs of Epics 1-7 are stable enough to identify results and their evidence. [Pattern and anomaly analysis](../005-pattern-anomaly-novelty/spec.md) and [correlation](../006-transaction-request-correlation/spec.md) supply earlier findings and relationships; [root-cause and recoverability analysis](../007-root-cause-recoverability/spec.md) supplies hypotheses and assessments. Epic 8 makes these reviewable; it does not re-run analysis, join unrelated evidence, or repair missing upstream history.
- Approved deployment identity, secret handling, data-access policy, and existing processing and retry conventions are available. Deployment owners choose policy-compliant retention periods and approve any external destinations or separately collected upstream sources. Planning documents the reference deployment, expected volume, status freshness, and supported metrics without treating unknown telemetry as measured.
- Restart-based activation uses the approved deployment administration workflow; an in-product editor and runtime reload are not required. Existing analysis behavior and deployment-specific configuration ownership remain unchanged.
- No multi-tenant isolation, billing, licensing, or usage metering is included. This release does not replace monitoring or incident-management products, store unbounded raw logs, execute remediation (including service restarts or transaction resubmission for monitored applications), or add machine learning, generated incident explanations, retrieval-augmented generation, or vector search. Any such expansion requires separate approval.
