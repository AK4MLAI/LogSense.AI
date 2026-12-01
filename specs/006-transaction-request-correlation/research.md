# Research: Transaction and Request Correlation

## Delivery and compatibility

**Decision**: Compose the shared decoder, live configuration, transport, delivery loop, and offline preview as in the [pattern stage](../005-pattern-anomaly-novelty/contracts/cli-delivery.md). Reserve a single independently versioned `correlation` member. Checkpoint only after a confirmed disposition; use unchanged key bytes when present.

**Rationale**: The existing flow separates invalid input, successful enrichment, publication failure, and replay. It preserves precise decoded values and retries one prepared payload without applying enrichment again.

**Alternatives considered**: New envelope, separate group output topic, or custom retry loop. Each would create another compatibility or recovery contract without a requirement for it.

## Identifier sourcing and guardrails

**Decision**: Use explicit field paths, optional exact source selectors, strict string validation, and opt-in normalization. Reuse shared envelope and evidence semantics; use the existing RE2 dependency for optional whole-value validation. Produce references and provenance without normalized values in the added result.

**Rationale**: Cross-service correlation needs different field mappings without assuming a logging language or inventing request identifiers. Unrecognized or disputed enrichment stays intact but does not become evidence. Bounded string lengths and RE2 prevent arbitrary growth and unbounded pattern backtracking.

**Alternatives considered**: Guess from generic `id` or log text, silently coerce numeric identifiers, accept arbitrary extraction expressions, or copy raw evidence. These choices weaken traceability or data minimization.

## Group references and bounded lookup

**Decision**: Derive a group reference from the opening event ID and a non-reused run-local creation sequence. Keep bounded per-scope groups and rule-key posting lists, with a witness and provenance for each admitted key. Stage expiry, admission, and index updates before applying them. A decision-bearing key overflow refuses the new admission rather than truncating the lookup. Report history loss after expiry or eviction; decisions describe active retained state only.

**Rationale**: IDs based on keys alone repeat when a group reopens, and random IDs break reproducibility. A sequence avoids tombstones; including the opening event reduces collisions between unrelated runs but does not promise global identity. An index that silently drops a candidate can turn ambiguity into a false unique match. A retained key must not disappear merely because its member was omitted from the display summary.

**Alternatives considered**: Key-only or random references; scanning all member histories; retaining raw events; maintaining unbounded tombstones; or truncating postings. None meets the combined repeatability, state, and evidence requirements.

## Precedence and time

**Decision**: Evaluate explicit strong evidence first, preserve disagreements, and default to no assignment on conflicts. An explicit precedence policy may select one eligible candidate only; it cannot overrule trace or scope guards or copy rejected evidence into the winning group. A qualified time rule requires an explicit matching key and emits only a probable reference. Use observed timestamps and monotonic per-scope progress, check expiration before matching, and never revise previously emitted events.

**Rationale**: Picking a group by arrival or recency hides conflict. Copying a rejected alias lets subsequent events bypass the original decision. Time alone cannot establish belonging. Scope progress, strict candidate distance, and an inclusive expiration boundary make the same ordered fixture repeatable without wall time.

**Alternatives considered**: Automatic group merges; time-only association; matching after expiry for late inputs; and retroactive enrichment or background timers. These introduce unsupported certainty, inconsistent membership, or a separate publication contract.
