# Research: Pattern, Anomaly, and Novelty Detection

## Compatibility, delivery, and testing

- **Decision**: Add a `logsense-pattern` CLI in the existing Python 3.13 package. Reuse shared envelope parsing, precise JSON encoding, live settings, stream orchestration and diagnostics, and Kafka transport. Use the same stateful analyzer and ordered inputs for preview and live operation. Add no dependencies.
- **Rationale**: The [Epic 4 delivery contract](../004-noise-repetition-analysis/contracts/cli-delivery.md) already specifies confirmed dispositions, replay, and broker-free preview. Reusing the runtime preserves keys and retry semantics. The standard library provides bounded collections, hashing, and exact rational comparisons. Existing pytest, JSON Schema and Kafka test tooling can exercise the contracts.
- **Alternatives considered**: A separate consumer and publisher would duplicate checkpoint and shutdown logic. An inference service or external state store would add dependencies without addressing the deterministic first release. Comparing unordered samples would not verify stateful decisions.

## State isolation and limits

- **Decision**: Give each detector its own bounded scope state. Store counts and comparison inputs, not event bodies; plan each observation and closure against a single detector, then commit that detector's changes together. Use a fixed-width window and lateness relationship to bound open windows before a scope is admitted. On a new scope/group capacity refusal, keep established state and surface the refusal; unexpected errors fail processing rather than pretending to be analyzed.
- **Rationale**: Scope activity can close an existing group's window even if the carrier is of another type. Giving admitted scopes predictable window capacity keeps a routine limit from converting a missed observation into a decrease. Planning a detector's update before applying it prevents partial state updates; confirmed stream progress remains a separate concern.
- **Alternatives considered**: A global mutable accumulator would let one detector's failure affect others. Copying all process state for each input would be expensive and unnecessary. Unbounded materialization of empty or pending windows violates resource guarantees.

## Coverage and bounded state

- **Decision**: Track complete windows only after a scope and, for frequency, a group has been established. A configured exact frequency group can become established on scope admission without a prior match. Never treat missing grouping evidence, expired history, or skipped catch-up as zero. Bound open windows, live scopes/groups, retained histories, empty-window catch-up, and findings per output. Apply expiry on the monotonic ingestion-time clock, never as an independent trigger for findings.
- **Rationale**: An observed zero requires a defined measurement interval; it does not prove availability or delivery upstream. Reserving bounded open-window capacity per admitted scope avoids later refusing a known group's observation while still claiming its count was zero. Empty-window gaps may be very large; retaining the newest bounded set and explicitly reporting omissions avoids a scan proportional to elapsed time. Retire closed-window frontiers conservatively when scopes expire so old arrivals cannot reopen them.
- **Alternatives considered**: Closing idle windows on wall time would make equivalent preview runs diverge and would confuse silence with a complete observation. Tracking every missing interval or a permanent per-scope tombstone would be unbounded. Silently evicting active groups would make metrics and novelty unreliable.

## Event-time progress and finalization

- **Decision**: Track the maximum accepted analysis timestamp independently for each detector and scope. Finalize a half-open window when that maximum reaches `window_end + allowed_lateness`; do not also subtract a watermark delay. Check the prior frontier before accepting an out-of-order event. Preview EOF and controlled stop do not invent a final clock tick or a carrier: supply real synthetic carrier inputs when testing closure.
- **Rationale**: [Flink's event-time concepts](https://nightlies.apache.org/flink/flink-docs-stable/docs/concepts/time/) explain why data-driven progress is a heuristic, not evidence that delayed input cannot exist. The [Kafka Streams discussion of stream time and grace periods](https://www.confluent.io/blog/kafka-streams-take-on-watermarks-and-triggers/) illustrates why grace delays final output and why waiting during silence cannot advance stream time. This feature uses only those concepts, not either streaming framework.
- **Alternatives considered**: Early plus revised findings would require retractions or downstream upserts. A global stream-time mark would close a quiet service based on events from another. An EOF-only flush would make preview differ from the live stream and could manufacture a decrease with no supporting observation.

## Baselines and comparisons

- **Decision**: Use fixed upper/lower thresholds or relative rules backed by configured values or a bounded rolling mean of prior eligible windows. Use exact counts and rational comparisons; round only reported measures. Evaluate all applicable rules before training; exclude flagged windows from rolling history by default. Keep baseline state local and begin warm-up anew on restart.
- **Rationale**: A current-window sample must not dilute its own deviation. Numeric comparisons that use rounded output can misclassify boundary cases. Zero reference values have no meaningful percentage or ratio; a separate fixed threshold can still provide a decision. A minimum absolute difference protects small positive baselines without a magic epsilon.
- **Alternatives considered**: Automatic learning could silently change expectations. Smoothing or model-based methods complicate reproducibility. Persistent learning and state migration are outside the first-release scope.

## Signature and pattern semantics

- **Decision**: Use ordered versioned keys from usable, allowlisted upstream fields; separate real values from fallback and unknown tokens. Keep novelty history per scope and a bounded loss indicator for disabled re-detection. Use configured percentage-point changes for distributions and mutually exclusive literal selectors for co-occurrence.
- **Rationale**: The [semantic contract](../003-semantic-understanding/contracts/semantic-event.md) distinguishes supported evidence from missing and disputed fields. Novel is a claim about retained observations. A sticky history-loss flag prevents a false first-seen claim when old records can no longer be distinguished without retaining them forever. Comparing proportions with a minimum usable denominator prevents a single sample from creating a finding. Requiring mutually exclusive selectors prevents one event from satisfying both sides of a co-occurrence.
- **Alternatives considered**: A seen-ever set is unbounded, and probabilistic membership makes exact, explainable decisions harder. Comparing raw text or using arbitrary cross-event sequences would exceed the approved scope.

## Event-carried findings

- **Decision**: Attach immediate novelty to the accepted observation and closed-window findings to the event that advances the relevant scope. Identify findings using detector, rule revision, scope/group, and finalized window (or the novelty episode's first event ID), independent of the delivery attempt. Keep bounded per-detector decision summaries; apply severity as a separate exact mapping with no assumed default.
- **Rationale**: The stage remains additive and needs no second publishing/checkpoint workflow. A finding ID represents a decision target, not a carrier event, so receipt of another record does not reissue closed findings. An explicit result with zero findings is distinct from a delayed or unavailable decision.
- **Alternatives considered**: Separate finding records require another delivery contract and timer semantics. Labeling all findings as incidents would conflate evidence with operator severity policy. A permanent emitted-ID set is unnecessary for deterministic finalized windows and retained novelty episodes.
