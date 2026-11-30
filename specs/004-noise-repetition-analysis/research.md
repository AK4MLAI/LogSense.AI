# Research: Noise and Repetition Analysis

## Window and time semantics

- **Decision**: Track one UTC epoch-aligned, half-open window per group, default 60 seconds. Prefer the upstream parsed application timestamp and allow a 30-second future-skew margin over ingestion time; fall back to ingestion time by default. Include the current observation in the exact count. Use count divided by the full window duration as the window rate.
- **Rationale**: Fixed boundaries give exact, testable counts without retaining each occurrence. The upstream [event envelope](../001-agent-log-ingestion/contracts/event-envelope.md) distinguishes application time from ingestion time. Taking the minimum and maximum accepted timestamps handles in-window disorder without backfill. Ignoring arrivals in an older window while the group's state exists avoids reopening a closed count.
- **Alternatives considered**: A rolling window would require per-occurrence history or approximation. Processing-time windows would change historical grouping between live and preview. Dividing by the elapsed time between first and last observations produces undefined or misleading results for a new group or observations with the same timestamp.

## Bounded, run-local state and deterministic preview

- **Decision**: Keep only one aggregate and one expiry entry per tracked group. Default to 10,000 groups and 300 seconds of inactivity. Advance a logical observation clock using the maximum valid `ingested_at` seen in the run; expire inactive groups before each observation. Refuse admission at capacity instead of evicting an active group. State is empty on start and is not rebuilt on partition assignment.
- **Rationale**: Compacted aggregates and an activity-ordered index bound retained state even for one noisy group. The ingestion-time watermark separates expiry from application-time clock skew and keeps replay and broker-free preview reproducible with the same event sequence and initial state. Expiry is evaluated when input advances the clock, not as a wall-clock idle timer.
- **Alternatives considered**: Wall-clock expiry would make batch preview diverge from the same historical live input without a second scheduling interface. LRU eviction hides the capacity limit and unpredictably loses active counts. A durable or distributed store would introduce recovery and ordering guarantees outside this epic.

## Group keys and evidence

- **Decision**: Use typed, ordered dimension entries and a versioned SHA-256 digest. Distinguish missing markers from literal values and record missing separately from omitted dimensions. Read resolved Identity 1.0 fields and undisputed Semantic 1.0 values from their existing contracts; allow useful partial enrichment.
- **Rationale**: Canonical encoding avoids delimiter and missing-marker ambiguities. A digest makes the external identifier fixed length without exposing message text in the identifier. Evidence can refer to fields, rule IDs, and metrics without duplicating raw text. A group ID is not a confidentiality control.
- **Alternatives considered**: Concatenating raw values risks collisions between field boundaries and leaks text. Keying only by text conflates different configured contexts. Strictly validating the entire enrichment would discard usable values absent from otherwise valid optional sections.

## Bounded message normalization

- **Decision**: Add `google-re2>=1.1.20251105,<1.2` during implementation. Compile rules once with a 1 MiB engine memory budget per pattern. Use RE2 matching with literal UTF-8 replacements, not the wrapper's template expansion. Bound input, each intermediate output, rule count, and total replacements. A zero-width match or exhausted budget terminates message-dependent grouping without using partially transformed text.
- **Rationale**: The [PyPI release](https://pypi.org/project/google-re2/1.1.20251105/#files) provides a non-yanked Windows x64 CPython 3.13 wheel. [RE2](https://github.com/google/re2#readme) provides linear-in-input matching for a fixed pattern and bounded engine memory. The [RE2 syntax reference](https://github.com/google/re2/wiki/Syntax) specifies the supported language. Literal replacements suffice for identifier, timestamp, and duration masking without the Python wrapper's [template interpretation](https://github.com/google/re2/blob/main/python/re2.py). These are input and work limits, not a wall-clock guarantee; the wheel and the limits must be tested at implementation time.
- **Alternatives considered**: Unrestricted standard-library regular expressions have no per-operation deadline. The `regex` package's timeout would allow more syntax but could make a classification depend on scheduling. Exact-only grouping would not satisfy configured variable replacement. No package was installed during planning.

## Policy precedence and missing information

- **Decision**: Use conjunctions of typed predicates. Evaluate exclusions before classification rules and use descending numeric priority within each tier, rejecting ties within a tier. A definite false overrides a missing predicate within the same rule; otherwise an earlier indeterminate rule stops selection. Gate `noise` and `potential_noise` on the configured repetition threshold, and require an explicit event-identifying predicate for `noise`. Require a rule to explicitly name `failure` to label an event with a known failure outcome.
- **Rationale**: A broad fallback must not override a possible exclusion or stronger decision. A conjunction with an already-false predicate cannot win, even if another field is missing. Keeping `potential_noise` explicit and reporting a confirmed no-match separately retains the difference between review and missing evidence.
- **Alternatives considered**: First-configured-wins makes accidental reorderings change decisions. Combining competing policies obscures who made the decision. Classifying any high-rate or high-severity event implicitly as noise violates the requirement to preserve operational significance.

## Stream delivery, errors, and verification

- **Decision**: Reuse the shared stream configuration, codec, runtime, Kafka transport, and the [Epic 2 delivery contract](../002-identity-sensing/contracts/delivery.md). Add only the reporting surface needed for noise-specific counters and gauges. Run the analyzer once per handling attempt; reuse the encoded output across publication retries. Treat confirmed or unconfirmed source replays as new observations when processed again.
- **Rationale**: Shared lossless encoding and confirmed dispositions already underpin [Epic 3 delivery](../003-semantic-understanding/contracts/cli-delivery.md). Reusing them preserves nullable and empty key behavior and per-partition progress. Preview can share the analyzer without constructing Kafka. Tests can use existing pytest, JSON Schema validation, and dedicated Kafka integration fixtures.
- **Alternatives considered**: A separate consumer loop risks regression in checkpoint and stop behavior. Offset-based deduplication or an idempotent producer cannot by itself provide exactly-once counts across consumer restarts. Capturing operator usability from automated preview does not verify the timed handoff criterion.
