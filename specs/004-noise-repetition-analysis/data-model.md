# Data Model: Noise and Repetition Analysis

## Input event and usable evidence

The upstream event is immutable. Use the existing [Log Event 1.0 envelope](../001-agent-log-ingestion/contracts/event-envelope.md). `identity`, `parsed`, and `semantic` can be absent, null, or incomplete objects; their unusable members do not prevent analysis of other fields.

| Logical dimension | Source |
|---|---|
| `application`, `service`, `component`, `host`, `instance`, `environment` | `identity.dimensions.<name>.value` only for `identity_version: "1.0"` and a dimension `status: resolved` |
| `semantic.category`, `semantic.action`, `semantic.outcome`, `semantic.event_type` | Corresponding field under `semantic` for `semantic_version: "1.0"`. Ignore `unknown` and disputed fields; undisputed fields from a `partial` or `ambiguous` result can be used. `not_applicable` remains a valid outcome. |
| `semantic.error_code` | Supported `semantic.attributes.error_code` string when Semantic 1.0 did not report it disputed or invalid |
| `parsed.level` | `parsed.level` when usable |
| `message` | Completed representation from the [normalization contract](./contracts/analysis-config.md) |

Values must be nonblank strings. Do not coerce, trim, fold case, infer identity, or turn a missing sentinel into a string value. Non-message evidence over 1,024 UTF-8 bytes is unavailable. Unsupported enrichment versions are preserved and ignored as evidence. Grouping and policies share the same evidence view.

## Grouping profile and normalization rule

The ordered grouping profile contains dimension names and missing-value behavior. The result lists every configured dimension and its presence (`value`, `missing_marker`, `omitted`, or `required_missing`) without copying values. A message processing limit is recorded as `unavailable` if the message dimension is configured. Rule IDs in applied order explain completed normalization.

For group key version `1.0`, encode a JSON array containing `"1.0"` and the ordered entries: `[name, "value", text]` or `[name, "missing"]`. Leave out `omit` entries and decline grouping if a required value is unavailable or no actual value remains. Use compact separators, literal UTF-8 characters, and the lossless JSON codec's normal string escaping, without Unicode normalization. The ID is `rep-` plus lowercase hex SHA-256 of those bytes. The ID does not contain a window or state identifier; identical effective keys keep their ID across windows or runs.

## Repetition window and aggregate

- Parse `parsed.event_timestamp` and `ingested_at` as UTC RFC 3339, using microseconds for comparisons and metrics (truncate finer fractions only in analysis). Apply the future-skew check relative to ingestion time when available, inclusive of the configured margin. If event time is unusable, use valid ingestion time only when configured. A supported event always has a valid ingestion timestamp under the existing base envelope; missing application time is valid and does not change validation.
- `start = floor(epoch_seconds / window_seconds) * window_seconds`. Use integer time arithmetic, including before the epoch, and represent `[start, end)` in UTC. If bounds cannot be represented, report unavailable time without a state update. Record whether the current observation used `event` or `ingestion` time.
- Each entry holds group ID, active window bounds, count, earliest and latest accepted timestamps, and last activity on the run's logical observation clock. Move the observation clock to `max(previous, ingested_at)` for each valid enabled observation. Before admission, remove groups whose inactivity is at least the configured expiry. Maintain one activity-index entry per group; cleanup need not run while no input advances the clock. Only adding or updating an aggregate refreshes its activity.

| Condition after expiry sweep | State change | Repetition status |
|---|---|---|
| No usable group or time | None | `unknown` |
| No live entry, slot available | Admit with count 1 and both times equal | `new_group` |
| No live entry, capacity reached | None; do not evict an active group | `unknown`, `capacity_limit` |
| Incoming window is the active window | Increment count; update min and max | `matched` |
| Incoming window is newer | Replace the group's aggregate, starting at count 1 | `new_group` |
| Incoming window is older | None; do not refresh expiry or expose unrelated metrics | `unknown`, `late_window` |
| Analysis disabled | Do not advance the clock or touch state | `not_evaluated` |

Rate comparisons use exact count divided by whole configured seconds (compare rational values, not the displayed rate). Render the rate as a JSON number rounded half-even to at most 12 decimal places. The threshold result is `count >= repetition_threshold`, independent of whether the group is new or matched. Neither a source replay nor a restart confers exactly-once history. Stats count input observations, not distinct IDs; retries of one already interpreted attempt do not update state again.

## Noise policy, result, and disposition

A configured policy contains an ID and revision, tier/action, priority, predicates, and an operator-authored reason. It uses group metrics and event values, not neighboring events with different group keys. Evidence references satisfied or missing fields and numeric inputs; it does not duplicate log text or identity values. The [event contract](./contracts/noise-event.md) defines status composition and published fields.

One input attempt produces either a confirmed normal delivery, reported invalid-input skip, confirmed quarantine, or unresolved disposition. An analysis limitation is not an invalid-input disposition. A delivery failure or ownership loss does not roll back the count already observed by this process; retry the same encoded result within the attempt and follow the [delivery contract](./contracts/cli-delivery.md) for replay. If an event analysis cannot finish safely, retain any established evidence, do not claim a definitive policy result based on missing evidence, and publish an incomplete result for recoverable conditions. Unexpected implementation errors or unencodable deliveries are not silently converted to successful analysis.
