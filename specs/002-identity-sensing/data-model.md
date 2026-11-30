# Data Model: LogSense Agent Identity Sensing

## Input event and message reference

- **Input event**: A supported Log Event 1.0 JSON object with event ID, timestamps, source, raw text, and extensions. The consumer tolerates absent, null, or incomplete parsed evidence as described in the [event contract](./contracts/identified-event.md). Top-level `identity` is reserved; reject collisions rather than mutating the input. Preserve the decoded JSON values of every original field.
- **Message reference**: The input topic, partition, and offset, plus the optional opaque key bytes and nullable value bytes. The message reference, not `event_id`, identifies a processing attempt and checkpoint. Several raw inputs may already share an event ID; do not suppress a valid input based on that ID.
- **Enriched event**: The original event plus one identity result. The outgoing Kafka key is the incoming key when present, including an empty key; otherwise, use the original event ID encoded as UTF-8. Replays can change the processing timestamp, not the original fields, key, or decisions under identical rules.

## Rules and evidence

| Entity | Fields and validation |
|---|---|
| Field mapping | Stable, unique rule ID; dimension; literal object path; evidence kind. Missing/non-text values yield no candidate. Paths cannot select raw text. |
| Source profile | Stable, unique profile ID; nonempty set of source ID, exact location, and/or location-prefix match predicates; nonempty map of dimensions to candidate values. All configured predicates must match. Multiple matching profiles can contribute. |
| Normalization rule | Optional trim, case, prefix and suffix settings per dimension; defaults trim and preserve case. A one-step alias refers to a canonical value in that same dimension; reject normalized duplicate keys, alias chains and cycles. |
| Precedence | For each dimension, a complete high-to-low order of the four evidence kinds, with no duplicates. Same-kind field or profile order never establishes precedence. |
| Candidate evidence | Dimension, rule ID, evidence kind, field path or profile ID, original and normalized candidate values, applied normalizations, and `supporting`, `conflicting`, or `lower_rank` disposition. One field or matching profile can contribute to multiple dimensions only via explicit rules. |

Normalize candidates before adjudication; ignore null, non-string, and blank or normalization-to-blank candidates. Highest-rank candidates with the same normalized value all support one decision. Lower-rank candidates with the same value also support it; contradictory lower-ranked candidates remain visible as `lower_rank`. For conflicts, the highest-rank candidates are `conflicting`; lower ranks cannot break a tie. Use the lexicographically first highest-rank supporting rule ID as the representative rule ID after the decision. Sort evidence by rank, then rule ID, field path or profile ID, and original value, all ascending; no rule selection depends on input list order.

## Identity result

| Scope | Values and invariants |
|---|---|
| Dimension result | Six named dimensions. `resolved`: nonempty canonical value, representative rule ID and supporting evidence. `unknown`: `null` value, no rule, empty evidence. `conflict`: `null` value, no rule, and evidence for at least two distinct highest-rank values. No numeric confidence. |
| Overall result | `conflict` if any dimension conflicts; otherwise `resolved` if all six resolve, `partial` if one through five resolve, or `unknown` if none resolves. Also carries identity version `1.0`, package resolver version, and completion time (UTC). |

See the [identity result schema](./contracts/identity.v1.schema.json) and [event example](./contracts/identified-event.md). Semantic invariants such as evidence rank and agreement are checked by resolver tests in addition to the schema.

## Processing and saved position

Per record, the run tracks `received` -> `validated` -> `resolved` -> `awaiting_delivery` -> `confirmed` -> `checkpoint_pending` -> `checkpoint_confirmed`. Invalid input uses the `skip_reported` or `quarantine_confirmed` branch instead of a resolved result. Only `confirmed`, `skip_reported`, and `quarantine_confirmed` allow the record's next offset to be submitted as a checkpoint.

On retry expiry, cancellation, lost ownership, or a failed checkpoint, report the last known disposition and stop or relinquish the assignment as defined in the [delivery contract](./contracts/delivery.md). An unconfirmed output can already exist; an unconfirmed checkpoint can already be applied, but it never advances past a record whose delivery or skip was not confirmed. Roll up received, each of the four identity outcomes, invalid, failure, confirmed normal output, and confirmed quarantine counts separately; a resolved event can still have a delivery failure.
