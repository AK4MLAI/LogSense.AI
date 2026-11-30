# Data Model: LogSense Agent Foundation and Log Ingestion

## Configured source and read state

- **Source definition**: Unique `source_id`, `source_type`, file `path`, optional `parser`, `read_from`, and `poll_interval_ms`. The configuration is immutable for a run and validated before ingestion. See [CLI and configuration](./contracts/cli-config.md).
- **Read state**: One state per configured source; tracks current file identity where detectable, next byte offset, incomplete physical-line state, and next poll time. Use an exclusive next-read byte cursor, never a count of decoded characters. Successful reads advance it; retrying the same file does not reset or discard pending input.
- **Transitions**: `initializing` to `active` after successfully opening and positioning; `initializing` or `active` to `waiting` on an access error; `waiting` to `active` on recovery; any state to `stopped` on shutdown. A file confirmed absent before its first open starts from byte zero when it appears. If it was merely unreadable before its first open, use the configured startup position upon first success. If an opened file has shrunk or changed identity and this is detected, report it and wait for an operator restart; do not silently treat it as the original file at a different offset.

## Source fragments and raw records

- **Source fragment**: Ordered byte content with source provenance, a collection timestamp, and starting and exclusive ending offsets. The file adapter does not interpret Java or know about Kafka. Incomplete lines can span reads; line endings are part of the content.
- **Raw record**: One physical line, or a supported logical entry assembled from adjacent fragments from the same source. It carries the unchanged decoded text, `source_id`, `source_type`, source location, UTC collection time of the first fragment, and optional source position. A file position is `[start, end)` in bytes and must have `0 <= start < end`.
- **Assembly rules**: With no parser, each LF-terminated physical line is a separate record. With `java`, a recognized header starts a candidate, recognized continuation lines extend it, and the next header or unrelated line closes it. An unrelated or orphan line is a standalone record. Framing uses ASCII boundary syntax without modifying input bytes. Preserve LF, CRLF, final whitespace, and any collected trailing fragment; recognize LF and CRLF, not bare CR as a delimiter. At observed EOF, finalize a pending candidate or partial physical line after the 1,000 ms idle interval (observed on a poll), or finalize it immediately on controlled shutdown. Bytes appended later become new input; a late continuation is not added retroactively. A file followed from `end` includes no pre-start bytes, even if they formed the prefix of a line.
- **Validation**: Decode UTF-8 strictly after framing. An invalid logical record is abandoned with source/offset and category, never replacement text. The 900 KiB serialized-value cap also bounds accumulation: an input candidate whose raw byte length alone exceeds that cap cannot fit. Stop collecting content for that candidate, track its range until the next boundary, report it as abandoned, and resume with the following record. If decoded content fits but its JSON representation exceeds the cap, abandon it at serialization. Never publish a truncated record as if it were intact.

## Parse result and log event

- **Parse result**: `successful` when the selected profile recognizes a complete supported header (including a normalizable timestamp); `partial` when it extracts values but cannot normalize a timestamp or fully interpret the supported record; `unsuccessful` when no interpretation is available or the parser fails; `not_attempted` when no parser runs. Where attempted, report parser name and version when known. A normal unsupported format is not an operational parser error; an unexpected parser failure is, and falls back to the original raw record.
- **Interpretation**: Do not infer identity or time zones. Extract only values supported by the matched pattern, including class/message from a recognized exception declaration and stack trace when recognizable. Identity fields remain absent unless they are supplied by a supported, explicit extraction. Optional fields are omitted, not `null`.
- **Log event**: Exactly one event per publishable raw record; combines the raw record and parse result with a UUIDv4, schema version `1.0`, UTC ingestion timestamp, and an extension object. The identifier and bytes stay the same while an event waits for producer queue space. See the [event contract](./contracts/event-envelope.md) for field names and examples.

## Delivery state

| State | Entry condition and possible transitions |
|---|---|
| `pending` | One serialized value awaiting local queue space, or a value accepted by the producer and awaiting acknowledgement. A full producer queue is backpressure, not a failed send. |
| `confirmed` | The delivery callback reports success. Capture topic, partition, and offset when available; increment confirmed counts only here. Terminal. |
| `abandoned` | The agent cannot encode or enqueue the record permanently, receives a terminal delivery error, or finishes shutdown with unresolved work. Include the last known stage and reason. A record with no acknowledgement may already have reached the broker. Terminal; do not resubmit it. |

For health and shutdown, track counts by source and disposition, including read/collected, confirmed, pending, and abandoned. When the broker is temporarily unavailable, report affected pending work as awaiting client-managed delivery; retries inside the client are not separate observable state transitions. A fatal publisher error stops the run and reports unresolved work.
