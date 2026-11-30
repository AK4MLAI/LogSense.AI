# Kafka Event Contract: Log Event 1.0

Publish one UTF-8 JSON object as the Kafka value on the configured topic (`logs-raw` by default). The key is UTF-8 text: either `source.source_id` (default) or `event_id`, according to the [configuration](./cli-config.md). There is no global ordering or cross-restart deduplication guarantee. An event identifier follows that event through its own enqueue and client-managed delivery lifecycle, not across rereads.

The [JSON Schema](./log-event.v1.schema.json) describes the value. Treat `schema_version` as a string. Consumers should ignore additional fields they do not recognize; a change that invalidates required fields or alters their meaning needs a new incompatible version.

- `event_id` is an agent-generated UUIDv4. `ingested_at` and `collected_at` are UTC RFC 3339 values. `parsed.event_timestamp` is the separately extracted application time, normalized to UTC only if the input identifies a complete date, time, and offset.
- `source` names the configured source and includes the resolved file path as `source_location` for file events. `position`, if present, is a byte range with `start` inclusive and `end` exclusive as defined in the [data model](../data-model.md).
- Compare `raw.content` **after JSON decoding** against the collected UTF-8 text; JSON escapes for newlines, tabs, or quotes do not represent modifications. Include original delimiters and trailing whitespace when present.
- `parsed.status` is `successful`, `partial`, `unsuccessful`, or `not_attempted`. The `java` profile reports `parser: "java"` and `parser_version: "1"` when attempted. An unsuccessful parse can report provenance without interpreted fields; when parsing is not attempted, report only the status. Omit unknown values rather than using `null`. The initial parser does not infer a timezone or an identity from ambiguous text.
- `attributes` is always present, empty when unused. Future producers can add optional JSON-valued attributes without requiring changes from existing sources.

## Example

A Java-style entry provides recognizable header fields but only a local clock time, so `event_timestamp` is absent:

```json
{
  "event_id": "bead254a-e84c-4c0f-a0cc-c5fb9870a956",
  "schema_version": "1.0",
  "collected_at": "2026-11-30T14:35:10.350Z",
  "ingested_at": "2026-11-30T14:35:10.351Z",
  "source": {
    "source_id": "app-a",
    "source_type": "file",
    "source_location": "C:\\logs\\application.log",
    "position": { "start": 80, "end": 138 }
  },
  "raw": {
    "content": "14:35:10.120 [main] ERROR pilot.Service - request failed\r\n"
  },
  "parsed": {
    "status": "partial",
    "parser": "java",
    "parser_version": "1",
    "level": "ERROR",
    "thread": "main",
    "logger": "pilot.Service",
    "message": "request failed"
  },
  "attributes": {}
}
```
