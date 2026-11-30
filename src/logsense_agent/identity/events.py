from .. import event_codec
from ..event_codec import InvalidInput, JsonObject, encode_quarantine, output_key

__all__ = ["InvalidInput", "JsonObject", "decode_event", "encode_enriched", "encode_quarantine", "output_key"]


def decode_event(wire: bytes | None) -> JsonObject:
    return event_codec.decode_event(wire, addition="identity")


def encode_enriched(event: JsonObject, identity: JsonObject) -> bytes:
    return event_codec.encode_enriched(event, "identity", identity)
