from .. import event_codec
from ..event_codec import InvalidInput, JsonObject, output_key

__all__ = ["InvalidInput", "decode_event", "encode_enriched", "output_key"]


def decode_event(wire: bytes | None) -> JsonObject:
    return event_codec.decode_event(wire, addition="semantic")


def encode_enriched(event: JsonObject, semantic: JsonObject) -> bytes:
    return event_codec.encode_enriched(event, "semantic", semantic)
