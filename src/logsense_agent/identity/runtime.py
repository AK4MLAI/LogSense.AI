import logging

from ..event_codec import JsonObject
from ..stream_config import LiveConfig
from ..stream_runtime import StreamDecision, StreamStage, Transport
from .config import RuleConfig
from .events import decode_event
from .resolver import resolve

_LOG = logging.getLogger(__name__)

__all__ = ["IdentityStage", "Transport", "interpret"]


def interpret(event: JsonObject, rules: RuleConfig) -> StreamDecision:
    identity = resolve(event, rules)
    return StreamDecision(dict(identity), identity["identity_status"])


class IdentityStage(StreamStage):
    def __init__(self, config: LiveConfig, rules: RuleConfig, transport: Transport) -> None:
        super().__init__(config, transport, addition="identity", decode=decode_event,
                         interpret=lambda event: interpret(event, self.rules),
                         statuses=("resolved", "partial", "unknown", "conflict"), logger=_LOG)
        self.rules = rules
