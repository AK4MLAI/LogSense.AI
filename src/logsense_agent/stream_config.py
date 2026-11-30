from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from .config import (
    ConfigError,
    SecurityConfig,
    _mapping,
    _text,
    kafka_security,
    kafka_servers,
    kafka_topic,
)


@dataclass(frozen=True)
class LiveConfig:
    servers: tuple[str, ...]
    input_topic: str
    output_topic: str
    group: str
    security: SecurityConfig
    start_from: Literal["beginning", "end"] = "beginning"
    error_topic: str | None = None
    delivery_timeout_ms: int = 5000
    retry_attempts: int = 1
    retry_backoff_ms: int = 250
    checkpoint_timeout_ms: int = 3000
    shutdown_timeout_ms: int = 10000


def _integer(data: dict[str, object], key: str, default: int, low: int, high: int) -> int:
    value = data.get(key, default)
    if not isinstance(value, int) or isinstance(value, bool) or not low <= value <= high:
        raise ConfigError(f"kafka.{key}: expected an integer from {low} to {high}")
    return value


def load_live_config(value: object, directory: Path, *, resolve: bool,
                     input_topic: str, output_topic: str, group: str) -> LiveConfig:
    kafka = _mapping(value, "kafka", "bootstrap_servers", "input_topic", "output_topic",
                     "consumer_group", "security", "start_from", "invalid_input", "delivery_timeout_ms",
                     "retry_attempts", "retry_backoff_ms", "checkpoint_timeout_ms", "shutdown_timeout_ms")
    input_topic = kafka_topic(kafka.get("input_topic", input_topic), "kafka.input_topic")
    output_topic = kafka_topic(kafka.get("output_topic", output_topic), "kafka.output_topic")
    invalid = _mapping(kafka.get("invalid_input", {}), "kafka.invalid_input", "policy", "error_topic")
    policy = invalid.get("policy", "skip")
    if policy not in ("skip", "quarantine"):
        raise ConfigError("kafka.invalid_input.policy: unsupported value")
    if policy == "skip" and "error_topic" in invalid:
        raise ConfigError("kafka.invalid_input.error_topic: requires quarantine policy")
    error_topic = (kafka_topic(invalid.get("error_topic"), "kafka.invalid_input.error_topic")
                   if policy == "quarantine" else None)
    if input_topic == output_topic or error_topic in (input_topic, output_topic):
        raise ConfigError("kafka: input, output and error topics must be distinct")
    servers = kafka_servers(kafka.get("bootstrap_servers"))
    group = _text(kafka.get("consumer_group", group), "kafka.consumer_group")
    security = kafka_security(kafka.get("security", {}), directory, resolve=resolve)
    start = kafka.get("start_from", "beginning")
    if start not in ("beginning", "end"):
        raise ConfigError("kafka.start_from: unsupported value")
    return LiveConfig(
        servers, input_topic, output_topic, group, security, "end" if start == "end" else "beginning", error_topic,
        _integer(kafka, "delivery_timeout_ms", 5000, 100, 10000),
        _integer(kafka, "retry_attempts", 1, 0, 3),
        _integer(kafka, "retry_backoff_ms", 250, 0, 2000),
        _integer(kafka, "checkpoint_timeout_ms", 3000, 100, 5000),
        _integer(kafka, "shutdown_timeout_ms", 10000, 1000, 15000),
    )
