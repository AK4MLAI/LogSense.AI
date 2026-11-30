import os
import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from ipaddress import IPv6Address
from pathlib import Path
from typing import Literal

import yaml
from yaml.nodes import MappingNode, Node, ScalarNode

ReadFrom = Literal["end", "beginning"]
KeyStrategy = Literal["source_id", "event_id"]
Protocol = Literal["PLAINTEXT", "SSL", "SASL_SSL"]


class ConfigError(ValueError):
    """A validation error whose message is safe for operational logs."""


class _ConfigLoader(yaml.SafeLoader):
    def construct_mapping(self, node: Node, deep: bool = False) -> dict[str, object]:
        if not isinstance(node, MappingNode):
            raise ConfigError("configuration: expected a YAML mapping")
        values: dict[str, object] = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if not isinstance(key, str):
                raise ConfigError(f"configuration line {key_node.start_mark.line + 1}: expected a string key")
            if key in values:
                raise ConfigError(f"configuration line {key_node.start_mark.line + 1}: duplicate key")
            values[key] = self.construct_object(value_node, deep=deep)
        return values


class DecimalConfigLoader(_ConfigLoader):
    def construct_decimal(self, node: ScalarNode) -> Decimal:
        text = self.construct_scalar(node).replace("_", "")
        if text.lower().lstrip("+-") in (".inf", ".nan"):
            text = text.replace(".", "")
        try:
            return Decimal(text)
        except InvalidOperation:
            raise ConfigError(f"configuration line {node.start_mark.line + 1}: invalid decimal") from None


DecimalConfigLoader.add_constructor("tag:yaml.org,2002:float", DecimalConfigLoader.construct_decimal)


@dataclass(frozen=True)
class SourceConfig:
    source_id: str
    path: Path
    parser: str = "none"
    read_from: ReadFrom = "end"
    poll_interval_ms: int = 500


@dataclass(frozen=True)
class SecurityConfig:
    protocol: Protocol = "PLAINTEXT"
    ssl_ca_location: Path | None = None
    sasl_mechanism: str | None = None
    username: str | None = field(default=None, repr=False)
    password: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: tuple[str, ...]
    topic: str = "logs-raw"
    key_strategy: KeyStrategy = "source_id"
    security: SecurityConfig = field(default_factory=SecurityConfig)


@dataclass(frozen=True)
class AgentConfig:
    kafka: KafkaConfig
    sources: tuple[SourceConfig, ...]
    log_level: str = "INFO"


def _mapping(value: object, label: str, *allowed: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ConfigError(f"{label}: expected a mapping")
    result: dict[str, object] = {}
    for key, entry in value.items():
        if not isinstance(key, str) or key not in allowed:
            raise ConfigError(f"{label}: unknown field")
        result[key] = entry
    return result


def _text(value: object, label: str) -> str:
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        raise ConfigError(f"{label}: expected a nonempty string")
    return value


def _path(value: object, label: str, base: Path) -> Path:
    return Path(os.path.abspath(base / _text(value, label)))


def _secret(value: object, label: str, *, resolve: bool) -> str | None:
    name = _text(value, label)
    if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name):
        raise ConfigError(f"{label}: expected an environment variable name")
    if not resolve:
        return None
    result = os.environ.get(name)
    if not result:
        raise ConfigError(f"{label}: referenced environment variable is unset or empty")
    return result


def kafka_security(value: object, base: Path, *, resolve: bool = True) -> SecurityConfig:
    prefix = "kafka.security"
    data = _mapping(value, prefix, "protocol", "ssl_ca_location", "sasl_mechanism",
                    "sasl_username_env", "sasl_password_env")
    protocol = data.get("protocol", "PLAINTEXT")
    if protocol not in ("PLAINTEXT", "SSL", "SASL_SSL"):
        raise ConfigError(f"{prefix}.protocol: expected PLAINTEXT, SSL, or SASL_SSL")
    ca = None
    if "ssl_ca_location" in data:
        if protocol == "PLAINTEXT":
            raise ConfigError(f"{prefix}.ssl_ca_location: TLS is required")
        ca = _path(data["ssl_ca_location"], f"{prefix}.ssl_ca_location", base)
        if resolve:
            try:
                with ca.open("rb"):
                    pass
            except OSError:
                raise ConfigError(f"{prefix}.ssl_ca_location: cannot read CA bundle") from None
    if protocol != "SASL_SSL":
        if any(key.startswith("sasl_") for key in data):
            raise ConfigError(f"{prefix}: SASL settings require SASL_SSL")
        return SecurityConfig("SSL" if protocol == "SSL" else "PLAINTEXT", ca)
    mechanism = _text(data.get("sasl_mechanism"), f"{prefix}.sasl_mechanism")
    if mechanism not in ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"):
        raise ConfigError(f"{prefix}.sasl_mechanism: unsupported mechanism")
    return SecurityConfig("SASL_SSL", ca, mechanism,
                          _secret(data.get("sasl_username_env"), f"{prefix}.sasl_username_env", resolve=resolve),
                          _secret(data.get("sasl_password_env"), f"{prefix}.sasl_password_env", resolve=resolve))


def kafka_servers(endpoints: object) -> tuple[str, ...]:
    if not isinstance(endpoints, list) or not endpoints:
        raise ConfigError("kafka.bootstrap_servers: expected a nonempty list")
    servers: list[str] = []
    for endpoint in endpoints:
        server = _text(endpoint, "kafka.bootstrap_servers")
        match = re.fullmatch(r"([A-Za-z0-9._-]+|\[[0-9A-Za-z:._%-]+\]):([0-9]{1,5})", server)
        if not match or not 1 <= int(match[2]) <= 65535:
            raise ConfigError("kafka.bootstrap_servers: expected host:port endpoints")
        if match[1].startswith("["):
            try:
                IPv6Address(match[1][1:-1])
            except ValueError:
                raise ConfigError("kafka.bootstrap_servers: invalid IPv6 address") from None
        servers.append(server)
    return tuple(servers)


def kafka_topic(value: object, label: str) -> str:
    topic = _text(value, label)
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,249}", topic) or topic in (".", ".."):
        raise ConfigError(f"{label}: invalid topic name")
    return topic


def _kafka(value: object, base: Path) -> KafkaConfig:
    data = _mapping(value, "kafka", "bootstrap_servers", "topic", "key_strategy", "security")
    servers = kafka_servers(data.get("bootstrap_servers"))
    topic = kafka_topic(data.get("topic", "logs-raw"), "kafka.topic")
    strategy = data.get("key_strategy", "source_id")
    if strategy not in ("source_id", "event_id"):
        raise ConfigError("kafka.key_strategy: expected source_id or event_id")
    return KafkaConfig(servers, topic, "event_id" if strategy == "event_id" else "source_id",
                       kafka_security(data.get("security", {}), base))


def _sources(value: object, base: Path, parser_names: frozenset[str]) -> tuple[SourceConfig, ...]:
    if not isinstance(value, list) or not value:
        raise ConfigError("sources: expected a nonempty list")
    sources: list[SourceConfig] = []
    identifiers: set[str] = set()
    for index, value in enumerate(value):
        label = f"sources[{index}]"
        data = _mapping(value, label, "source_id", "source_type", "path", "parser", "read_from", "poll_interval_ms")
        identifier = _text(data.get("source_id"), f"{label}.source_id")
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", identifier) or identifier in identifiers:
            raise ConfigError(f"{label}.source_id: invalid or duplicate source identifier")
        identifiers.add(identifier)
        if data.get("source_type") != "file":
            raise ConfigError(f"{label}.source_type: expected file")
        path = _path(data.get("path"), f"{label}.path", base)
        if path.drive.startswith("\\\\"):
            raise ConfigError(f"{label}.path: expected a local file path")
        parser = _text(data.get("parser", "none"), f"{label}.parser")
        if parser != "none" and parser not in parser_names:
            raise ConfigError(f"{label}.parser: unsupported parser profile")
        read_from = data.get("read_from", "end")
        if read_from not in ("end", "beginning"):
            raise ConfigError(f"{label}.read_from: expected end or beginning")
        interval = data.get("poll_interval_ms", 500)
        if not isinstance(interval, int) or isinstance(interval, bool) or not 1 <= interval <= 2**53 - 1:
            raise ConfigError(f"{label}.poll_interval_ms: expected a positive integer below 2^53")
        sources.append(SourceConfig(identifier, path, parser, "beginning" if read_from == "beginning" else "end",
                                    interval))
    return tuple(sources)


def load_yaml(path: Path, *, loader: type[_ConfigLoader] = _ConfigLoader) -> object:
    try:
        value: object = yaml.load(path.read_text(encoding="utf-8-sig"), Loader=loader)
    except (OSError, UnicodeError):
        raise ConfigError("configuration: cannot read UTF-8 file") from None
    except ConfigError:
        raise
    except (yaml.YAMLError, ValueError, OverflowError, RecursionError):
        raise ConfigError("configuration: invalid YAML") from None
    return value


def agent_log_level(value: object) -> str:
    agent = _mapping(value, "agent", "log_level")
    log_level = _text(agent.get("log_level", "INFO"), "agent.log_level")
    if log_level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
        raise ConfigError("agent.log_level: unsupported severity")
    return log_level


def load_config(path: Path, parser_names: frozenset[str] = frozenset()) -> AgentConfig:
    path = path.absolute()
    data = _mapping(load_yaml(path), "configuration", "agent", "kafka", "sources")
    log_level = agent_log_level(data.get("agent", {}))
    return AgentConfig(_kafka(data.get("kafka"), path.parent),
                       _sources(data.get("sources"), path.parent, parser_names), log_level)
