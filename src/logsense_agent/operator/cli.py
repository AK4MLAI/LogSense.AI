import argparse
import ipaddress
import logging
import re
import ssl
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock, Thread
from time import monotonic

import yaml
from yaml.events import AliasEvent

from ..config import ConfigError, _ConfigLoader, _mapping, _text
from ..stream_config import LiveConfig, load_live_config

_LOG = logging.getLogger(__name__)
_MAX_CONFIG = 256 * 1024
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_CLASSES = ("findings", "evidence", "audit", "operational")
_CAPABILITIES = frozenset({
    "probe.read", "status.read", "findings.read", "config.read", "config.write",
    "lifecycle.manage", "audit.read",
})
_EVIDENCE_FIELDS = frozenset({
    "collected_at", "ingested_at", "parsed.event_timestamp", "semantic.event_type",
    "semantic.category", "semantic.action", "semantic.outcome", "correlation.group", "pattern.finding",
    "identity.application", "identity.service", "identity.component", "identity.environment",
})
_KAFKA_FIELDS = (
    "bootstrap_servers", "input_topic", "consumer_group", "security", "start_from",
    "invalid_input", "delivery_timeout_ms", "retry_attempts", "retry_backoff_ms",
    "checkpoint_timeout_ms", "shutdown_timeout_ms",
)


class _OperatorLoader(_ConfigLoader):
    def compose_node(self, parent: yaml.Node | None, index: object) -> yaml.Node:
        if self.check_event(AliasEvent):
            raise ConfigError("configuration: YAML aliases are not supported")
        return super().compose_node(parent, index)


@dataclass(frozen=True)
class GrantSettings:
    subject: str
    capabilities: frozenset[str]
    scopes: frozenset[tuple[str, str | None]]
    evidence_fields: frozenset[str]


@dataclass(frozen=True)
class IdentitySettings:
    issuer: str
    audience: str
    revision: str
    keys: dict[str, bytes]
    grants: tuple[GrantSettings, ...]


@dataclass(frozen=True)
class OperatorSettings:
    kafka: LiveConfig
    generation: str
    retention_seconds: dict[str, int]
    disk_budget_bytes: int


@dataclass(frozen=True)
class Bootstrap:
    directory: Path
    host: str
    port: int
    cert: Path
    key: Path
    projection_db: Path
    control_db: Path
    max_concurrent: int
    identity: IdentitySettings
    settings: OperatorSettings
    settings_yaml: str
    stage_reports: dict[str, Path]
    managed_root_cause: Path | None


def parse_yaml(data: bytes | str) -> object:
    try:
        wire = data.encode("utf-8") if isinstance(data, str) else data
        if len(wire) > _MAX_CONFIG:
            raise ConfigError("configuration: size limit exceeded")
        return yaml.load(wire.decode("utf-8"), Loader=_OperatorLoader)
    except (UnicodeError, yaml.YAMLError, RecursionError):
        raise ConfigError("configuration: invalid YAML") from None


def _read(path: Path, label: str, limit: int) -> bytes:
    try:
        with path.open("rb") as stream:
            data = stream.read(limit + 1)
    except OSError:
        raise ConfigError(f"{label}: cannot read configured file") from None
    if len(data) > limit:
        raise ConfigError(f"{label}: size limit exceeded")
    return data


def _name(value: object, label: str) -> str:
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise ConfigError(f"{label}: invalid name")
    return value


def _short_text(value: object, label: str) -> str:
    result = _text(value, label)
    if len(result) > 512 or any(ord(char) < 32 or ord(char) == 127 for char in result):
        raise ConfigError(f"{label}: invalid text")
    return result


def _integer(value: object, label: str, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ConfigError(f"{label}: expected an integer from {low} to {high}")
    return value


def _inside(value: object, label: str, directory: Path) -> Path:
    text = _text(value, label)
    try:
        candidate = (directory / text).resolve()
    except (OSError, ValueError, RuntimeError):
        raise ConfigError(f"{label}: invalid local path") from None
    if str(candidate).startswith("\\\\") or candidate == directory or not candidate.is_relative_to(directory):
        raise ConfigError(f"{label}: must be below the local deployment directory")
    return candidate


def _allowed_list(value: object, label: str, allowed: frozenset[str]) -> frozenset[str]:
    if (not isinstance(value, list) or len(value) > len(allowed)
            or any(not isinstance(item, str) or item not in allowed for item in value)
            or len(set(value)) != len(value)):
        raise ConfigError(f"{label}: expected unique supported values")
    return frozenset(value)


def _identity(value: object, directory: Path) -> IdentitySettings:
    root = _mapping(value, "identity", "issuer", "audience", "policy_revision", "keys", "grants")
    keys = root.get("keys")
    grants = root.get("grants")
    if not isinstance(keys, dict) or not 1 <= len(keys) <= 16:
        raise ConfigError("identity.keys: expected 1 to 16 local public keys")
    verified_keys = {
        _name(kid, "identity.keys"): _read(_inside(path, "identity.keys", directory), "identity.keys", 16384)
        for kid, path in keys.items()
    }
    if not isinstance(grants, list) or not 1 <= len(grants) <= 1024:
        raise ConfigError("identity.grants: expected 1 to 1024 grants")
    subjects: set[str] = set()
    parsed: list[GrantSettings] = []
    for grant in grants:
        entry = _mapping(grant, "identity.grants", "subject", "capabilities", "scopes", "evidence_fields")
        subject = _short_text(entry.get("subject"), "identity.grants.subject")
        if subject in subjects:
            raise ConfigError("identity.grants: duplicate subject")
        subjects.add(subject)
        scopes = entry.get("scopes", [])
        if not isinstance(scopes, list) or len(scopes) > 128:
            raise ConfigError("identity.grants.scopes: expected up to 128 scopes")
        pairs: set[tuple[str, str | None]] = set()
        for scope in scopes:
            fields = _mapping(scope, "identity.grants.scopes", "source", "environment")
            source = _name(fields.get("source"), "identity.grants.scopes.source")
            if "environment" not in fields:
                raise ConfigError("identity.grants.scopes.environment: specify a value or explicit null")
            environment = fields["environment"]
            pairs.add((source, None if environment is None else _short_text(environment, "identity.grants.scopes.environment")))
        if len(pairs) != len(scopes):
            raise ConfigError("identity.grants.scopes: duplicate scope")
        parsed.append(GrantSettings(subject,
                                    _allowed_list(entry.get("capabilities"), "identity.grants.capabilities", _CAPABILITIES),
                                    frozenset(pairs),
                                    _allowed_list(entry.get("evidence_fields", []), "identity.grants.evidence_fields", _EVIDENCE_FIELDS)))
    return IdentitySettings(_short_text(root.get("issuer"), "identity.issuer"),
                            _short_text(root.get("audience"), "identity.audience"),
                            _name(root.get("policy_revision"), "identity.policy_revision"), verified_keys, tuple(parsed))


def parse_settings(value: object, directory: Path, *, resolve: bool) -> OperatorSettings:
    root = _mapping(value, "settings", "kafka", "source_generation", "retention_seconds", "disk_budget_bytes",
                    "external_delivery")
    if root.get("external_delivery", False) is not False:
        raise ConfigError("settings.external_delivery: not supported")
    kafka = _mapping(root.get("kafka"), "kafka", *_KAFKA_FIELDS)
    security = kafka.get("security")
    if isinstance(security, dict) and "ssl_ca_location" in security:
        _inside(security["ssl_ca_location"], "kafka.security.ssl_ca_location", directory)
    live = load_live_config(kafka, directory, resolve=resolve, input_topic="logs-root-cause-analyzed",
                            output_topic="__logsense_operator_unused", group="logsense-operator")
    retention = _mapping(root.get("retention_seconds"), "settings.retention_seconds", *_CLASSES)
    return OperatorSettings(live, _name(root.get("source_generation"), "settings.source_generation"),
                            {name: _integer(retention.get(name), f"settings.retention_seconds.{name}", 1, 31_536_000)
                             for name in _CLASSES},
                            _integer(root.get("disk_budget_bytes"), "settings.disk_budget_bytes", 1_048_576, 2**53 - 1))


def load_bootstrap(path: Path, *, resolve: bool = True) -> Bootstrap:
    try:
        path = path.resolve()
    except (OSError, RuntimeError, ValueError):
        raise ConfigError("bootstrap: invalid local path") from None
    directory = path.parent
    if str(directory).startswith("\\\\"):
        raise ConfigError("bootstrap: local filesystem required")
    root = _mapping(parse_yaml(_read(path, "bootstrap", _MAX_CONFIG)), "bootstrap",
                    "listen", "storage", "identity", "settings", "stage_reports", "managed_root_cause")
    listen = _mapping(root.get("listen"), "listen", "host", "port", "certificate", "private_key", "max_concurrent")
    try:
        host = str(ipaddress.ip_address(_text(listen.get("host", "127.0.0.1"), "listen.host")))
    except ValueError:
        raise ConfigError("listen.host: expected an IP address") from None
    cert = _inside(listen.get("certificate"), "listen.certificate", directory)
    key = _inside(listen.get("private_key"), "listen.private_key", directory)
    if resolve:
        try:
            ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key, password=lambda: "")
        except (OSError, ssl.SSLError):
            raise ConfigError("listen: cannot load TLS certificate and private key") from None
    state = _mapping(root.get("storage"), "storage", "projection_db", "control_db")
    projection = _inside(state.get("projection_db"), "storage.projection_db", directory)
    control = _inside(state.get("control_db"), "storage.control_db", directory)
    if projection == control or any(p.suffix != ".sqlite3" for p in (projection, control)):
        raise ConfigError("storage: distinct .sqlite3 files are required")
    settings = parse_settings(root.get("settings"), directory, resolve=resolve)
    if not ipaddress.ip_address(host).is_loopback and settings.kafka.security.protocol == "PLAINTEXT":
        raise ConfigError("kafka.security: TLS is required for a non-local operator listener")
    reports = root.get("stage_reports", {})
    if not isinstance(reports, dict) or len(reports) > 16:
        raise ConfigError("stage_reports: expected up to 16 local reports")
    stage_reports = {_name(name, "stage_reports"): _inside(report, "stage_reports", directory)
                     for name, report in reports.items()}
    if "operator" in stage_reports or any(report in (projection, control, path, cert, key) for report in stage_reports.values()):
        raise ConfigError("stage_reports: conflicting component or report path")
    return Bootstrap(directory, host, _integer(listen.get("port", 8443), "listen.port", 1, 65535), cert, key,
                     projection, control, _integer(listen.get("max_concurrent", 16), "listen.max_concurrent", 1, 128),
                     _identity(root.get("identity"), directory), settings, yaml.safe_dump(root["settings"]), stage_reports,
                     _inside(root["managed_root_cause"], "managed_root_cause", directory)
                     if "managed_root_cause" in root else None)


def _supervise(bootstrap: Bootstrap) -> int:
    import uvicorn

    from .access import Access, Grant
    from ..identity.transport import TransportError, check_live_topics
    from ..root_cause.config import load_root_cause_config
    from .api import add_control_routes, add_findings_routes, add_status_routes, make_app
    from .control import CONTROL_SCHEMA, Control, ControlError, ManagedRootCause, Validator
    from .intake import Intake, wall_clock
    from .status import coverage_or_failure, pipeline_status, read_stage_report
    from .store import Database, PROJECTION_SCHEMA, ResultStore, StorageError

    identity = bootstrap.identity
    try:
        access = Access(identity.issuer, identity.audience, identity.keys,
                        {grant.subject: Grant(grant.capabilities, grant.scopes, grant.evidence_fields)
                         for grant in identity.grants}, identity.revision)
    except ValueError:
        raise ConfigError("identity.keys: invalid operator access policy or signing key") from None
    app = make_app(access, max_concurrent=bootstrap.max_concurrent)
    with ExitStack() as stack:
        databases = []
        for path, schema in ((bootstrap.projection_db, PROJECTION_SCHEMA), (bootstrap.control_db, CONTROL_SCHEMA)):
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
            except OSError:
                raise ConfigError("storage: cannot prepare local directory") from None
            try:
                db = Database(path, migrations=schema)
            except StorageError as error:
                _LOG.error("operator_failure stage=storage category=%s", error.code)
                return 1
            stack.callback(db.close)
            databases.append(db)
        store = ResultStore(databases[0])
        add_findings_routes(app, store)
        startup_settings = _mapping(parse_yaml(bootstrap.settings_yaml), "settings", "kafka", "source_generation",
                                    "retention_seconds", "disk_budget_bytes", "external_delivery")
        initial_broker = _mapping(startup_settings.get("kafka"), "kafka", *_KAFKA_FIELDS)

        def validate_operator(candidate: str, *, live: bool) -> dict[str, object]:
            value = _mapping(parse_yaml(candidate), "settings", "kafka", "source_generation", "retention_seconds",
                             "disk_budget_bytes", "external_delivery")
            broker = _mapping(value.get("kafka"), "kafka", *_KAFKA_FIELDS)
            settings = parse_settings(value, bootstrap.directory, resolve=live)
            if settings.generation != bootstrap.settings.generation:
                raise ConfigError("settings.source_generation: managed source generation is immutable")
            initial = bootstrap.settings.kafka
            if (settings.kafka.input_topic, settings.kafka.group, settings.kafka.servers) != (
                    initial.input_topic, initial.group, initial.servers):
                raise ConfigError("settings.kafka: source and group changes require deployment reconciliation")
            if settings.kafka.error_topic != initial.error_topic:
                raise ConfigError("settings.kafka: quarantine destinations require deployment approval")
            if broker.get("security", {}) != initial_broker.get("security", {}):
                raise ConfigError("settings.kafka.security: trust settings require deployment approval")
            if not ipaddress.ip_address(bootstrap.host).is_loopback and settings.kafka.security.protocol == "PLAINTEXT":
                raise ConfigError("kafka.security: TLS is required for a non-local operator listener")
            return {"source_generation": settings.generation, "retention_seconds": settings.retention_seconds,
                    "disk_budget_bytes": settings.disk_budget_bytes, "external_delivery": False,
                    "kafka": {"input_topic": settings.kafka.input_topic, "consumer_group": settings.kafka.group,
                              "start_from": settings.kafka.start_from, "security_protocol": settings.kafka.security.protocol,
                              "quarantine_enabled": settings.kafka.error_topic is not None}}

        managed = ManagedRootCause(bootstrap.directory) if bootstrap.managed_root_cause else None
        validators: dict[str, Validator] = {"operator": validate_operator}
        reports = dict(bootstrap.stage_reports)
        managed_settings = None
        if managed is not None and bootstrap.managed_root_cause is not None:
            reports["root-cause"] = managed.report
            try:
                managed_settings = _read(bootstrap.managed_root_cause, "managed_root_cause", _MAX_CONFIG).decode("utf-8")
            except UnicodeError:
                raise ConfigError("managed_root_cause: invalid UTF-8") from None
            root_initial = _mapping(parse_yaml(managed_settings), "settings", "kafka", "root_cause_analysis", "log_level")
            root_broker = _mapping(root_initial.get("kafka"), "kafka", *_KAFKA_FIELDS, "output_topic")

            def validate_root(candidate: str, *, live: bool) -> dict[str, object]:
                from tempfile import NamedTemporaryFile

                raw = _mapping(parse_yaml(candidate), "settings", "kafka", "root_cause_analysis", "log_level")
                broker = _mapping(raw.get("kafka"), "kafka", *_KAFKA_FIELDS, "output_topic")
                for field in ("bootstrap_servers", "input_topic", "output_topic", "consumer_group", "security", "invalid_input"):
                    if broker.get(field) != root_broker.get(field):
                        raise ConfigError("kafka: managed pipeline routing and trust changes require deployment approval")
                security = broker.get("security")
                if isinstance(security, dict) and "ssl_ca_location" in security:
                    _inside(security["ssl_ca_location"], "kafka.security.ssl_ca_location", bootstrap.directory)
                try:
                    with NamedTemporaryFile(mode="w", encoding="utf-8", suffix=".tmp", dir=bootstrap.directory,
                                            delete_on_close=False) as file:
                        file.write(candidate)
                        file.close()
                        checked = load_root_cause_config(Path(file.name), preview=not live)
                except OSError:
                    raise ConfigError("root-cause: cannot validate managed configuration") from None
                if checked.live is None:
                    raise ConfigError("kafka: settings required for root-cause operation")
                return {"enabled": checked.enabled,
                        "max_active_scopes": checked.limits.max_active_scopes if checked.limits else None,
                        "input_topic": checked.live.input_topic, "output_topic": checked.live.output_topic}

            validators["root-cause"] = validate_root
        control = Control(databases[1], validators)
        try:
            control.reconcile_startup()
            control.seed("operator", bootstrap.settings_yaml)
            if managed_settings is not None:
                control.seed("root-cause", managed_settings)
        except ControlError as error:
            raise ConfigError(str(error)) from None
        except StorageError as error:
            _LOG.error("operator_failure stage=audit category=%s", error.code)
            return 1
        add_control_routes(app, control)
        current: tuple[Intake, Thread, str] | None = None
        startup_failure: tuple[str, str] | None = None
        initial_phase = "running"
        runtime_lock = Lock()

        def prepare(component: str, revision: str, candidate: str):
            if component == "root-cause" and managed is not None:
                return managed.prepare(revision, candidate)
            with runtime_lock:
                running = current
            if running is not None and running[1].is_alive():
                raise ControlError(409, "worker_active", "Stop or restart the active worker before starting another.")
            try:
                settings = parse_settings(parse_yaml(candidate), bootstrap.directory, resolve=True)
                check_live_topics(settings.kafka, publishes_results=False)
            except ConfigError as error:
                raise ControlError(422, "invalid_configuration", str(error)) from None
            except TransportError:
                raise ControlError(503, "required_topic_unavailable", "The required result source is not available.") from None
            intake = Intake(settings.kafka, store, settings.generation, settings.retention_seconds,
                            policy=control.retention, disk_budget=settings.disk_budget_bytes)
            worker = Thread(target=intake.run, name="operator-intake", daemon=True)
            def release() -> None:
                nonlocal current
                try:
                    worker.start()
                except RuntimeError:
                    raise ControlError(503, "release_unconfirmed", "The worker did not confirm release.") from None
                with runtime_lock:
                    current = intake, worker, revision
            return release

        def stop(component: str) -> bool:
            if component == "root-cause" and managed is not None:
                return managed.stop()
            with runtime_lock:
                running = current
            if running is None:
                return True
            intake, worker, _ = running
            intake.request_stop()
            worker.join(intake.config.shutdown_timeout_ms / 1000)
            return not worker.is_alive() and intake.failure is None

        stopped = Event()
        def supervise_worker() -> None:
            nonlocal initial_phase, startup_failure
            try:
                selected = control.selected_settings("operator")
                if selected and control.may_start("operator"):
                    try:
                        start = prepare("operator", *selected)
                        control.record("deployment-service", "startup", "operator", "approved")
                        start()
                    except ControlError as error:
                        control.record("deployment-service", "startup", "operator", "failed", reason=error.code)
                        _LOG.error("operator_failure stage=startup category=%s", error.code)
                        startup_failure = "startup", error.code
                elif selected:
                    if control.has_indeterminate("operator"):
                        startup_failure = "startup", "lifecycle_reconciliation_required"
                        _LOG.error("operator_failure stage=startup category=lifecycle_reconciliation_required")
                    else:
                        initial_phase = "stopped"
                next_maintenance = monotonic() + 5.0
                while not stopped.wait(0.15):
                    control.dispatch(stop, prepare)
                    if monotonic() >= next_maintenance:
                        control.cleanup()
                        control.database.checkpoint()
                        next_maintenance = monotonic() + 5.0
            except StorageError as error:
                _LOG.error("operator_failure stage=audit category=%s", error.code)
                startup_failure = "audit", error.code
        supervision = Thread(target=supervise_worker, name="operator-control", daemon=True)

        def snapshot() -> dict[str, object]:
            now = wall_clock()
            with runtime_lock:
                running = current
            latest, previous, failure, phase = running[0].health() if running else (None, None, None, initial_phase)
            coverage, storage_failure = coverage_or_failure(store, now)
            result = pipeline_status(latest, previous, now, running[2] if running else None,
                                     failure=failure or storage_failure or (startup_failure if running is None else None),
                                     phase=phase, coverage=coverage)
            try:
                result["recent_failures"] = store.operations(now)
            except StorageError as error:
                _LOG.warning("operator_failure stage=diagnostics category=%s", error.code)
                result["recent_failures"] = None
            components = result["components"]
            measurements = result["measurements"]
            active = result["active_revisions"]
            if isinstance(components, dict) and isinstance(measurements, list) and isinstance(active, dict):
                for component, report in reports.items():
                    state, observation = read_stage_report(report, now, component)
                    components[component] = state
                    measurements.extend(observation)
                    if "active_revision" in state:
                        active[component] = state["active_revision"]
            return result

        add_status_routes(app, snapshot)
        server = uvicorn.Server(uvicorn.Config(
            app, host=bootstrap.host, port=bootstrap.port, access_log=False,
            proxy_headers=False, server_header=False, backlog=128, timeout_keep_alive=5,
            timeout_graceful_shutdown=bootstrap.settings.kafka.shutdown_timeout_ms // 1000,
            ssl_certfile=str(bootstrap.cert), ssl_keyfile=str(bootstrap.key),
        ))
        supervision.start()
        try:
            server.run()
        except SystemExit as error:
            if error.code == 1:
                _LOG.error("operator_failure stage=listener category=startup_failed")
                return 1
            raise
        finally:
            stopped.set()
            deadline = monotonic() + bootstrap.settings.kafka.shutdown_timeout_ms / 1000
            supervision.join(max(0, deadline - monotonic()))
        if supervision.is_alive():
            _LOG.error("operator_failure stage=shutdown category=intake_unconfirmed")
            return 1
        try:
            control.record("deployment-service", "host_shutdown", "operator", "requested")
        except StorageError as error:
            _LOG.error("operator_failure stage=audit category=%s", error.code)
            stop("operator")
            return 1
        clean = stop("operator")
        try:
            control.record("deployment-service", "host_shutdown", "operator", "applied" if clean else "failed",
                           reason=None if clean else "intake_unconfirmed")
        except StorageError as error:
            _LOG.error("operator_failure stage=audit category=%s", error.code)
            return 1
        if not clean:
            _LOG.error("operator_failure stage=shutdown category=intake_unconfirmed")
            return 1
        if not server.started:
            _LOG.error("operator_failure stage=listener category=startup_unconfirmed")
            return 1
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="logsense-operator", description="Host protected LogSense operator workflows.")
    commands = parser.add_subparsers(dest="command", required=True)
    supervise = commands.add_parser("supervise", help="start the operator HTTPS service")
    supervise.add_argument("--bootstrap", required=True, type=Path)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        return _supervise(load_bootstrap(args.bootstrap))
    except ConfigError as error:
        _LOG.error("operator_configuration_error %s", error)
        return 2
    except ModuleNotFoundError as error:
        if error.name not in {"uvicorn", "fastapi", "jwt", "cryptography"}:
            raise
        _LOG.error("operator_failure stage=startup category=operator_extra_required")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
