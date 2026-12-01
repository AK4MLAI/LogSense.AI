import argparse
import logging
import signal
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path
from threading import Event, Thread
from time import monotonic, sleep

from ..config import ConfigError
from ..event_codec import JsonObject
from ..identity.transport import KafkaTransport, TransportError, check_live_topics
from ..stream_runtime import StageReport, StreamDecision, StreamStage, Transport, preview_events
from .analyzer import RootCauseAnalyzer
from .config import ADDITION, COMMAND, RootCauseConfig, load_root_cause_config
from .events import STATUSES, decode_event

_LOG = logging.getLogger(__name__)


def _interpret(analyzer: RootCauseAnalyzer, event: JsonObject) -> StreamDecision:
    block = analyzer.analyze(event)
    status = block["status"]
    if not isinstance(status, str):
        raise TypeError("analysis status must be text")
    return StreamDecision(block, status)


def build_stage(config: RootCauseConfig, transport: Transport, *, reporter: StageReport | None = None) -> StreamStage:
    if config.live is None:
        raise ConfigError("kafka: settings required for live operation")
    analyzer = RootCauseAnalyzer(config)
    return StreamStage(config.live, transport, addition=ADDITION, decode=decode_event,
                       interpret=lambda event: _interpret(analyzer, event), statuses=STATUSES,
                       logger=_LOG, report_details=analyzer.report, stage_report=reporter)


def _finish_managed(gate: Path | None, code: int) -> int:
    if gate is not None:
        try:
            (gate / "stopped").write_text(str(code), encoding="ascii")
            (gate / "lease").unlink()
        except OSError:
            _LOG.error("%s_failure stage=managed_stop category=confirmation_failed", ADDITION)
            return 1
    return code


def _wait_for_release(gate: Path) -> bool:
    deadline = monotonic() + 15
    try:
        if not (gate / "lease").is_file():
            return False
        (gate / "ready").touch(exist_ok=False)
        while monotonic() < deadline and not (gate / "stop").exists():
            if (gate / "release").is_file():
                return True
            sleep(0.05)
    except OSError:
        _LOG.error("%s_failure stage=managed_start category=gate_unavailable", ADDITION)
    return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog=COMMAND, description="Assess possible causes and recovery from correlated logs.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="consume correlated events and publish analysis snapshots")
    run.add_argument("--config", type=Path, required=True)
    run.add_argument("--operator-report", type=Path, help="write safe periodic counters to a trusted local file")
    run.add_argument("--operator-gate", type=Path, help=argparse.SUPPRESS)
    run.add_argument("--operator-revision", help=argparse.SUPPRESS)
    preview = commands.add_parser("preview", help="analyze ordered NDJSON without contacting Kafka")
    preview.add_argument("--config", type=Path, required=True)
    preview.add_argument("--input", type=Path, required=True)
    args = parser.parse_args(argv)
    gate: Path | None = getattr(args, "operator_gate", None)
    log_options = {}
    if gate is not None:
        try:
            log_options["handlers"] = [RotatingFileHandler(
                gate / "worker.log", maxBytes=1_048_576, backupCount=2, encoding="utf-8",
            )]
        except OSError:
            print(f"{ADDITION}_failure stage=managed_start category=log_unavailable", file=sys.stderr)
            return _finish_managed(gate, 1)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", **log_options)
    reporter = None
    try:
        config = load_root_cause_config(args.config, preview=args.command == "preview")
        if args.command == "preview":
            analyzer = RootCauseAnalyzer(config)
            return preview_events(args.input, ADDITION, decode_event, lambda event: _interpret(analyzer, event))
        if config.live is None:
            raise ConfigError("kafka: settings required for live operation")
        if gate is not None:
            check_live_topics(config.live, publishes_results=True)
            if not _wait_for_release(gate):
                _LOG.error("%s_failure stage=managed_start category=release_unconfirmed", ADDITION)
                return _finish_managed(gate, 1)
        transport = KafkaTransport(config.live, stage=ADDITION)
        if args.operator_report is not None:
            limits = {"max_active_scopes": config.limits.max_active_scopes} if config.limits else {}
            reporter = StageReport(args.operator_report, _LOG, limits, args.operator_revision)
        stage = build_stage(config, transport, reporter=reporter)
    except ConfigError as error:
        print(f"configuration_error {error}", file=sys.stderr)
        return _finish_managed(gate, 2)
    except TransportError as error:
        print(f"{ADDITION}_failure stage={error.stage} category={error.reason}", file=sys.stderr)
        return _finish_managed(gate, 1)

    logging.getLogger().setLevel(config.log_level)

    def stop(_signum: int, _frame: object) -> None:
        stage.request_stop()

    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    done = Event()
    if gate is not None:
        def watch_stop(path: Path) -> None:
            while not done.wait(0.05):
                if (path / "stop").is_file():
                    stage.request_stop()
                    return

        Thread(target=watch_stop, args=(gate,), daemon=True).start()
    try:
        code = stage.run()
    finally:
        done.set()
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        if reporter is not None:
            reporter.close()
    return _finish_managed(gate, code)


if __name__ == "__main__":
    raise SystemExit(main())
