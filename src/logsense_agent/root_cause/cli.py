import argparse
import logging
import signal
import sys
from pathlib import Path

from ..config import ConfigError
from ..event_codec import JsonObject
from ..identity.transport import KafkaTransport, TransportError
from ..stream_runtime import StreamDecision, StreamStage, Transport, preview_events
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


def build_stage(config: RootCauseConfig, transport: Transport) -> StreamStage:
    if config.live is None:
        raise ConfigError("kafka: settings required for live operation")
    analyzer = RootCauseAnalyzer(config)
    return StreamStage(config.live, transport, addition=ADDITION, decode=decode_event,
                       interpret=lambda event: _interpret(analyzer, event), statuses=STATUSES,
                       logger=_LOG, report_details=analyzer.report)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog=COMMAND, description="Assess possible causes and recovery from correlated logs.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="consume correlated events and publish analysis snapshots")
    run.add_argument("--config", type=Path, required=True)
    preview = commands.add_parser("preview", help="analyze ordered NDJSON without contacting Kafka")
    preview.add_argument("--config", type=Path, required=True)
    preview.add_argument("--input", type=Path, required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = load_root_cause_config(args.config, preview=args.command == "preview")
        if args.command == "preview":
            analyzer = RootCauseAnalyzer(config)
            return preview_events(args.input, ADDITION, decode_event, lambda event: _interpret(analyzer, event))
        if config.live is None:
            raise ConfigError("kafka: settings required for live operation")
        stage = build_stage(config, KafkaTransport(config.live, stage=ADDITION))
    except ConfigError as error:
        print(f"configuration_error {error}", file=sys.stderr)
        return 2
    except TransportError as error:
        print(f"{ADDITION}_failure stage={error.stage} category={error.reason}", file=sys.stderr)
        return 1

    logging.getLogger().setLevel(config.log_level)

    def stop(_signum: int, _frame: object) -> None:
        stage.request_stop()

    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        return stage.run()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    raise SystemExit(main())
