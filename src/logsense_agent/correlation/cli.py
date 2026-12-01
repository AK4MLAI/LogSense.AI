import argparse
import logging
import signal
import sys
from pathlib import Path

from ..config import ConfigError
from ..event_codec import JsonObject
from ..identity.transport import KafkaTransport, TransportError
from ..stream_runtime import StreamDecision, StreamStage, Transport, preview_events
from .analyzer import CorrelationAnalyzer
from .config import CorrelationConfig, load_correlation_config
from .events import ADDITION, STATUSES, decode_event
from .state import StateInvariantError

_LOG = logging.getLogger(__name__)


def _interpret(analyzer: CorrelationAnalyzer, event: JsonObject) -> StreamDecision:
    try:
        result = analyzer.analyze(event)
    except StateInvariantError:
        raise TransportError("state", "state_invariant_failure") from None
    status = result["status"]
    if not isinstance(status, str):
        raise TypeError("correlation status must be text")
    return StreamDecision(result, status)


def build_stage(config: CorrelationConfig, transport: Transport) -> StreamStage:
    if config.live is None:
        raise ConfigError("kafka: settings required for live operation")
    analyzer = CorrelationAnalyzer(config)
    return StreamStage(config.live, transport, addition=ADDITION, decode=decode_event,
                       interpret=lambda event: _interpret(analyzer, event), statuses=STATUSES,
                       logger=_LOG, report_details=analyzer.report)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="logsense-correlate", description="Correlate related log events.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="consume and correlate enriched log events")
    run.add_argument("--config", type=Path, required=True)
    preview = commands.add_parser("preview", help="correlate ordered NDJSON without contacting Kafka")
    preview.add_argument("--config", type=Path, required=True)
    preview.add_argument("--input", type=Path, required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = load_correlation_config(args.config, preview=args.command == "preview")
        logging.getLogger().setLevel(config.log_level)
        if args.command == "preview":
            analyzer = CorrelationAnalyzer(config)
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
