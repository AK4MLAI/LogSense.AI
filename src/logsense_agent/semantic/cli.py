import argparse
import logging
import signal
import sys
from pathlib import Path

from ..config import ConfigError
from ..event_codec import JsonObject
from ..identity.transport import KafkaTransport, TransportError
from ..stream_config import LiveConfig
from ..stream_runtime import StreamDecision, StreamStage, Transport, preview_events
from .config import Rule, load_semantic_config
from .events import decode_event
from .resolver import resolve

_LOG = logging.getLogger(__name__)


def _interpret(event: JsonObject, rules: tuple[Rule, ...]) -> StreamDecision:
    result = resolve(event, rules)
    return StreamDecision(dict(result), result["status"], len(result["extraction_issues"]))


def build_stage(config: LiveConfig, rules: tuple[Rule, ...], transport: Transport) -> StreamStage:
    return StreamStage(config, transport, addition="semantic", decode=decode_event,
                       interpret=lambda event: _interpret(event, rules),
                       statuses=("classified", "partial", "unknown", "ambiguous"),
                       logger=_LOG, report_extraction_issues=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="logsense-semantic", description="Interpret individual log events.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="consume and interpret log events")
    run.add_argument("--config", type=Path, required=True)
    preview = commands.add_parser("preview", help="interpret a local NDJSON file without contacting Kafka")
    preview.add_argument("--config", type=Path, required=True)
    preview.add_argument("--input", type=Path, required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = load_semantic_config(args.config, preview=args.command == "preview")
        if args.command == "preview":
            return preview_events(args.input, "semantic", decode_event, lambda event: _interpret(event, config.rules))
        live = config.live
        if live is None:
            raise ConfigError("kafka: settings required for live operation")
        transport = KafkaTransport(live, stage="semantic")
    except ConfigError as error:
        print(f"configuration_error {error}", file=sys.stderr)
        return 2
    except TransportError as error:
        print(f"semantic_failure stage={error.stage} category={error.reason}", file=sys.stderr)
        return 1

    logging.getLogger().setLevel(config.log_level)
    stage = build_stage(live, config.rules, transport)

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
