import argparse
import logging
import signal
import sys
from pathlib import Path

from ..config import ConfigError
from ..stream_runtime import preview_events
from .config import RuleConfig, load_identity_config
from .events import decode_event
from .runtime import IdentityStage, interpret
from .transport import KafkaTransport, TransportError

_LOG = logging.getLogger(__name__)


def _preview(path: Path, rules: RuleConfig) -> int:
    return preview_events(path, "identity", decode_event, lambda event: interpret(event, rules))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="logsense-identity", description="Resolve identity for ingested logs.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="consume and enrich log events")
    run.add_argument("--config", type=Path, required=True)
    preview = commands.add_parser("preview", help="enrich a local NDJSON file without contacting Kafka")
    preview.add_argument("--config", type=Path, required=True)
    preview.add_argument("--input", type=Path, required=True)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        config = load_identity_config(args.config, preview=args.command == "preview")
        if args.command == "preview":
            return _preview(args.input, config.rules)
        live = config.live
        if live is None:
            raise ConfigError("kafka: settings required for live operation")
        transport = KafkaTransport(live)
    except ConfigError as error:
        print(f"configuration_error {error}", file=sys.stderr)
        return 2
    except TransportError as error:
        _LOG.error("identity_failure stage=%s category=%s", error.stage, error.reason)
        return 1
    logging.getLogger().setLevel(config.log_level)
    stage = IdentityStage(live, config.rules, transport)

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
