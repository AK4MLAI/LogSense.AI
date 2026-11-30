import argparse
import logging
import signal
from pathlib import Path

from .assembly import Assembler
from .config import ConfigError, load_config
from .parsers.java import JavaProfile
from .publisher import KafkaPublisher, ProducerSetupError
from .runtime import Agent, Input
from .sources.file import FileSource

_LOG = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="logsense-agent",
                                     description="Follow local application logs and publish them to Kafka.")
    parser.add_argument("--config", required=True, type=Path, help="path to the agent YAML configuration")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    profiles = {JavaProfile.name: JavaProfile()}
    try:
        config = load_config(args.config, frozenset(profiles))
        publisher = KafkaPublisher(config.kafka)
    except (ConfigError, ProducerSetupError) as error:
        _LOG.error("configuration_error %s", error)
        return 2
    logging.getLogger().setLevel(config.log_level)
    _LOG.info("configuration_loaded sources=%d", len(config.sources))
    sources: list[Input] = []
    for source_config in config.sources:
        adapter = FileSource(source_config)
        profile = profiles.get(source_config.parser)
        sources.append(Input(adapter, Assembler(adapter.source, profile.classify if profile else None), profile))
    agent = Agent(sources, publisher)

    def stop(_signum: int, _frame: object) -> None:
        agent.request_stop()

    previous = {sig: signal.signal(sig, stop) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        result = agent.run()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    return 1 if result.fatal or result.abandoned or result.unfinalized_sources else 0


if __name__ == "__main__":
    raise SystemExit(main())
