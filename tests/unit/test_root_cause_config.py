from pathlib import Path

import pytest
import yaml

from logsense_agent.config import ConfigError

FIXTURE = Path(__file__).parents[1] / "fixtures" / "root_cause" / "analysis.yaml"


def settings():
    return yaml.safe_load(FIXTURE.read_text(encoding="utf-8"))


def load_settings(tmp_path, data, *, preview=True):
    from logsense_agent.root_cause.config import load_root_cause_config

    path = tmp_path / "analysis.yaml"
    path.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    return load_root_cause_config(path, preview=preview)


def test_load_example_and_offline_preview(tmp_path, monkeypatch):
    data = settings()
    data["kafka"] = {
        "bootstrap_servers": ["localhost:9092"],
        "security": {"protocol": "SASL_SSL", "sasl_mechanism": "PLAIN",
                     "sasl_username_env": "ROOT_CAUSE_NO_USER", "sasl_password_env": "ROOT_CAUSE_NO_PASSWORD"},
    }
    monkeypatch.delenv("ROOT_CAUSE_NO_USER", raising=False)
    monkeypatch.delenv("ROOT_CAUSE_NO_PASSWORD", raising=False)
    config = load_settings(tmp_path, data)
    assert config.enabled and len(config.findings) == 3 and len(config.indicators) == 4
    assert config.live is not None and config.live.input_topic == "logs-correlated"
    assert config.live.security.username is None
    with pytest.raises(ConfigError, match="username_env"):
        load_settings(tmp_path, data, preview=False)


@pytest.mark.parametrize("section,key,value,error", [
    ("limits", "allowed_lateness_seconds", -1, "allowed_lateness_seconds"),
    ("limits", "max_active_scopes", True, "max_active_scopes"),
    ("limits", "max_events_per_scope", 5001, "max_events_per_scope"),
    ("operation", "field", "not-mapped", "operation.field"),
    ("facts", "bad", {"source": "raw.content", "type": "text"}, "unsupported fact source"),
    ("facts", "bad", {"source": "parsed.message", "type": "text"}, "requires extract"),
])
def test_invalid_analysis_settings(tmp_path, section, key, value, error):
    data = settings()
    data["root_cause_analysis"][section][key] = value
    with pytest.raises(ConfigError, match=error):
        load_settings(tmp_path, data)


def test_reject_duplicate_rules_time_only_support_and_invalid_supersession(tmp_path):
    for edit, error in [
        (lambda rules: rules.append(rules[0]), "duplicate rule ID"),
        (lambda rules: rules[2]["support"].update(relations=[{"kind": "application_before"}]),
         "non-time relationship"),
        (lambda rules: rules[-2].update(supersedes=["dependency-timeout"]), "supersedes"),
    ]:
        data = settings()
        edit(data["root_cause_analysis"]["packs"][0]["rules"])
        with pytest.raises(ConfigError, match=error):
            load_settings(tmp_path, data)


def test_disabled_and_live_destinations(tmp_path):
    data = {"root_cause_analysis": {"enabled": False}}
    assert not load_settings(tmp_path, data).enabled
    data["kafka"] = {"bootstrap_servers": ["localhost:9092"], "input_topic": "same", "output_topic": "same"}
    with pytest.raises(ConfigError, match="distinct"):
        load_settings(tmp_path, data)


def test_reject_excess_combined_retention(tmp_path):
    data = settings()
    data["root_cause_analysis"]["limits"].update(max_active_scopes=1000, max_events_per_scope=5000)
    with pytest.raises(ConfigError, match="combined"):
        load_settings(tmp_path, data)


def test_disabled_pack_validates_its_targets_without_activating_them(tmp_path):
    data = settings()
    analysis = data["root_cause_analysis"]
    pack = analysis["packs"][0]
    pack["enabled"] = False
    active = dict(pack["rules"][0], id="enabled-candidate")
    analysis["packs"].append({"id": "selected", "rules": [active]})
    analysis["recovery"] = {"enabled": False}
    config = load_settings(tmp_path, data)
    assert [rule.id for rule in config.findings] == ["enabled-candidate"] and not config.indicators
    pack["rules"][-2]["supersedes"] = ["no-such-indicator"]
    with pytest.raises(ConfigError, match="supersedes"):
        load_settings(tmp_path, data)
