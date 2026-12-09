import base64
import json

import pytest

from scripts import presenter_card


def _deployment(tmp_path, card=True):
    core = tmp_path / "terraform" / "core"
    core.mkdir(parents=True)
    outputs = {
        "confluent_organization_id": "org-1",
        "confluent_environment_id": "env-abc",
        "confluent_kafka_cluster_id": "lkc-xyz",
        "cloud_region": "us-east-1",
        "rtce_global_api_key": "KEY",
        "rtce_global_api_secret": "SECRET",
    }
    state = {"outputs": {name: {"value": value} for name, value in outputs.items()}}
    (core / "terraform.tfstate").write_text(json.dumps(state), encoding="utf-8")
    if card:
        (tmp_path / "tmp").mkdir()
        (tmp_path / "tmp" / "always-on-card.env").write_text(
            "ALWAYS_ON_APP_URL='https://board'\nALWAYS_ON_APP_PASSWORD='pw'\n", encoding="utf-8"
        )


def test_card_has_everything_the_guide_uses(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _deployment(tmp_path)
    values = presenter_card.card_values(tmp_path)
    assert values["APP_URL"] == "https://board"
    assert values["ENV_ID"] == "env-abc" and values["CLUSTER_ID"] == "lkc-xyz"
    assert values["MCP_URL"].endswith("/organizations/org-1/environments/env-abc/kafka-clusters/lkc-xyz")
    assert base64.b64decode(values["TOKEN"]).decode() == "KEY:SECRET"
    text = presenter_card.render(values)
    assert "export TOKEN='" in text and "$env:TOKEN = '" in text


def test_card_needs_an_always_on_deploy(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    _deployment(tmp_path, card=False)
    with pytest.raises(SystemExit, match="deploy the always-on demo first"):
        presenter_card.card_values(tmp_path)
