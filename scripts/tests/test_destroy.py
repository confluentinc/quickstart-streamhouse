"""A failed airline-demo destroy must not go on to destroy core underneath it,
unless all that's left is the provider integration core's destroy removes."""

import subprocess
import sys

import pytest

from scripts import destroy, setup_rtce


@pytest.fixture(autouse=True)
def _no_real_mcp_cleanup(monkeypatch):
    """A full destroy edits the user's Claude and Codex config; keep tests off the real ones."""
    monkeypatch.setattr(destroy, "unregister_rtce_server", lambda: None)
    monkeypatch.setattr(destroy, "_cleanup_mcp", lambda root: None)


def _deployment(tmp_path, monkeypatch, roots=("airline-demo", "core")):
    (tmp_path / "credentials.env").write_text("TF_VAR_resource_prefix=test\n", encoding="utf-8")
    for env in roots:
        (tmp_path / "terraform" / env).mkdir(parents=True)
        (tmp_path / "terraform" / env / "terraform.tfstate").write_text("{}", encoding="utf-8")
    monkeypatch.setattr(destroy, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(sys, "argv", ["destroy", "--testing"])


def test_failed_demo_destroy_keeps_core(tmp_path, monkeypatch):
    _deployment(tmp_path, monkeypatch)

    attempted = []

    def fake_destroy(env_path):
        attempted.append(env_path.name)
        return env_path.name != "airline-demo"

    monkeypatch.setattr(destroy, "run_terraform_destroy", fake_destroy)
    monkeypatch.setattr(destroy, "release_provider_integration", lambda env_path: False)

    with pytest.raises(SystemExit) as exit_info:
        destroy.main()

    assert exit_info.value.code == 1
    assert attempted == ["airline-demo"]
    assert (tmp_path / "terraform" / "core" / "terraform.tfstate").exists()


def test_stuck_provider_integration_is_left_to_core(tmp_path, monkeypatch):
    _deployment(tmp_path, monkeypatch, roots=("tableflow", "airline-demo", "core"))
    attempted = []
    released = []

    def fake_destroy(env_path):
        attempted.append(env_path.name)
        return env_path.name != "tableflow" or bool(released)

    monkeypatch.setattr(destroy, "run_terraform_destroy", fake_destroy)
    monkeypatch.setattr(
        destroy, "release_provider_integration", lambda env_path: released.append(env_path.name) or True
    )

    destroy.main()

    assert released == ["tableflow"]
    assert attempted == ["tableflow", "tableflow", "airline-demo", "core"]


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("data.aws_caller_identity.current[0]\n" + destroy.TABLEFLOW_PROVIDER_INTEGRATION + "\n", True),
        (
            destroy.TABLEFLOW_PROVIDER_INTEGRATION + '\nconfluent_tag.demo["PII"]\nconfluent_tag.demo["RAW_DATA"]\n',
            True,
        ),
        ('confluent_tag.demo["PII"]\n', True),
        (destroy.TABLEFLOW_PROVIDER_INTEGRATION + "\naws_s3_bucket.analytics[0]\n", False),
        ("aws_s3_bucket.analytics[0]\n", False),
    ],
)
def test_release_only_when_integration_and_tags_are_all_that_is_left(tmp_path, monkeypatch, state, expected):
    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout=state if cmd[2] == "list" else "")

    monkeypatch.setattr(destroy.subprocess, "run", fake_run)

    assert destroy.release_provider_integration(tmp_path) is expected
    assert (any(cmd[:3] == ["terraform", "state", "rm"] for cmd in calls)) is expected


def test_destroy_stops_the_local_datagen_stream(tmp_path, monkeypatch):
    _deployment(tmp_path, monkeypatch)
    monkeypatch.setattr(destroy, "run_terraform_destroy", lambda env_path: True)
    pid_file = tmp_path / "tmp" / "datagen.pid"
    pid_file.parent.mkdir()
    pid_file.write_text("999999", encoding="utf-8")  # not a process that exists, so nothing is killed

    destroy.main()

    assert not pid_file.exists()


@pytest.mark.parametrize(
    ("lab", "dashboards"),
    [
        (None, ["airport-app", "f1-pitwall"]),
        ("flight-disruptions", ["airport-app"]),
        ("agentic-pit-decisions", ["f1-pitwall"]),
    ],
)
def test_destroy_stops_only_selected_dashboards(tmp_path, monkeypatch, lab, dashboards):
    _deployment(tmp_path, monkeypatch)
    if lab:
        monkeypatch.setattr(sys, "argv", [*sys.argv, "--lab", lab])
    stopped = []
    monkeypatch.setattr(destroy, "stop_dashboard", lambda root, server: stopped.append((root, server)))
    monkeypatch.setattr(destroy, "run_terraform_destroy", lambda env_path: True)

    destroy.main()

    assert stopped == [(tmp_path, server) for server in dashboards]


def test_destroy_unregisters_the_rtce_mcp_server(tmp_path, monkeypatch):
    _deployment(tmp_path, monkeypatch)
    monkeypatch.setattr(destroy, "run_terraform_destroy", lambda env_path: True)
    removed = []
    monkeypatch.setattr(destroy, "unregister_rtce_server", lambda: removed.append(True))

    destroy.main()

    assert removed == [True]


def test_unregister_removes_direct_write_and_codex_entries(tmp_path, monkeypatch):
    import json

    name = setup_rtce._DEFAULT_SERVER_NAME
    monkeypatch.setattr(setup_rtce.Path, "home", lambda: tmp_path)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(setup_rtce.subprocess, "run", lambda *a, **k: None)

    project = setup_rtce._PROJECT_ROOT.as_posix()
    claude_json = tmp_path / ".claude.json"
    claude_json.write_text(
        json.dumps({"projects": {project: {"mcpServers": {name: {"type": "http"}, "other": {}}}}}),
        encoding="utf-8",
    )
    codex = tmp_path / ".codex" / "config.toml"
    codex.parent.mkdir()
    codex.write_text(f'[mcp_servers.{name}]\nurl = "x"\n\n[mcp_servers.other]\nurl = "y"\n', encoding="utf-8")

    setup_rtce.unregister_rtce_server()

    servers = json.loads(claude_json.read_text(encoding="utf-8"))["projects"][project]["mcpServers"]
    assert servers == {"other": {}}
    assert name not in codex.read_text(encoding="utf-8")
    assert "[mcp_servers.other]" in codex.read_text(encoding="utf-8")


def test_unregister_with_nothing_registered_is_a_noop(tmp_path, monkeypatch):
    monkeypatch.setattr(setup_rtce.Path, "home", lambda: tmp_path)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(setup_rtce.subprocess, "run", lambda *a, **k: None)

    setup_rtce.unregister_rtce_server()


def test_destroy_clears_the_deleted_rtce_key_from_credentials(tmp_path, monkeypatch):
    _deployment(tmp_path, monkeypatch)
    creds = tmp_path / "credentials.env"
    creds.write_text(
        "TF_VAR_resource_prefix=test\nCONFLUENT_RTCE_API_KEY=abc\nCONFLUENT_RTCE_API_SECRET=def\n", encoding="utf-8"
    )
    monkeypatch.setattr(destroy, "run_terraform_destroy", lambda env_path: True)

    destroy.main()

    text = creds.read_text(encoding="utf-8")
    assert "CONFLUENT_RTCE_API" not in text
    assert "TF_VAR_resource_prefix=test" in text


CORE_STATE = (
    '{"resources": [{"mode": "managed", "type": "confluent_environment", "name": "staging",'
    ' "instances": [{"attributes": {"id": "env-gone"}}]}]}'
)
CORE_RESOURCES = (
    "data.confluent_schema_registry_cluster.sr-cluster\n"
    "confluent_environment.staging[0]\n"
    "confluent_kafka_cluster.standard\n"
    "confluent_api_key.app-manager-kafka-api-key\n"
    "confluent_kafka_acl.app-manager-read-on-topic[0]\n"
    "confluent_role_binding.rtce-reader-developer-read[0]\n"
    "confluent_service_account.app-manager[0]\n"
    "confluent_service_account.rtce-reader[0]\n"
    "random_id.resource_suffix\n"
)


@pytest.mark.parametrize(
    ("describe", "expected"),
    [
        (subprocess.CompletedProcess([], 1, stdout="", stderr="Error: Resource Not Found\n"), True),
        (subprocess.CompletedProcess([], 0, stdout='{"id": "env-gone"}', stderr=""), False),
        (subprocess.CompletedProcess([], 1, stdout="", stderr="Error: Forbidden Access\n"), False),
    ],
)
def test_deleted_environment_leaves_only_service_accounts_to_destroy(tmp_path, monkeypatch, describe, expected):
    (tmp_path / "terraform.tfstate").write_text(CORE_STATE, encoding="utf-8")
    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        if cmd[1] == "environment":
            return describe
        return subprocess.CompletedProcess(cmd, 0, stdout=CORE_RESOURCES if cmd[2] == "list" else "")

    monkeypatch.setattr(destroy.subprocess, "run", fake_run)

    assert destroy.release_deleted_environment(tmp_path) is expected
    removed = [cmd[3:] for cmd in calls if cmd[:3] == ["terraform", "state", "rm"]]
    if not expected:
        assert removed == []
        return
    assert removed == [
        [
            "confluent_environment.staging[0]",
            "confluent_kafka_cluster.standard",
            "confluent_api_key.app-manager-kafka-api-key",
            "confluent_kafka_acl.app-manager-read-on-topic[0]",
            "confluent_role_binding.rtce-reader-developer-read[0]",
        ]
    ]


def test_brought_environment_is_never_released(tmp_path, monkeypatch):
    """An existing environment's ID sits in a data source, not a managed resource, so it is left alone."""
    (tmp_path / "terraform.tfstate").write_text(
        '{"resources": [{"mode": "data", "type": "confluent_environment", "name": "existing",'
        ' "instances": [{"attributes": {"id": "env-mine"}}]}]}',
        encoding="utf-8",
    )
    monkeypatch.setattr(destroy.subprocess, "run", lambda *a, **k: pytest.fail("ran a command"))

    assert destroy.release_deleted_environment(tmp_path) is False


def test_core_checks_for_a_deleted_environment_before_destroying(tmp_path, monkeypatch):
    _deployment(tmp_path, monkeypatch)
    order = []
    monkeypatch.setattr(destroy, "release_deleted_environment", lambda env_path: order.append("release") or False)
    monkeypatch.setattr(destroy, "run_terraform_destroy", lambda env_path: order.append(env_path.name) or True)

    destroy.main()

    assert order == ["airline-demo", "release", "core"]


def test_sign_out_runs_confluent_logout_and_never_fails_destroy(monkeypatch):
    calls = []
    monkeypatch.setattr(destroy.subprocess, "run", lambda cmd, **kwargs: calls.append(cmd[1:]))
    destroy._sign_out()
    assert calls == [["logout"]]

    def missing(cmd, **kwargs):
        raise FileNotFoundError(cmd[0])

    monkeypatch.setattr(destroy.subprocess, "run", missing)
    destroy._sign_out()  # no confluent on PATH: destroy still finishes
