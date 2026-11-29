"""Windows: what PowerShell pipes in, a credentials.env that OneDrive or antivirus holds open, flaky proxies."""

import http.client
import io
import json

from dotenv import dotenv_values

from scripts import deploy, destroy, existing_env, lightning_table, setup_rtce
from scripts.destroy import _iam_api_key as real_iam_api_key  # imported before conftest stubs it

REPLY = {"result": {"schema": {"columns": [{"name": "reasoning"}]}, "data": [["The tire is at 145°C — “critical”."]]}}


def test_powershell_7_utf8_with_a_bom_prints_the_table(monkeypatch, capsys):
    """Windows Python reads piped stdin as cp1252: a ” (bytes E2 80 9D) crashed it, and the BOM wasn't stripped."""
    data = b"\xef\xbb\xbf" + json.dumps(REPLY, ensure_ascii=False).encode("utf-8")
    monkeypatch.setattr(lightning_table.sys, "stdin", io.TextIOWrapper(io.BytesIO(data), encoding="cp1252"))
    lightning_table.main()
    out = capsys.readouterr().out
    assert "145°C — “critical”." in out and "1 row(s)" in out


def test_the_powershell_command_asks_for_tls_1_2(monkeypatch):
    """Some stock Windows PowerShell 5.1 installs don't offer TLS 1.2, so Invoke-RestMethod fails to connect."""
    monkeypatch.setattr(setup_rtce.sys, "platform", "win32")
    infra = {"region": "us-east-1", "env_id": "env-1", "cluster_id": "lkc-1", "org_id": "o"}
    command = setup_rtce.lightning_command(infra, "key", "secret", "car_telemetry")
    assert command.startswith("[Net.ServicePointManager]::SecurityProtocol = 'Tls12'; Invoke-RestMethod")


def test_held_back_writes_keep_values_with_quotes(monkeypatch, tmp_path):
    """The locked-file flush wrote k='v', which broke a saved password containing a quote."""
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("", encoding="utf-8")
    tricky = "pa'ss\"wo\\rd"
    monkeypatch.setattr(deploy, "_pending_writes", {"CONFLUENT_PASSWORD": tricky})
    monkeypatch.setattr(deploy, "_write_failed", True)
    deploy._flush_pending_writes(creds_file)
    assert dotenv_values(creds_file)["CONFLUENT_PASSWORD"] == tricky


def _locked(*a, **k):
    raise PermissionError("credentials.env is open in another program")


def _creds(tmp_path, extra=""):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(
        "TF_VAR_confluent_cloud_api_key=KEY1\nTF_VAR_confluent_cloud_api_secret=SECRET1\n" + extra, encoding="utf-8"
    )
    return creds_file


def test_a_locked_file_after_deleting_the_key_doesnt_crash_destroy(monkeypatch, tmp_path, capsys):
    creds_file = _creds(tmp_path)
    calls = iter([(200, {"spec": {"description": "streamhouse deploy key"}}), (204, {})])
    monkeypatch.setattr(destroy, "_iam_api_key", lambda *a: next(calls))
    monkeypatch.setattr(destroy, "unset_key", _locked)
    monkeypatch.setattr(destroy.time, "sleep", lambda s: None)
    destroy._delete_deploy_key(creds_file)
    out = capsys.readouterr().out
    assert "Deleted the deploy API key" in out and "TF_VAR_confluent_cloud_api_key" in out  # says what to remove


def test_a_locked_file_doesnt_crash_a_lab_only_destroy(monkeypatch, tmp_path, capsys):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("DEPLOY_LABS=flight-disruptions\nTF_VAR_workshop=true\n", encoding="utf-8")
    monkeypatch.setattr(destroy, "unset_key", _locked)
    monkeypatch.setattr(destroy.time, "sleep", lambda s: None)
    destroy._forget_lab(creds_file, "flight-disruptions")
    assert "credentials.env is busy" in capsys.readouterr().out


def test_a_key_already_deleted_is_forgotten_quietly(monkeypatch, tmp_path, capsys):
    """The API rejects the key and the deploying account's CLI can't see it either: it's gone, not lost."""
    creds_file = _creds(tmp_path, "CONFLUENT_DEPLOYED_AS=owner@example.com\nCONFLUENT_DEPLOYED_ORG=org-1\n")
    monkeypatch.setattr(destroy, "_iam_api_key", lambda *a: (401, {}))
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: None)
    monkeypatch.setattr(existing_env, "signed_in_email", lambda: "owner@example.com")
    monkeypatch.setattr(existing_env, "signed_in_org_id", lambda: "org-1")
    destroy._delete_deploy_key(creds_file)
    assert "Couldn't check" not in capsys.readouterr().out
    assert "TF_VAR_confluent_cloud_api_key" not in dotenv_values(creds_file)


def test_a_key_another_account_cant_see_is_kept(monkeypatch, tmp_path, capsys):
    creds_file = _creds(tmp_path, "CONFLUENT_DEPLOYED_AS=owner@example.com\nCONFLUENT_DEPLOYED_ORG=org-1\n")
    monkeypatch.setattr(destroy, "_iam_api_key", lambda *a: (401, {}))
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: None)
    monkeypatch.setattr(existing_env, "signed_in_email", lambda: "someone@example.com")
    monkeypatch.setattr(existing_env, "signed_in_org_id", lambda: "org-1")
    destroy._delete_deploy_key(creds_file)
    assert "Couldn't check" in capsys.readouterr().out
    assert dotenv_values(creds_file)["TF_VAR_confluent_cloud_api_key"] == "KEY1"


def test_a_proxy_cutting_the_reply_short_falls_back(monkeypatch):
    def cut(*a, **k):
        raise http.client.IncompleteRead(b"")

    monkeypatch.setattr(destroy.urllib.request, "urlopen", cut)
    assert real_iam_api_key("GET", "KEY1", "SECRET1") == (None, {})
