"""Windows: what PowerShell pipes in, a credentials.env that OneDrive or antivirus holds open, flaky proxies."""

import http.client
import io
import json

import pytest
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


def test_a_locked_file_after_ready_warns_and_carries_on(monkeypatch, tmp_path, capsys):
    """Only the deploying account's name unsaved: a busy file after "y" warns and the deploy carries on."""
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("", encoding="utf-8")
    monkeypatch.setattr(deploy, "_pending_writes", {"CONFLUENT_DEPLOYED_AS": "a@example.com"})
    monkeypatch.setattr(deploy, "_write_failed", True)
    monkeypatch.setattr(deploy.time, "sleep", lambda s: None)

    def locked(*a, **k):
        raise PermissionError("in use")

    monkeypatch.setattr("builtins.open", locked)
    deploy._flush_pending_writes(creds_file, required=deploy._post_ready_flush_required())  # no SystemExit
    assert "CONFLUENT_DEPLOYED_AS" in capsys.readouterr().out


def test_a_brief_lock_on_the_flush_is_retried(monkeypatch, tmp_path):
    import builtins

    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("", encoding="utf-8")
    monkeypatch.setattr(deploy, "_pending_writes", {"TF_VAR_workshop": "true"})
    monkeypatch.setattr(deploy, "_write_failed", True)
    monkeypatch.setattr(deploy.time, "sleep", lambda s: None)
    real_open, tries = builtins.open, []

    def busy_once(file, mode="r", *a, **k):
        if "w" in mode and not tries:
            tries.append(1)
            raise PermissionError("in use")
        return real_open(file, mode, *a, **k)

    monkeypatch.setattr("builtins.open", busy_once)
    deploy._flush_pending_writes(creds_file)
    assert dotenv_values(creds_file)["TF_VAR_workshop"] == "true"


def test_the_already_deleted_shortcut_needs_a_confirmed_account(monkeypatch, tmp_path, capsys):
    """An unknown org (the CLI call failed) isn't proof the owner is signed in: keep the key and warn."""
    creds_file = _creds(tmp_path, "CONFLUENT_DEPLOYED_AS=owner@example.com\nCONFLUENT_DEPLOYED_ORG=org-1\n")
    monkeypatch.setattr(destroy, "_iam_api_key", lambda *a: (401, {}))
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: None)
    monkeypatch.setattr(existing_env, "signed_in_email", lambda: "owner@example.com")
    monkeypatch.setattr(existing_env, "signed_in_org_id", lambda: "")
    destroy._delete_deploy_key(creds_file)
    assert "Couldn't check" in capsys.readouterr().out
    assert dotenv_values(creds_file)["TF_VAR_confluent_cloud_api_key"] == "KEY1"


def test_a_retry_doesnt_try_to_remove_a_key_twice(monkeypatch, tmp_path, capsys):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("A=1\nB=2\n", encoding="utf-8")
    real_unset, calls = destroy.unset_key, []

    def flaky_unset(path, name, *a, **k):
        calls.append(name)
        if name == "B" and calls.count("B") == 1:
            raise PermissionError("in use")
        return real_unset(path, name, *a, **k)

    monkeypatch.setattr(destroy, "unset_key", flaky_unset)
    monkeypatch.setattr(destroy.time, "sleep", lambda s: None)
    assert destroy._edit_env(creds_file, {"A": None, "B": None})
    assert calls.count("A") == 1  # A was already gone on the retry
    assert dotenv_values(creds_file) == {}


@pytest.mark.parametrize("key", ["TF_VAR_workshop", "TF_VAR_existing_environment_id"])
def test_a_locked_file_after_ready_still_stops_for_settings_later_runs_need(monkeypatch, tmp_path, key):
    """Unsaved, the workshop setting makes the next deploy build the full demo over the workshop; stop instead."""
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("", encoding="utf-8")
    monkeypatch.setattr(deploy, "_pending_writes", {key: "x", "CONFLUENT_DEPLOYED_AS": "a@example.com"})
    monkeypatch.setattr(deploy, "_write_failed", True)
    monkeypatch.setattr(deploy.time, "sleep", lambda s: None)
    monkeypatch.setattr("builtins.open", lambda *a, **k: (_ for _ in ()).throw(PermissionError("in use")))
    with pytest.raises(SystemExit):
        deploy._flush_pending_writes(creds_file, required=deploy._post_ready_flush_required())


def test_a_retry_after_a_half_written_file_keeps_every_saved_value(monkeypatch, tmp_path):
    """If an attempt truncated the file and then failed, the retry must not rebuild it from the truncated copy."""
    import builtins

    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("CONFLUENT_PASSWORD=keepme\nTF_VAR_confluent_cloud_api_key=K\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "_pending_writes", {"TF_VAR_workshop": "true"})
    monkeypatch.setattr(deploy, "_write_failed", True)
    monkeypatch.setattr(deploy.time, "sleep", lambda s: None)
    real_open, failed = builtins.open, []

    def half_write(file, mode="r", *a, **k):
        handle = real_open(file, mode, *a, **k)
        if "w" in mode and not failed:
            failed.append(1)
            handle.close()  # truncated, nothing written
            raise PermissionError("locked part-way")
        return handle

    monkeypatch.setattr("builtins.open", half_write)
    deploy._flush_pending_writes(creds_file)
    saved = dotenv_values(creds_file)
    assert saved["CONFLUENT_PASSWORD"] == "keepme" and saved["TF_VAR_workshop"] == "true"
