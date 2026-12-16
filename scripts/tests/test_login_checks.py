from unittest.mock import patch

import pytest
from dotenv import dotenv_values

from scripts import login_checks

STALE = {"CONFLUENT_EMAIL": "old@example.com", "CONFLUENT_PASSWORD": "old-password"}


def _session(logged_in):
    return patch.object(login_checks, "check_confluent_login", return_value=logged_in)


def test_stale_saved_login_is_asked_for_again_and_removed_from_the_file(tmp_path):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("CONFLUENT_EMAIL=old@example.com\nCONFLUENT_PASSWORD=old-password\nOTHER=kept\n")
    creds = dict(STALE)
    with (
        _session(False),
        patch.object(login_checks, "attempt_confluent_auto_login", return_value=False),
        patch.object(login_checks, "_attempt_login_quiet", return_value=True),
        patch("builtins.input", return_value="new@example.com"),
        patch.object(login_checks, "prompt_secret", return_value="new-password"),
    ):
        login_checks.ensure_confluent_login(creds, creds_file, interactive=True)
    assert dotenv_values(creds_file) == {"OTHER": "kept"}
    assert "CONFLUENT_PASSWORD" not in creds


def test_a_signed_in_cli_removes_an_older_plain_text_password(tmp_path):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("CONFLUENT_EMAIL=a@example.com\nCONFLUENT_PASSWORD=pw\n")
    with _session(True):
        login_checks.ensure_confluent_login(dotenv_values(creds_file), creds_file, interactive=True)
    assert dotenv_values(creds_file) == {}


def test_a_bot_keeps_its_saved_login(tmp_path):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("CONFLUENT_EMAIL=a@example.com\nCONFLUENT_PASSWORD=pw\n")
    with _session(True):
        login_checks.ensure_confluent_login(dotenv_values(creds_file), creds_file)
    assert dotenv_values(creds_file)["CONFLUENT_PASSWORD"] == "pw"


def test_a_typed_login_is_never_written_to_credentials_env(tmp_path):
    creds_file = tmp_path / "credentials.env"
    with (
        _session(False),
        patch.object(login_checks, "attempt_confluent_auto_login", return_value=False),
        patch.object(login_checks, "_attempt_login_quiet", return_value=True),
        patch("builtins.input", return_value="a@example.com"),
        patch.object(login_checks, "prompt_secret", return_value="pw"),
    ):
        login_checks.ensure_confluent_login({}, creds_file, interactive=True)
    assert not creds_file.exists() or "pw" not in creds_file.read_text()


def test_enter_at_the_email_prompt_signs_in_with_sso():
    with (
        patch("builtins.input", return_value=""),
        patch.object(login_checks, "sso_login", return_value=True) as sso,
    ):
        assert login_checks.prompt_login()
    sso.assert_called_once()


def test_sso_login_runs_without_a_browser():
    with patch("subprocess.run") as run, _session(True):
        assert login_checks.sso_login()
    assert run.call_args.args[0][1:] == ["login", "--no-browser", "--save"]


def test_failed_logins_give_up_after_three_tries():
    with (
        patch.object(login_checks, "_attempt_login_quiet", return_value=False),
        patch("builtins.input", return_value="typo@example.com") as ask,
        patch.object(login_checks, "prompt_secret", return_value="wrong"),
    ):
        assert not login_checks.prompt_login()
    assert ask.call_count == 3


def test_non_interactive_stale_login_exits_without_prompting(tmp_path):
    with (
        _session(False),
        patch.object(login_checks, "attempt_confluent_auto_login", return_value=False),
        patch("builtins.input") as ask,
        pytest.raises(SystemExit),
    ):
        login_checks.ensure_confluent_login(dict(STALE), tmp_path / "credentials.env")
    ask.assert_not_called()


def test_login_passes_credentials_in_env_not_stdin():
    with patch("subprocess.run") as run:
        login_checks._run_login("a@example.com", "pw")
    kwargs = run.call_args.kwargs
    assert kwargs["env"]["CONFLUENT_CLOUD_EMAIL"] == "a@example.com"
    assert kwargs["env"]["CONFLUENT_CLOUD_PASSWORD"] == "pw"
    assert "input" not in kwargs
