"""What deploy and destroy keep in credentials.env, and when a leftover setting is dropped."""

import inspect
import re
import sys

import pytest
from dotenv import dotenv_values

from scripts import deploy, destroy, existing_env

DEPLOYED = '{"resources": [{"mode": "managed", "instances": [{}]}]}'


def _deployed(tmp_path, root):
    state = tmp_path / "terraform" / root / "terraform.tfstate"
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text(DEPLOYED, encoding="utf-8")


def test_held_back_settings_are_written_and_later_saves_go_to_the_file(monkeypatch, tmp_path):
    """Windows: a locked credentials.env holds saves in memory; once written, saving goes back to the file."""
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("", encoding="utf-8")
    monkeypatch.setattr(deploy, "_write_failed", True)
    monkeypatch.setattr(deploy, "_pending_writes", {deploy.WORKSHOP: "true"})
    deploy._flush_pending_writes(creds_file)
    assert dotenv_values(creds_file)[deploy.WORKSHOP] == "true"
    assert deploy._pending_writes == {} and deploy._write_failed is False
    deploy._save_env_safe(creds_file, deploy.DEPLOYED_AS, "you@example.com")
    assert dotenv_values(creds_file)[deploy.DEPLOYED_AS] == "you@example.com"


def test_settings_saved_after_ready_are_written_before_terraform_runs():
    src = inspect.getsource(deploy.main)
    after_ready = src[src.index("_save_env_safe(creds_file, DEPLOYED_ORG") :]
    assert after_ready.index("_flush_pending_writes(creds_file)") < after_ready.index("write_tfvars_for_deployment")


def test_a_leftover_workshop_setting_is_dropped_only_with_nothing_deployed(tmp_path):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(f"{deploy.WORKSHOP}=true\n", encoding="utf-8")
    creds = dotenv_values(creds_file)
    deploy._forget_stale_workshop(creds_file, creds)
    assert deploy.WORKSHOP not in creds and deploy.WORKSHOP not in dotenv_values(creds_file)

    creds_file.write_text(f"{deploy.WORKSHOP}=true\n", encoding="utf-8")
    creds = dotenv_values(creds_file)
    _deployed(tmp_path, "airline-demo")
    deploy._forget_stale_workshop(creds_file, creds)
    assert creds[deploy.WORKSHOP] == "true"


def test_bots_keep_their_workshop_setting(tmp_path):
    """A bot's later `deploy --testing` stays a workshop even if its airline lab isn't deployed right now."""
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(f"{deploy.WORKSHOP}=true\n", encoding="utf-8")
    creds = dotenv_values(creds_file)
    assert deploy._workshop_mode(False, False, creds_file, creds, default=False) is True
    assert dotenv_values(creds_file)[deploy.WORKSHOP] == "true"


def test_a_bot_lab_destroy_keeps_the_workshop_setting(tmp_path):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(f"{deploy.WORKSHOP}=true\nDEPLOY_LABS=flight-disruptions\n", encoding="utf-8")
    destroy._forget_lab(creds_file, "flight-disruptions", testing=True)
    assert dotenv_values(creds_file)[deploy.WORKSHOP] == "true"


class _SignedIn(Exception):
    pass


def _interactive(monkeypatch, tmp_path, argv, text=""):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(text, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["deploy", *argv])
    monkeypatch.setattr(deploy, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(
        deploy, "load_or_create_credentials_file", lambda root: (creds_file, dotenv_values(str(creds_file)))
    )

    def signed_in(*a, **k):
        raise _SignedIn

    monkeypatch.setattr(deploy, "_sign_in", signed_in)
    return creds_file


def test_always_on_isnt_refused_by_a_leftover_workshop_setting(monkeypatch, tmp_path):
    """A first workshop deploy failed before the airline lab was built: --always-on goes ahead."""
    _interactive(monkeypatch, tmp_path, ["--always-on"], f"{deploy.WORKSHOP}=true\n")
    with pytest.raises(_SignedIn):
        deploy.main()


def test_workshop_flag_skips_the_lab_question(monkeypatch, tmp_path):
    creds_file = _interactive(monkeypatch, tmp_path, ["--workshop"])
    monkeypatch.setattr(deploy, "prompt_choice", lambda *a, **k: pytest.fail("asked which lab"))
    with pytest.raises(_SignedIn):
        deploy.main()
    assert dotenv_values(creds_file)["DEPLOY_LABS"] == "flight-disruptions"


def test_email_comparison_ignores_case():
    creds = {"CONFLUENT_DEPLOYED_AS": "You@Example.com"}
    assert existing_env.account_mismatch(creds, "you@example.com", "") == ""
    assert existing_env.account_mismatch(creds, "other@example.com", "")


def test_adding_a_lab_says_the_current_environment():
    """A second lab reuses the environment the first one built: don't suggest a new one is billed."""
    question = deploy._ready_question(["agentic-pit-decisions"], False, False, "", "us-east-1", {}, deployed=True)
    assert question == "Ready to deploy Agentic Pit Decisions into your current environment in us-east-1?"


def test_a_bot_lab_destroy_keeps_its_lab_list(tmp_path):
    """`deploy --testing` after `destroy --testing --lab` rebuilds the same labs as before."""
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text("DEPLOY_LABS=flight-disruptions,agentic-pit-decisions\n", encoding="utf-8")
    destroy._forget_lab(creds_file, "flight-disruptions", testing=True)
    assert dotenv_values(creds_file)["DEPLOY_LABS"] == "flight-disruptions,agentic-pit-decisions"


def test_a_locked_credentials_file_doesnt_stop_the_leftover_cleanup(monkeypatch, tmp_path):
    """Windows: OneDrive or antivirus holding credentials.env open: forget it in memory and carry on."""
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(f"{deploy.WORKSHOP}=true\n", encoding="utf-8")
    creds = dotenv_values(creds_file)

    def locked(*a, **k):
        raise PermissionError("locked")

    monkeypatch.setattr(deploy, "unset_key", locked)
    deploy._forget_stale_workshop(creds_file, creds)
    assert deploy.WORKSHOP not in creds


def test_workshop_with_the_f1_lab_is_refused(monkeypatch, tmp_path):
    _interactive(monkeypatch, tmp_path, ["--workshop", "--lab", "agentic-pit-decisions"])
    with pytest.raises(SystemExit, match="--workshop deploys the Agentic Airline Operations lab"):
        deploy.main()


def test_a_dead_key_asks_to_check_the_account_before_deleting_it(monkeypatch):
    """Deleting the key lines while signed in to the wrong account would point Terraform at that account."""
    monkeypatch.setattr(deploy, "_key_in_signed_in_account", lambda key: False)
    saved = {"TF_VAR_confluent_cloud_api_key": "OLDKEY", "TF_VAR_confluent_cloud_api_secret": "old"}
    with pytest.raises(SystemExit) as stop:
        deploy._cloud_api_key(saved, "streamhouse", "", deployed=True, email="", org="")
    message = str(stop.value)
    assert message.index("Sign in to the Confluent account that deployed it") < message.index("delete the")
    assert "If you are signed in to that account and the key was deleted" in message


def test_only_a_workshop_run_passes_the_workshop_setting_to_terraform():
    """Windows: a leftover the cleanup couldn't remove from the file mustn't turn a full demo into a workshop."""
    src = inspect.getsource(deploy.main)
    after_read = src[src.rindex("final_creds = dotenv_values(creds_file)") :]
    assert "if not workshop:\n        final_creds.pop(WORKSHOP, None)" in after_read
    assert after_read.index("final_creds.pop(WORKSHOP") < after_read.index("os.environ[key] = value")


def test_the_environment_id_saved_after_ready_handles_a_locked_file():
    src = inspect.getsource(deploy.main)
    after_ready = src[src.index("Saved only now") :]
    assert "_save_env_safe(creds_file, existing_env.ENV_KEY, env_id)" in after_ready
    assert "existing_env.save(" not in after_ready


def test_the_key_limit_says_how_to_free_a_key(monkeypatch):
    """Confluent allows 10 Cloud API keys per user: say how to delete one instead of asking for a key."""
    import subprocess

    from scripts import credentials

    def limited(cmd, **kwargs):
        return subprocess.CompletedProcess(
            cmd, 1, stdout="", stderr="Error: Your Cloud Api Keys per User is currently limited to 10"
        )

    monkeypatch.setattr(credentials.subprocess, "run", limited)
    with pytest.raises(SystemExit, match=r"confluent api-key delete <key>"):
        credentials.generate_confluent_api_keys("streamhouse")


def _creds_with_key(tmp_path):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(
        "TF_VAR_confluent_cloud_api_key=KEY1\nTF_VAR_confluent_cloud_api_secret=SECRET1\n", encoding="utf-8"
    )
    return creds_file


def _cli(monkeypatch, description, delete_ok=True):
    import subprocess

    deleted = []
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: {"key": "KEY1", "description": description})

    def run(cmd, **kwargs):
        deleted.append(cmd)
        return subprocess.CompletedProcess(cmd, 0 if delete_ok else 1, stdout="", stderr="Forbidden")

    monkeypatch.setattr(destroy.subprocess, "run", run)
    return deleted


def test_destroy_deletes_the_key_deploy_created(monkeypatch, tmp_path):
    creds_file = _creds_with_key(tmp_path)
    deleted = _cli(monkeypatch, "streamhouse deploy key")
    destroy._delete_deploy_key(creds_file)
    assert deleted and deleted[0][-3:] == ["delete", "KEY1", "--force"]
    assert "TF_VAR_confluent_cloud_api_key" not in dotenv_values(creds_file)
    assert "TF_VAR_confluent_cloud_api_secret" not in dotenv_values(creds_file)


def test_destroy_keeps_a_key_the_user_typed_in(monkeypatch, tmp_path):
    creds_file = _creds_with_key(tmp_path)
    deleted = _cli(monkeypatch, "team admin key")
    destroy._delete_deploy_key(creds_file)
    assert not deleted
    assert dotenv_values(creds_file)["TF_VAR_confluent_cloud_api_key"] == "KEY1"


def test_a_key_destroy_cant_delete_stays_saved(monkeypatch, tmp_path):
    creds_file = _creds_with_key(tmp_path)
    _cli(monkeypatch, "streamhouse deploy key", delete_ok=False)
    destroy._delete_deploy_key(creds_file)
    assert dotenv_values(creds_file)["TF_VAR_confluent_cloud_api_key"] == "KEY1"


def test_only_a_persons_full_destroy_deletes_the_key():
    """Bots reuse their key, and a lab-only destroy leaves core, which still needs it."""
    src = inspect.getsource(destroy.main)
    after_lab_return = src[src.index("if args.lab:\n        _forget_lab") :]
    assert re.search(r"if not args\.testing:[^\n]*\n\s+_delete_deploy_key\(creds_file\)", after_lab_return)


def _describe(monkeypatch, returncode, stderr):
    import subprocess

    monkeypatch.setattr(
        deploy.subprocess, "run", lambda argv, **k: subprocess.CompletedProcess(argv, returncode, "", stderr)
    )


@pytest.mark.parametrize("stderr", ["Error: error getting API key: Forbidden Access", "Error: API key not found"])
def test_a_key_the_account_cant_see_counts_as_gone(monkeypatch, stderr):
    _describe(monkeypatch, 1, stderr)
    assert deploy._key_in_signed_in_account("OLDKEY") is False


def test_a_cli_hiccup_stops_deploy_instead_of_replacing_the_key(monkeypatch):
    """Replacing the key on a network blip would orphan the old one, which destroy then can't delete."""
    _describe(monkeypatch, 1, "Error: dial tcp: i/o timeout")
    with pytest.raises(SystemExit, match="Couldn't check your saved API key"):
        deploy._key_in_signed_in_account("OLDKEY")


def test_replacing_another_accounts_key_names_it_for_cleanup(monkeypatch, capsys):
    monkeypatch.setattr(deploy, "_key_in_signed_in_account", lambda key: False)
    monkeypatch.setattr(deploy, "generate_confluent_api_keys", lambda prefix: ("NEWKEY", "new"))
    saved = {"TF_VAR_confluent_cloud_api_key": "OLDKEY", "TF_VAR_confluent_cloud_api_secret": "old"}
    deploy._cloud_api_key(saved, "streamhouse", "", deployed=False, email="b@example.com", org="")
    assert "confluent api-key delete OLDKEY" in capsys.readouterr().out


def test_destroy_says_when_it_cant_see_the_deploy_key(monkeypatch, tmp_path, capsys):
    """Signed in to another account: describe fails, so say how to delete it instead of keeping it silently."""
    creds_file = _creds_with_key(tmp_path)
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: None)
    destroy._delete_deploy_key(creds_file)
    assert "confluent api-key delete KEY1" in capsys.readouterr().out
    assert dotenv_values(creds_file)["TF_VAR_confluent_cloud_api_key"] == "KEY1"


def test_the_key_limit_lists_only_your_own_keys(monkeypatch):
    """An admin in a shared org would otherwise see, and could delete, colleagues' keys."""
    import subprocess

    from scripts import credentials

    monkeypatch.setattr(
        credentials.subprocess,
        "run",
        lambda cmd, **k: subprocess.CompletedProcess(cmd, 1, "", "Your Cloud Api Keys per User is currently limited"),
    )
    with pytest.raises(SystemExit, match=r"confluent api-key list --current-user"):
        credentials.generate_confluent_api_keys("streamhouse")


def test_destroys_unseen_key_warning_names_the_deploying_account(monkeypatch, tmp_path, capsys):
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(
        "TF_VAR_confluent_cloud_api_key=KEY1\nTF_VAR_confluent_cloud_api_secret=S\n"
        "CONFLUENT_DEPLOYED_AS=owner@example.com\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: None)
    destroy._delete_deploy_key(creds_file)
    assert "signed in to owner@example.com" in capsys.readouterr().out


def test_destroy_checks_the_key_before_forgetting_who_deployed():
    src = inspect.getsource(destroy.main)
    assert src.index("_delete_deploy_key(creds_file)") < src.index("for key in _settings_to_forget(args.testing)")


class _Api:
    """Stand-in for Confluent's IAM API: records calls, answers GET/DELETE with the given status codes."""

    def __init__(self, get=200, delete=204, description="streamhouse deploy key"):
        self.get, self.delete, self.description, self.calls = get, delete, description, []

    def __call__(self, method, key, secret):
        self.calls.append((method, key, secret))
        if method == "GET":
            return self.get, {"spec": {"description": self.description}}
        return self.delete, {}


def _no_cli(monkeypatch):
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: pytest.fail("used the CLI"))
    monkeypatch.setattr(destroy.subprocess, "run", lambda *a, **k: pytest.fail("used the CLI"))


def test_the_deploy_key_deletes_itself_whoever_is_signed_in(monkeypatch, tmp_path):
    """The key carries its owner's rights, so destroy needs no particular CLI account or organization."""
    creds_file = _creds_with_key(tmp_path)
    api = _Api()
    monkeypatch.setattr(destroy, "_iam_api_key", api)
    _no_cli(monkeypatch)
    destroy._delete_deploy_key(creds_file)
    assert [c[0] for c in api.calls] == ["GET", "DELETE"] and api.calls[1][1:] == ("KEY1", "SECRET1")
    assert "TF_VAR_confluent_cloud_api_key" not in dotenv_values(creds_file)


def test_a_key_the_user_typed_in_is_kept_via_the_api(monkeypatch, tmp_path):
    creds_file = _creds_with_key(tmp_path)
    api = _Api(description="team admin key")
    monkeypatch.setattr(destroy, "_iam_api_key", api)
    _no_cli(monkeypatch)
    destroy._delete_deploy_key(creds_file)
    assert [c[0] for c in api.calls] == ["GET"]
    assert dotenv_values(creds_file)["TF_VAR_confluent_cloud_api_key"] == "KEY1"


def test_a_key_the_api_rejects_goes_to_the_cli(monkeypatch, tmp_path):
    """401 means deleted, or a secret that no longer works: forgetting a live key would orphan it, so ask the CLI."""
    creds_file = _creds_with_key(tmp_path)
    monkeypatch.setattr(destroy, "_iam_api_key", _Api(get=401))
    deleted = _cli(monkeypatch, "streamhouse deploy key")
    destroy._delete_deploy_key(creds_file)
    assert deleted and deleted[0][-3:] == ["delete", "KEY1", "--force"]


def test_if_the_api_cant_delete_it_the_cli_tries(monkeypatch, tmp_path):
    creds_file = _creds_with_key(tmp_path)
    monkeypatch.setattr(destroy, "_iam_api_key", _Api(delete=403))
    deleted = _cli(monkeypatch, "streamhouse deploy key")
    destroy._delete_deploy_key(creds_file)
    assert deleted and deleted[0][-3:] == ["delete", "KEY1", "--force"]


def test_the_cli_fallback_hint_names_the_organization(monkeypatch, tmp_path, capsys):
    """Same email, another organization: signing in as that email isn't enough; say which org."""
    creds_file = tmp_path / "credentials.env"
    creds_file.write_text(
        "TF_VAR_confluent_cloud_api_key=KEY1\nTF_VAR_confluent_cloud_api_secret=S\n"
        "CONFLUENT_DEPLOYED_AS=owner@example.com\nCONFLUENT_DEPLOYED_ORG=org-123\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(destroy, "_iam_api_key", lambda *a: (None, {}))  # API unreachable
    monkeypatch.setattr(existing_env, "_cli_json", lambda *a: None)
    destroy._delete_deploy_key(creds_file)
    out = capsys.readouterr().out
    assert "owner@example.com" in out and "confluent organization use org-123" in out
