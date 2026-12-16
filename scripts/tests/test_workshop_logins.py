"""Workshop logins: the organizer's one command, and deploy picking a workshop login's environment."""

import argparse
import json
from pathlib import Path

import pytest
import yaml

from scripts import existing_env
from scripts import workshop_logins as wl

ROOT = Path(__file__).parents[2]


@pytest.fixture
def paths(tmp_path):
    p = wl.Paths(tmp_path)
    p.work.mkdir(parents=True)
    p.spec.write_text((ROOT / "terraform" / "workshop-logins" / "wsa-spec.yaml").read_text(encoding="utf-8"))
    return p


def _run_dir(paths, run_id, cleaned=False, rows=()):
    folder = paths.output / (run_id + ("-cleaned" if cleaned else ""))
    folder.mkdir(parents=True)
    (folder / "build-report.json").write_text(json.dumps({"run_id": run_id}), encoding="utf-8")
    lines = ["Account,Email,Confluent Cloud / Email,Confluent Cloud / Password,Confluent Cloud / Environment ID"]
    lines += [f"{n},{email},{email},(from 1Password),{env}" for n, email, env in rows]
    (folder / "build-output.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return folder


# ---- the committed spec and Terraform ----------------------------------------------------------------------


def test_spec_builds_one_environment_per_login_from_this_checkout():
    spec = yaml.safe_load((ROOT / "terraform" / "workshop-logins" / "wsa-spec.yaml").read_text(encoding="utf-8"))
    assert "terraform_repo" not in spec  # local-copy mode: this checkout's Terraform
    (phase,) = spec["phases"]
    assert phase["scope"] == "per_account"
    assert (ROOT / "terraform" / "workshop-logins" / phase["path"] / "main.tf").is_file()
    assert "email_pattern" not in spec  # wsa >= 0.3 refuses it; the wrapper exports WSA_EMAIL_PATTERN
    (group,) = spec["credentials"]
    assert group["name"] == "Confluent Cloud"  # maps the password to wsa's confluent-cloud 1Password field
    labels = {field["label"]: field for field in group["fields"]}
    assert labels["Password"]["source"] == "op"
    assert labels["Environment ID"]["output"] == "environment_id"


def test_terraform_makes_the_login_environment_admin():
    main = (ROOT / "terraform" / "workshop-logins" / "phases" / "accounts" / "main.tf").read_text(encoding="utf-8")
    assert 'data "confluent_user" "attendee"' in main
    assert 'role_name   = "EnvironmentAdmin"' in main
    assert "crn_pattern = confluent_environment.attendee.resource_name" in main


def test_run_state_and_handout_are_gitignored():
    ignored = (ROOT / ".gitignore").read_text(encoding="utf-8")
    for name in ("wsa-output/", "wsa.env", "wsa-spec.generated.yaml", "logins.csv"):
        assert f"terraform/workshop-logins/{name}" in ignored


# ---- helpers -----------------------------------------------------------------------------------------------


def test_default_pattern_plus_addresses_the_signed_in_inbox():
    assert wl.default_pattern("ada@example.com") == "ada+wp{N}@example.com"
    assert wl.default_pattern("ada+test@example.com") == "ada+wp{N}@example.com"
    assert wl.default_pattern("") == ""


def test_valid_pattern_needs_the_number_and_an_address():
    assert wl.valid_pattern("ada+wp{N}@example.com")
    assert not wl.valid_pattern("ada@example.com")
    assert not wl.valid_pattern("wp{N}")


def test_emails_number_from_one():
    assert wl.emails("a+wp{N}@x.io", 3) == ["a+wp1@x.io", "a+wp2@x.io", "a+wp3@x.io"]


def test_live_runs_skip_cleaned_and_unfinished(paths):
    _run_dir(paths, "old", cleaned=True)
    (paths.output / "died").mkdir()  # no build report
    _run_dir(paths, "abc")
    assert wl.live_runs(paths) == ["abc"]


def test_write_spec_sets_the_attendee_count_and_keeps_the_rest(paths):
    spec = yaml.safe_load(wl.write_spec(paths, 42).read_text(encoding="utf-8"))
    assert spec["account_count"] == 42
    assert spec["phases"][0]["path"] == "phases/accounts"


def test_handout_has_email_password_environment_and_is_private(paths, monkeypatch):
    _run_dir(paths, "abc", rows=[(1, "a+wp1@x.io", "env-1"), (2, "a+wp2@x.io", "env-2")])
    monkeypatch.setattr(wl, "password", lambda n: f"pw{n}")
    assert wl.write_handout(paths, "abc") == 2
    assert paths.handout.read_text(encoding="utf-8").splitlines() == [
        "Email,Password,Environment ID",
        "a+wp1@x.io,pw1,env-1",
        "a+wp2@x.io,pw2,env-2",
    ]
    assert paths.handout.stat().st_mode & 0o077 == 0


def test_find_wsa_prefers_wsa_home(tmp_path, monkeypatch):
    binary = tmp_path / "wsa-home" / "bin" / "wsa"
    binary.parent.mkdir(parents=True)
    binary.write_text("#!/bin/sh\n")
    binary.chmod(0o755)
    monkeypatch.setenv("WSA_HOME", str(tmp_path / "wsa-home"))
    assert wl.find_wsa(tmp_path / "repo") == binary


# ---- users -------------------------------------------------------------------------------------------------


def test_ensure_users_invites_missing_logins_and_has_wsa_accept_them(paths, monkeypatch, tmp_path):
    creds = tmp_path / "gmail.json"
    creds.write_text("{}")
    monkeypatch.setenv("WSA_GOOGLE_CREDENTIALS", str(creds))
    rows = {
        ("iam", "user", "list"): [{"email": "a+wp1@x.io"}],
        ("iam", "user", "invitation", "list"): [{"email": "a+wp2@x.io"}],
    }
    monkeypatch.setattr(wl, "_confluent_rows", lambda *args: rows[args])
    monkeypatch.setattr(wl, "password", lambda n: "pw")
    invites, wsa_calls = [], []

    class Done:
        returncode = 0
        stderr = ""

    monkeypatch.setattr(wl, "_run", lambda cmd, **kw: invites.append(cmd) or Done())
    monkeypatch.setattr(wl, "_wsa", lambda binary, p, *args: wsa_calls.append(args) or 0)
    wl.ensure_users(Path("wsa"), paths, paths.spec, "a+wp{N}@x.io", 3)
    assert invites == [["confluent", "iam", "user", "invitation", "create", "a+wp3@x.io"]]  # 2 is already invited
    (accept,) = wsa_calls
    assert accept[0] == "accept-account-invitation"
    assert accept[accept.index("--accounts") + 1] == "2,3"
    assert accept[accept.index("--platform") + 1] == "confluent-cloud"


def test_ensure_users_sets_a_password_for_a_user_without_one(paths, monkeypatch, tmp_path):
    creds = tmp_path / "gmail.json"
    creds.write_text("{}")
    monkeypatch.setenv("WSA_GOOGLE_CREDENTIALS", str(creds))
    rows = {("iam", "user", "list"): [{"Email": "a+wp1@x.io"}], ("iam", "user", "invitation", "list"): []}
    monkeypatch.setattr(wl, "_confluent_rows", lambda *args: rows[args])
    monkeypatch.setattr(wl, "password", lambda n: "")
    wsa_calls = []
    monkeypatch.setattr(wl, "_wsa", lambda binary, p, *args: wsa_calls.append(args) or 0)
    wl.ensure_users(Path("wsa"), paths, paths.spec, "a+wp{N}@x.io", 1)
    assert [call[0] for call in wsa_calls] == ["reset-account-password"]


def test_accepting_without_gmail_credentials_says_how_to_get_them(paths, monkeypatch, tmp_path):
    monkeypatch.setenv("WSA_GOOGLE_CREDENTIALS", str(tmp_path / "missing.json"))
    rows = {("iam", "user", "list"): [], ("iam", "user", "invitation", "list"): [{"email": "a+wp1@x.io"}]}
    monkeypatch.setattr(wl, "_confluent_rows", lambda *args: rows[args])
    with pytest.raises(SystemExit, match="Gmail API"):
        wl.ensure_users(Path("wsa"), paths, paths.spec, "a+wp{N}@x.io", 1)


# ---- create and destroy ------------------------------------------------------------------------------------


def _stub_create(monkeypatch, paths, wsa_calls, run_id="abc"):
    monkeypatch.setattr(wl, "find_wsa", lambda root: Path("wsa"))
    monkeypatch.setattr(wl, "require_org_admin", lambda: "org-1")
    monkeypatch.setattr(wl, "ensure_1password", lambda: None)
    monkeypatch.setattr(wl, "ensure_api_key", lambda p: None)
    monkeypatch.setattr(wl, "ensure_users", lambda *a: None)
    monkeypatch.setattr(wl, "password", lambda n: "pw")
    monkeypatch.setenv(wl.PATTERN, "a+wp{N}@x.io")

    def fake_wsa(binary, p, *args):
        wsa_calls.append(args)
        if args[0] == "build" and not wl.live_runs(paths):
            _run_dir(paths, run_id, rows=[(1, "a+wp1@x.io", "env-1")])
        return 0

    monkeypatch.setattr(wl, "_wsa", fake_wsa)


def test_create_builds_then_writes_the_handout(paths, monkeypatch):
    calls = []
    _stub_create(monkeypatch, paths, calls)
    wl.create(argparse.Namespace(attendees=1, yes=True), paths.work.parent.parent, paths)
    (build,) = calls
    assert build[:2] == ("build", "-w")
    assert build[build.index("--accounts") + 1] == "1-1"
    assert "--run-id" not in build and "--no-dispenser-check" in build
    assert paths.handout.read_text(encoding="utf-8").splitlines()[1] == "a+wp1@x.io,pw,env-1"


def test_rerun_reuses_the_live_run_so_no_login_gets_a_second_environment(paths, monkeypatch):
    calls = []
    _stub_create(monkeypatch, paths, calls)
    _run_dir(paths, "abc", rows=[(1, "a+wp1@x.io", "env-1")])
    wl._save(paths.settings, wl.ATTENDEES, "1")
    wl.create(argparse.Namespace(attendees=2, yes=True), paths.work.parent.parent, paths)
    (build,) = calls
    assert build[build.index("--run-id") + 1] == "abc" and "--force" in build


def test_rerun_refuses_fewer_logins(paths, monkeypatch):
    _stub_create(monkeypatch, paths, [])
    _run_dir(paths, "abc")
    wl._save(paths.settings, wl.ATTENDEES, "5")
    with pytest.raises(SystemExit, match="--destroy"):
        wl.create(argparse.Namespace(attendees=3, yes=True), paths.work.parent.parent, paths)


def test_check_org_refuses_another_organization_while_logins_are_live(paths):
    wl._save(paths.settings, wl.ORG, "org-1")
    _run_dir(paths, "abc")
    with pytest.raises(SystemExit, match="organization use org-1"):
        wl.check_org(paths, "org-2")


def test_delete_attendee_keys_only_deletes_the_logins_keys(monkeypatch):
    rows = [
        {"key": "K1", "owner_email": "a+wp1@x.io"},
        {"key": "K2", "owner_email": "organizer@x.io"},
        {"Key": "K3", "Owner Email": "A+WP2@x.io"},
    ]
    monkeypatch.setattr(wl, "_confluent_rows", lambda *args: rows)
    deleted = []

    class Done:
        returncode = 0

    monkeypatch.setattr(wl, "_run", lambda cmd, **kw: deleted.append(cmd[3]) or Done())
    wl.delete_attendee_keys({"a+wp1@x.io", "a+wp2@x.io"})
    assert deleted == ["K1", "K3"]


def test_destroy_cleans_the_live_run_and_removes_the_handout(paths, monkeypatch, tmp_path):
    calls = []
    _stub_create(monkeypatch, paths, calls)
    monkeypatch.setattr(wl, "delete_attendee_keys", lambda pool: calls.append(("keys", sorted(pool))))
    monkeypatch.setenv("WSA_GOOGLE_CREDENTIALS", str(tmp_path / "missing.json"))
    _run_dir(paths, "abc")
    wl._save(paths.settings, wl.ATTENDEES, "2")
    wl._save(paths.settings, wl.PATTERN, "a+wp{N}@x.io")
    paths.handout.write_text("x", encoding="utf-8")
    wl.destroy(argparse.Namespace(yes=True), paths.work.parent.parent, paths)
    clean, keys = calls
    assert clean[0] == "clean" and clean[clean.index("--run-id") + 1] == "abc"
    assert "--no-password-reset" in clean  # no Gmail credentials: said so, not silently skipped
    assert keys == ("keys", ["a+wp1@x.io", "a+wp2@x.io"])
    assert not paths.handout.exists()


def test_destroy_with_nothing_built_says_so(paths):
    with pytest.raises(SystemExit, match="no workshop logins"):
        wl.destroy(argparse.Namespace(yes=True), paths.work.parent.parent, paths)


# ---- deploy: a workshop login's environment ----------------------------------------------------------------


def _cli(monkeypatch, envs, org_admin_rows, user_id="u-1"):
    def fake(*args):
        if args[:2] == ("environment", "list"):
            return envs
        if "--role" in args:
            return org_admin_rows
        return None

    monkeypatch.setattr(existing_env, "_cli_json", fake)
    monkeypatch.setattr(existing_env, "current_user_id", lambda env_id: user_id)


def test_workshop_login_gets_its_one_environment(monkeypatch):
    _cli(monkeypatch, [{"id": "env-abc"}], [])
    assert existing_env.assigned_environment() == "env-abc"


@pytest.mark.parametrize(
    ("envs", "admin_rows", "user_id"),
    [
        ([{"id": "env-abc"}], [{"role": "OrganizationAdmin"}], "u-1"),  # a new sign-up: OrgAdmin with one env
        ([{"id": "env-a"}, {"id": "env-b"}], [], "u-1"),  # several environments: ask
        ([], [], "u-1"),
        ([{"id": "env-abc"}], None, "u-1"),  # can't tell: ask
        ([{"id": "env-abc"}], [], ""),  # not EnvironmentAdmin there
        (None, [], "u-1"),
    ],
)
def test_everyone_else_is_asked(monkeypatch, envs, admin_rows, user_id):
    _cli(monkeypatch, envs, admin_rows, user_id)
    assert existing_env.assigned_environment() == ""


def test_choose_uses_the_assigned_environment_without_asking(monkeypatch, tmp_path):
    monkeypatch.setattr(existing_env, "assigned_environment", lambda: "env-abc")
    monkeypatch.setattr(existing_env, "_ask", lambda: pytest.fail("asked"))
    creds_file = tmp_path / "credentials.env"
    assert existing_env.choose(None, creds_file, {}, interactive=True, full=False, save=False) == "env-abc"


def test_full_demo_never_looks_for_one(monkeypatch, tmp_path):
    monkeypatch.setattr(existing_env, "assigned_environment", lambda: pytest.fail("looked"))
    assert existing_env.choose(None, tmp_path / "c.env", {}, interactive=True, full=True, save=False) == ""
