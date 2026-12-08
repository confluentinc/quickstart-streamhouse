"""Deploy copies no AWS credentials: --with-labs asks whether to demo Tableflow and Athena on the AWS CLI's identity."""

from scripts import deploy


def _identity(monkeypatch, identity):
    monkeypatch.setattr(deploy, "_aws_identity", lambda: identity)


def _creds_file(tmp_path, text=""):
    path = tmp_path / "credentials.env"
    path.write_text(text, encoding="utf-8")
    return path


def test_with_labs_asks_with_no_as_the_default(monkeypatch, tmp_path):
    _identity(monkeypatch, {"Account": "123456789012", "Arn": "arn:aws:sts::123456789012:assumed-role/Admin/me"})
    asked = {}

    def answer(text, default=None):
        asked.update(text=text, default=default)
        return False

    monkeypatch.setattr(deploy, "prompt_yes_no", answer)
    creds_file, creds = _creds_file(tmp_path), {}
    deploy._ask_tableflow(creds_file, creds)
    assert asked["default"] is False
    assert "demo Tableflow and Athena, say yes" in asked["text"]
    assert creds[deploy.DEMO_TABLEFLOW] == "false"
    assert "DEMO_TABLEFLOW='false'" in creds_file.read_text(encoding="utf-8")


def test_a_rerun_defaults_to_the_last_answer(monkeypatch, tmp_path):
    _identity(monkeypatch, {"Account": "1", "Arn": "arn"})
    seen = []
    monkeypatch.setattr(deploy, "prompt_yes_no", lambda text, default=None: seen.append(default) or True)
    creds = {deploy.DEMO_TABLEFLOW: "true"}
    deploy._ask_tableflow(_creds_file(tmp_path), creds)
    assert seen == [True] and creds[deploy.DEMO_TABLEFLOW] == "true"


def test_without_an_aws_identity_tableflow_is_skipped_without_asking(monkeypatch, tmp_path, capsys):
    _identity(monkeypatch, None)
    monkeypatch.setattr(deploy, "prompt_yes_no", lambda *a, **k: (_ for _ in ()).throw(AssertionError("asked")))
    creds = {}
    deploy._ask_tableflow(_creds_file(tmp_path), creds)
    assert creds[deploy.DEMO_TABLEFLOW] == "false"
    assert "aws login" in capsys.readouterr().out


def test_old_copied_keys_are_removed_and_keep_tableflow_on(tmp_path):
    text = "".join(f"{key}='x'\n" for key in deploy.COPIED_AWS_KEYS) + "OTHER='y'\n"
    creds_file = _creds_file(tmp_path, text)
    creds = deploy.dotenv_values(str(creds_file))
    deploy._forget_copied_aws_credentials(creds_file, creds)
    saved = creds_file.read_text(encoding="utf-8")
    assert not any(key in saved for key in deploy.COPIED_AWS_KEYS)
    assert "OTHER='y'" in saved and "DEMO_TABLEFLOW='true'" in saved
    assert creds[deploy.DEMO_TABLEFLOW] == "true"


def test_aws_identity_is_none_when_the_cli_fails(monkeypatch):
    monkeypatch.setattr(deploy.shutil, "which", lambda name: "/usr/bin/aws")

    class Failed:
        returncode, stdout, stderr = 255, "", "expired"

    monkeypatch.setattr(deploy.subprocess, "run", lambda *a, **k: Failed())
    assert deploy._aws_identity() is None
