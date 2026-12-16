"""Workshop logins: pre-provision Confluent Cloud logins that attendees plug into `uv run deploy`.

For organizers. Sign in to the Confluent CLI as an OrganizationAdmin of the workshop organization, then:

    uv run workshop-logins                  # asks how many attendees, then makes their logins
    uv run workshop-logins --attendees 40   # the same without the question; rerun to add more
    uv run workshop-logins --destroy        # after the workshop: delete it all and rotate the passwords

Each login (`you+wp1@...`, `you+wp2@...`) gets one empty environment it is EnvironmentAdmin on. The logins and
passwords land in terraform/workshop-logins/logins.csv: hand one row to each attendee. Attendees follow the guides
unchanged: `uv run deploy` asks for their email and password, finds their environment, and deploys into it.

Under the hood this drives the Workshop Setup Accelerator (wsa, confluentinc/workshop-setup-accelerator), and
fills in what wsa otherwise asks you to wire up by hand: the binary (a sibling checkout, $WSA_HOME, $PATH, or
cloned and built on first use), the spec, the Cloud API key, the email pattern, inviting and accepting the users,
the run ID, and the handout. Everything it keeps lives in terraform/workshop-logins (gitignored).

First run only, it needs:
  - Go and Git (to build wsa), Terraform, and Google Chrome (wsa accepts the invitations in a headless browser)
  - the 1Password CLI, signed in: wsa keeps each login's password in the "Workshop Setup Accelerator Users" vault
  - a Google OAuth desktop-client JSON for the inbox the invitations go to, at ~/.wsa/gmail-credentials.json
    (Gmail API on). wsa reads the invitation and password-reset emails with it.
Optional: WSA_DISPENSER_SPREADSHEET_ID in terraform/workshop-logins/wsa.env uploads the logins to wsa's
self-serve account dispenser too.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import yaml
from dotenv import dotenv_values, set_key

from scripts import processes
from scripts.credentials import generate_confluent_api_keys
from scripts.existing_env import signed_in_email, signed_in_org_id
from scripts.login_checks import ensure_confluent_login
from scripts.terraform import get_project_root
from scripts.ui import prompt_with_default, prompt_yes_no

WSA_REPO = "https://github.com/confluentinc/workshop-setup-accelerator.git"
WSA_CACHE = Path.home() / ".cache" / "quickstart-streamhouse" / "workshop-setup-accelerator"
OP_VAULT = "Workshop Setup Accelerator Users"  # fixed by wsa (internal/onepassword)
OP_PLATFORM = "confluent-cloud"
GMAIL_CREDS = Path.home() / ".wsa" / "gmail-credentials.json"

KEY = "TF_VAR_confluent_cloud_api_key"
SECRET = "TF_VAR_confluent_cloud_api_secret"
PATTERN = "WSA_EMAIL_PATTERN"
DISPENSER = "WSA_DISPENSER_SPREADSHEET_ID"
ATTENDEES = "WORKSHOP_LOGINS_ATTENDEES"
ORG = "WORKSHOP_LOGINS_ORG"
DEFAULT_ATTENDEES = 30
CONCURRENCY = "5"  # three small resources per login; wsa's default of 10 trips Confluent's rate limits


class Paths:
    """Everything this tool keeps, in one gitignored folder next to the spec."""

    def __init__(self, root: Path):
        self.work = root / "terraform" / "workshop-logins"
        self.spec = self.work / "wsa-spec.yaml"
        self.generated = self.work / "wsa-spec.generated.yaml"  # the spec with this workshop's account_count
        self.settings = self.work / "wsa.env"  # wsa reads it from its working directory
        self.secrets = self.work / ".env"  # likewise: the OrganizationAdmin Cloud API key
        self.output = self.work / "wsa-output"  # wsa's run state; clean needs it
        self.handout = self.work / "logins.csv"


# ---- small helpers ---------------------------------------------------------------------------------------


def _save(path: Path, key: str, value: str) -> None:
    path.touch(mode=0o600, exist_ok=True)
    set_key(str(path), key, value, quote_mode="never")
    path.chmod(0o600)


def _settings(paths: Paths) -> dict[str, str]:
    return {k: v or "" for k, v in dotenv_values(paths.settings).items()} if paths.settings.exists() else {}


def _run(cmd: list[str], **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", **kwargs)


def _confluent_rows(*args: str) -> list[dict] | None:
    """A confluent command's JSON rows, or None when it fails."""
    result = _run([processes.exe("confluent"), *args, "-o", "json"], timeout=120)
    if result.returncode != 0:
        return None
    try:
        start = min((i for i in (result.stdout.find("["), result.stdout.find("{")) if i >= 0), default=0)
        rows = json.loads(result.stdout[start:] or "[]")
    except ValueError:
        return None
    return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else None


def _field(row: dict, name: str) -> str:
    """A column from the CLI's JSON, whatever its case or spacing (owner_email, Owner Email)."""
    for key, value in row.items():
        if key.lower().replace(" ", "_") == name:
            return str(value or "").strip()
    return ""


def emails(pattern: str, count: int) -> list[str]:
    return [pattern.replace("{N}", str(n)) for n in range(1, count + 1)]


def default_pattern(email: str) -> str:
    """you@example.com (or you+tag@example.com) -> you+wp{N}@example.com: plus-addressed mail reaches your inbox."""
    local, _, domain = email.partition("@")
    return f"{local.split('+')[0]}+wp{{N}}@{domain}" if domain else ""


def valid_pattern(pattern: str) -> bool:
    return "{N}" in pattern and re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", pattern.replace("{N}", "1")) is not None


# ---- wsa itself --------------------------------------------------------------------------------------------


def _wsa_candidates(root: Path) -> list[Path]:
    found = []
    if os.environ.get("WSA_HOME"):
        found.append(Path(os.environ["WSA_HOME"]).expanduser() / "bin" / "wsa")
    found.append(root.parent / "workshop-setup-accelerator" / "bin" / "wsa")
    try:
        common = _run(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=root)
    except OSError:  # no git, or no such folder
        common = None
    if common and common.returncode == 0 and common.stdout.strip():  # a worktree: look beside the main checkout
        found.append(Path(common.stdout.strip()).parent.parent / "workshop-setup-accelerator" / "bin" / "wsa")
    if shutil.which("wsa"):
        found.append(Path(shutil.which("wsa")))
    found.append(WSA_CACHE / "bin" / "wsa")
    return list(dict.fromkeys(found))


def find_wsa(root: Path) -> Path:
    """The wsa binary; cloned and built into ~/.cache on first use when there is none."""
    for candidate in _wsa_candidates(root):
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return candidate
    missing = [tool for tool in ("git", "go", "make") if not shutil.which(tool)]
    if missing:
        sys.exit(f"Building wsa needs {', '.join(missing)}. Install them (`brew install go`) and rerun.")
    print("Building wsa (first run only)...")
    if not (WSA_CACHE / ".git").exists():
        WSA_CACHE.parent.mkdir(parents=True, exist_ok=True)
        cloned = _run(["git", "clone", "--depth", "1", WSA_REPO, str(WSA_CACHE)])
        if cloned.returncode != 0:
            sys.exit(f"Couldn't clone {WSA_REPO} (it needs Confluent GitHub access):\n{cloned.stderr.strip()}")
    built = _run(["make", "build"], cwd=WSA_CACHE)
    if built.returncode != 0:
        sys.exit(f"Couldn't build wsa:\n{built.stdout[-2000:]}{built.stderr[-2000:]}")
    print(f"✓ Built {WSA_CACHE / 'bin' / 'wsa'}")
    return WSA_CACHE / "bin" / "wsa"


def _wsa(binary: Path, paths: Paths, *args: str) -> int:
    """Run wsa from the work folder (it reads wsa.env and .env there and writes wsa-output/ there), streaming."""
    try:
        return subprocess.run([str(binary), *args], cwd=paths.work).returncode
    except KeyboardInterrupt:
        return 130


def live_runs(paths: Paths) -> list[str]:
    """Run IDs of builds not yet cleaned, newest first. wsa renames a cleaned run's folder <id>-cleaned."""
    if not paths.output.is_dir():
        return []
    runs = []
    for folder in paths.output.iterdir():
        report = folder / "build-report.json"
        if folder.is_dir() and not folder.name.endswith("-cleaned") and report.is_file():
            try:
                run_id = json.loads(report.read_text(encoding="utf-8")).get("run_id") or folder.name
            except (OSError, ValueError):
                continue
            runs.append((report.stat().st_mtime, run_id))
    return [run_id for _, run_id in sorted(runs, reverse=True)]


def write_spec(paths: Paths, count: int) -> Path:
    """The committed spec with this workshop's account_count (wsa has no flag for it)."""
    spec = yaml.safe_load(paths.spec.read_text(encoding="utf-8"))
    spec["account_count"] = count
    paths.generated.write_text(yaml.safe_dump(spec, sort_keys=False), encoding="utf-8")
    return paths.generated


# ---- preflight ---------------------------------------------------------------------------------------------


def require_org_admin() -> str:
    """Sign in (reusing deploy's saved login) and return the organization ID; stop unless OrganizationAdmin."""
    ensure_confluent_login()
    rows = _confluent_rows("iam", "rbac", "role-binding", "list", "--current-user", "--role", "OrganizationAdmin")
    if not rows:
        sys.exit(
            "Workshop logins need an OrganizationAdmin of the workshop organization (to invite users and create "
            "environments). Sign in as one with `confluent login`, and pick the organization with "
            "`confluent organization use <id>`."
        )
    return signed_in_org_id()


def check_org(paths: Paths, org: str) -> None:
    """The saved key and live logins belong to one organization; refuse to mix in another."""
    saved = _settings(paths).get(ORG, "")
    if saved and org and saved != org:
        if live_runs(paths):
            sys.exit(
                f"These workshop logins are in organization {saved}. Switch to it with "
                f"`confluent organization use {saved}`, or run `uv run workshop-logins --destroy` there first."
            )
        paths.secrets.unlink(missing_ok=True)  # the old organization's key
    if org:
        _save(paths.settings, ORG, org)


def ensure_api_key(paths: Paths) -> None:
    """The OrganizationAdmin Cloud API key Terraform uses: exported, saved, or created for the signed-in user."""
    if os.environ.get(KEY) and os.environ.get(SECRET):
        return
    saved = dotenv_values(paths.secrets) if paths.secrets.exists() else {}
    key, secret = saved.get(KEY) or "", saved.get(SECRET) or ""
    if key and secret and _run([processes.exe("confluent"), "api-key", "describe", key]).returncode == 0:
        os.environ[KEY], os.environ[SECRET] = key, secret
        return
    key, secret = generate_confluent_api_keys("workshop-logins")
    if not (key and secret):
        sys.exit("Couldn't create a Cloud API key for the workshop logins.")
    _save(paths.secrets, KEY, key)
    _save(paths.secrets, SECRET, secret)
    os.environ[KEY], os.environ[SECRET] = key, secret


def ensure_pattern(paths: Paths, interactive: bool) -> str:
    pattern = os.environ.get(PATTERN) or _settings(paths).get(PATTERN, "")
    if not pattern:
        if not interactive:
            sys.exit(f"Set {PATTERN} (for example you+wp{{N}}@example.com) in {paths.settings}.")
        print("\nAttendee logins are plus-addresses of an inbox you can read, numbered with {N}.")
        while not valid_pattern(pattern):
            pattern = prompt_with_default("Login pattern", default_pattern(signed_in_email()))
            if not valid_pattern(pattern):
                print("It needs {N} where the number goes, like you+wp{N}@example.com.")
        _save(paths.settings, PATTERN, pattern)
    elif not valid_pattern(pattern):
        sys.exit(f"{PATTERN}={pattern} in {paths.settings} needs {{N}} where the number goes.")
    os.environ[PATTERN] = pattern
    return pattern


def ensure_1password() -> None:
    if not shutil.which("op"):
        sys.exit("Install the 1Password CLI (`brew install 1password-cli`): wsa keeps the logins' passwords there.")
    if _run([processes.exe("op"), "whoami"]).returncode != 0:
        sys.exit("Sign in to the 1Password CLI (`op signin`, or turn on the desktop app's CLI integration).")
    if _run([processes.exe("op"), "vault", "get", OP_VAULT]).returncode != 0:
        print(f'Creating the 1Password vault "{OP_VAULT}" for the logins\' passwords.')
        made = _run([processes.exe("op"), "vault", "create", OP_VAULT])
        if made.returncode != 0:
            sys.exit(f"Couldn't create it: {made.stderr.strip()}")


def password(account: int) -> str:
    """A login's password from 1Password, or "" when wsa hasn't stored one."""
    ref = f"op://{OP_VAULT}/Account {account:03d}/{OP_PLATFORM}/password"
    result = _run([processes.exe("op"), "read", ref])
    return result.stdout.strip() if result.returncode == 0 else ""


def _gmail_credentials() -> Path:
    path = Path(os.environ.get("WSA_GOOGLE_CREDENTIALS") or GMAIL_CREDS).expanduser()
    if not path.is_file():
        sys.exit(
            f"wsa sets each new login's password from its invitation email, and reads that inbox with a Google "
            f"OAuth client. Once: create a Desktop-app OAuth client in Google Cloud for the inbox, turn on the "
            f"Gmail API, and save its JSON as {GMAIL_CREDS}. Then rerun."
        )
    return path


def _ranges(numbers: list[int]) -> str:
    return ",".join(str(n) for n in numbers)


def ensure_users(binary: Path, paths: Paths, spec: Path, pattern: str, count: int) -> None:
    """Every login is an accepted user of the organization with its password in 1Password.

    Invites the missing ones, then has wsa accept the invitations (and set a password for a user that has none).
    """
    users = _confluent_rows("iam", "user", "list")
    if users is None:
        sys.exit("Couldn't list the organization's users (`confluent iam user list`).")
    existing = {_field(row, "email").lower() for row in users}
    invited = {_field(row, "email").lower() for row in _confluent_rows("iam", "user", "invitation", "list") or []}
    to_accept, to_reset = [], []
    for number, email in enumerate(emails(pattern, count), start=1):
        if email.lower() in existing:
            if not password(number):
                to_reset.append(number)
            continue
        if email.lower() not in invited:
            made = _run([processes.exe("confluent"), "iam", "user", "invitation", "create", email])
            if made.returncode != 0:
                sys.exit(f"Couldn't invite {email}: {made.stderr.strip()}")
        to_accept.append(number)
    if to_accept:
        print(f"\nAccepting {len(to_accept)} invitations (wsa reads them from the inbox and sets passwords)...")
        _wsa_or_exit(
            binary,
            paths,
            "accept-account-invitation",
            *("-w", str(spec), "--platform", OP_PLATFORM, "--accounts", _ranges(to_accept)),
            *("--gmail-credentials", str(_gmail_credentials())),
        )
    if to_reset:
        print(f"\nSetting passwords for {len(to_reset)} logins that have none in 1Password...")
        _wsa_or_exit(
            binary,
            paths,
            "reset-account-password",
            *("-w", str(spec), "--platform", OP_PLATFORM, "--accounts", _ranges(to_reset)),
            *("--gmail-credentials", str(_gmail_credentials())),
        )
    print(f"✓ {count} logins are users of the organization")


def _wsa_or_exit(binary: Path, paths: Paths, *args: str) -> None:
    code = _wsa(binary, paths, *args)
    if code:
        sys.exit(f"wsa {args[0]} failed (exit {code}). Fix what it reported above and rerun; finished steps are kept.")


def _dispenser(paths: Paths) -> str:
    value = os.environ.get(DISPENSER) or _settings(paths).get(DISPENSER, "")
    return "" if value.startswith("<") else value


# ---- create and destroy ------------------------------------------------------------------------------------


def write_handout(paths: Paths, run_id: str) -> int:
    """logins.csv: email, password, and environment for each login wsa built. Returns the row count."""
    built = paths.output / run_id / "build-output.csv"
    with built.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    paths.handout.touch(mode=0o600, exist_ok=True)
    paths.handout.chmod(0o600)
    with paths.handout.open("w", encoding="utf-8", newline="") as f:
        out = csv.writer(f)
        out.writerow(["Email", "Password", "Environment ID"])
        for row in rows:
            account = int(row["Account"])
            out.writerow([row["Email"], password(account), row.get("Confluent Cloud / Environment ID", "")])
    return len(rows)


def create(args: argparse.Namespace, root: Path, paths: Paths) -> None:
    interactive = sys.stdin.isatty() and not args.yes
    binary = find_wsa(root)
    org = require_org_admin()
    check_org(paths, org)
    pattern = ensure_pattern(paths, interactive)

    saved = int(_settings(paths).get(ATTENDEES) or 0)
    count = args.attendees
    if count is None:
        count = (
            int(prompt_with_default("How many attendees?", str(saved or DEFAULT_ATTENDEES)))
            if interactive
            else saved or DEFAULT_ATTENDEES
        )
    runs = live_runs(paths)
    if runs and count < saved:
        sys.exit(f"These logins already go up to {saved}. To start over, run `uv run workshop-logins --destroy`.")
    if count < 1:
        sys.exit("--attendees must be at least 1.")
    first, last = emails(pattern, count)[0], emails(pattern, count)[-1]
    if interactive and not prompt_yes_no(f"Make {count} workshop logins ({first} to {last}) in {org}?", True):
        sys.exit("Cancelled.")
    _save(paths.settings, ATTENDEES, str(count))

    ensure_1password()
    ensure_api_key(paths)
    spec = write_spec(paths, count)
    ensure_users(binary, paths, spec, pattern, count)

    build = ["build", "-w", str(spec), "--accounts", f"1-{count}", "--concurrency", CONCURRENCY]
    if runs:  # rerun: the same run, so every login keeps its one environment
        build += ["--run-id", runs[0], "--force"]
    sheet = _dispenser(paths)
    build += ["--sheets-credentials", str(_gmail_credentials())] if sheet else ["--no-dispenser-check"]
    print(f"\nCreating {count} environments...")
    code = _wsa(binary, paths, *build)
    runs = live_runs(paths)
    if code or not runs:
        sys.exit(f"wsa build failed (exit {code}). Rerun `uv run workshop-logins` to retry; finished logins are kept.")
    rows = write_handout(paths, runs[0])
    if sheet:
        _wsa(
            binary,
            paths,
            "dispenser-upload",
            "--run-id",
            runs[0],
            "--sheets-credentials",
            str(_gmail_credentials()),
            "--yes",
        )
    print(f"\n✓ {rows} workshop logins are ready: {paths.handout}")
    print("  Hand one row to each attendee. They follow the guide as written and enter it when deploy asks.")
    print("  After the workshop: uv run workshop-logins --destroy")


def delete_attendee_keys(pool: set[str]) -> None:
    """Delete API keys the logins made (deploy's Cloud key, the RTCE Global key): Confluent allows 10 per user."""
    deleted = 0
    for row in _confluent_rows("api-key", "list") or []:
        owner = (_field(row, "owner_email") or _field(row, "email")).lower()
        key = _field(row, "key") or _field(row, "api_key")
        if owner in pool and key:
            if _run([processes.exe("confluent"), "api-key", "delete", key, "--force"]).returncode == 0:
                deleted += 1
    if deleted:
        print(f"✓ Deleted {deleted} API keys the attendees created")


def destroy(args: argparse.Namespace, root: Path, paths: Paths) -> None:
    runs = live_runs(paths)
    if not runs:
        sys.exit("There are no workshop logins to destroy.")
    binary = find_wsa(root)
    org = require_org_admin()
    check_org(paths, org)
    settings = _settings(paths)
    count = int(settings.get(ATTENDEES) or 0)
    pattern = settings.get(PATTERN, "")
    if sys.stdin.isatty() and not args.yes:
        what = f"the {count} workshop logins' environments (and everything attendees built in them)"
        if not prompt_yes_no(f"Delete {what} and change their passwords?", False):
            sys.exit("Cancelled.")
    ensure_api_key(paths)
    gmail = Path(os.environ.get("WSA_GOOGLE_CREDENTIALS") or GMAIL_CREDS).expanduser()
    clean = ["clean", "-w", str(paths.generated if paths.generated.exists() else paths.spec)]
    clean += ["--run-id", runs[0], "--concurrency", CONCURRENCY]
    if gmail.is_file():
        clean += ["--gmail-credentials", str(gmail)]
    else:
        print(f"⚠ No {GMAIL_CREDS}: the passwords stay the same, so this workshop's logins keep working.")
        clean.append("--no-password-reset")
    clean += ["--sheets-credentials", str(gmail)] if _dispenser(paths) and gmail.is_file() else ["--no-dispenser-clear"]
    code = _wsa(binary, paths, *clean)
    if code:
        sys.exit(f"wsa clean failed (exit {code}). Rerun `uv run workshop-logins --destroy`; finished logins are kept.")
    if pattern and count:
        delete_attendee_keys({email.lower() for email in emails(pattern, count)})
    paths.handout.unlink(missing_ok=True)
    print("✓ Workshop logins destroyed. The users stay in the organization for the next workshop.")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--attendees", type=int, help="How many logins (default: ask; rerun with more to add)")
    parser.add_argument("--destroy", action="store_true", help="After the workshop: delete the environments")
    parser.add_argument("--yes", action="store_true", help="Don't ask")
    args = parser.parse_args(argv)
    root = get_project_root()
    paths = Paths(root)
    (destroy if args.destroy else create)(args, root, paths)


if __name__ == "__main__":
    main()
