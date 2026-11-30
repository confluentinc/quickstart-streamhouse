#!/usr/bin/env python3
"""
Deploy the Streamhouse labs to Confluent Cloud: Flight Disruptions, Agentic Pit Decisions, or both.

Both labs share one environment, cluster, and Flink pool (terraform/core) and add their own
Terraform root on top. The choice is asked once and saved to credentials.env (DEPLOY_LABS).

Agentic Pit Decisions (terraform/agentic-pit-decisions): the race tables and Claude hosted in
Confluent, then the Global API key, the lab's credential card, and the driver_race_history seed.

Flight Disruptions runs, in order:
  1. terraform/core        — environment, cluster, Flink pool, service accounts,
                             API keys, RTCE reader.
  2. terraform/airline-demo — the River Air Flink pipeline (source tables,
                             passenger_state, flight_impact).
     terraform/tableflow    — with AWS creds outside the workshop, Tableflow to
                             Iceberg in S3 with AWS Glue (the only root with the
                             AWS provider, so workshops never download it).
  3. The data generator (same data as `uv run airport-datagen`): 30 days of
     history and today's flights, then a 90-minute live stream in the background.
  4. Lightning Tables and RTCE on the demo topics, plus the RTCE MCP server for
     the coding agent chosen up front (same as `uv run setup-rtce`).

Both labs deploy their attendee starting point by default and prebuild the rest with
--with-labs. Flight Disruptions' starting point is the workshop: steps 1 and 2 build only
the source feeds (flights, itineraries, hotels, flight telemetry), passenger_recommendations,
and the agent's hosted model, and deploy stops after the Global API key. Attendees publish the
data, build passenger_state, flight_impact, and the recovery agent, and turn on Lightning Tables and RTCE themselves
(docs/flight-disruptions/workshop.md). Steps 1 to 4 above are the full demo, which
--with-labs, --video-2, and the bots deploy. The choice is saved to credentials.env, so
later runs stay in workshop mode, and a checkout that already has the full demo keeps it.

AWS-only by design (RTCE + Flink Native Inference are AWS-only), so there is no
cloud or region choice. Resource names use TF_VAR_resource_prefix from
credentials.env, or DEFAULT_PREFIX when unset (saved on first run so later
runs keep the same names), plus a random suffix. For a recorded demo, set
TF_VAR_deployment_name=RIVER-AIR-PROD instead to get fixed names such as
RIVER-AIR-PROD-ENV and RIVER-AIR-PROD-CLUSTER.

Usage:
  uv run deploy               # interactive; the only command a person needs
  uv run deploy --lab agentic-pit-decisions   # skip the lab question
  uv run deploy --with-labs   # presenters: prebuild what attendees write (the full Flight Disruptions demo)
  uv run deploy --workshop    # the Flight Disruptions workshop without the lab question
  uv run deploy --automated   # bots: non-interactive from credentials.env, registers Claude Code
  uv run deploy --testing     # bots: non-interactive from credentials.env, no MCP registration
  uv run deploy --always-on   # operators: the full demo running around the clock on AWS (Lambda + ECS)
  uv run deploy --always-on --reset-data   # same, after tombstoning every generated key
  uv run deploy --workshop --testing   # test runs: the workshop with no prompts (bots alone deploy the full demo)
  uv run destroy --testing    # the matching teardown with no prompts; keeps credentials.env, stops the local datagen
"""

import argparse
import json
import os
import shlex
import shutil
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

from dotenv import dotenv_values, set_key, unset_key

from scripts import existing_env, processes, setup_rtce
from scripts.credentials import (
    generate_confluent_api_keys,
    load_or_create_credentials_file,
)
from scripts.login_checks import check_confluent_login, ensure_confluent_login, prompt_and_save_login
from scripts.terraform import get_project_root, run_terraform_output
from scripts.terraform_runner import run_terraform
from scripts.tfvars import write_tfvars_for_deployment
from scripts.ui import prompt_choice, prompt_with_default, prompt_yes_no

DEFAULT_REGION = "us-east-1"  # RTCE-supported; Confluent-hosted Claude available here
DEFAULT_PREFIX = "streamhouse"
# Lab id -> (display name, Terraform root). Both build on terraform/core.
LABS = {
    "flight-disruptions": ("Agentic Airline Operations", "airline-demo"),
    "agentic-pit-decisions": ("Agentic Pit Decisions", "agentic-pit-decisions"),
}
FLIGHT_DISRUPTIONS, PIT_DECISIONS = LABS
DEPLOYED_AS = "CONFLUENT_DEPLOYED_AS"  # credentials.env: the email the last deploy ran as
DEPLOYED_ORG = "CONFLUENT_DEPLOYED_ORG"  # and its organization: one email can be in several
DEPLOY_LABS = "DEPLOY_LABS"  # credentials.env: the labs the last deploy chose, comma-separated
WORKSHOP = "TF_VAR_workshop"  # credentials.env flag that keeps a checkout in workshop mode
# The recovery agent's statements in terraform/airline-demo, applied once RTCE is up.
AGENT_TARGETS = (
    "confluent_flink_statement.agent_setup",
    "confluent_flink_statement.passenger_state_changes",
    "confluent_flink_statement.impacted_passengers",
    "confluent_flink_statement.recovery_agent",
    "confluent_flink_statement.recovery_offers",
    # Conditional (count) outside the workshop or on a Dedicated cluster, so Terraform moves them
    # to [0] in state and rejects a targeted plan that leaves them out.
    "confluent_flink_statement.passenger_state",
    "confluent_flink_statement.flight_impact",
    "confluent_api_key.hotel_webhook",
    "confluent_connector.hotel_webhook",
    "confluent_flink_statement.hotel_inventory_feed",
)
# --video-2 stops short of what Demo 2 creates on screen (the model, tool, agent, and INSERT): only the
# two staging tables the INSERT reads.
VIDEO_2_TARGETS = (
    "confluent_flink_statement.passenger_state_changes",
    "confluent_flink_statement.impacted_passengers",
)

# --always-on: the full demo running around the clock on AWS (terraform/always-on). Saved to credentials.env,
# so later plain `uv run deploy` runs keep it; `uv run destroy` clears it.
ALWAYS_ON = "TF_VAR_always_on"
CONTINUOUS = "TF_VAR_continuous"  # var.continuous in terraform/airline-demo and terraform/tableflow
ALWAYS_ON_NAME = "river-air-demo"  # TF_VAR_deployment_name when none is saved
DEMO_USER_EMAILS = "DEMO_USER_EMAILS"  # credentials.env: the demo users (invited by hand), comma-separated
DEMO_USER_ROLE = "EnvironmentAdmin"
ALWAYS_ON_CARD = "tmp/always-on-card.env"
# Amazon Quick over the Tableflow history (terraform/always-on/quick.tf). Quick users live in the account's identity
# region, whatever region the demo runs in; deploy shares Quick with the demo users who have one.
QUICK_IDENTITY_REGION = "us-east-1"
QUICK_TABLES = ("flight_impact", "passenger_recommendations")
GLUE_WAIT_SECONDS = 900  # Tableflow's first sync of a topic takes a few minutes
# Compacted, so a source feed keeps each flight's, passenger's, and hotel's latest row however long it runs.
COMPACTED_TOPICS = ("flight_status", "passenger_itineraries", "hotel_inventory", "flight_telemetry")
# terraform/always-on creates the Lambda and ECS roles, so the operator must be able to.
ALWAYS_ON_IAM_ACTIONS = (
    "iam:CreateRole",
    "iam:PutRolePolicy",
    "iam:AttachRolePolicy",
    "iam:CreatePolicy",
    "iam:PassRole",
)
# Quick is optional: without these, deploy skips it (QUICK_DENIED) rather than stopping the always-on deploy.
QUICK_IAM_ACTIONS = ("athena:CreateWorkGroup", "quicksight:CreateDataSource", "quicksight:CreateTopic")
QUICK_DENIED = "STREAMHOUSE_QUICK_DENIED"
QUICK_OWNER_ROLES = {"AUTHOR", "ADMIN", "AUTHOR_PRO", "ADMIN_PRO"}  # Quick rejects owner permissions for a Reader

# Module-level buffer for Plan B fallback when set_key() fails (e.g. Windows locks).
_pending_writes: dict = {}
_write_failed: bool = False


def _detect_ambient_aws_credentials() -> tuple[str, str, str] | None:
    """Resolve AWS credentials via boto3's standard chain (env vars, `aws sso
    login` cache, shared config/profile, IMDS, ...). Returns
    (access_key, secret_key, session_token) — session_token is "" when the
    credentials aren't temporary — or None if nothing resolves.

    Preferred over asking the user to paste one in: a temporary session
    token is a long (~300-400 char) string, and pasting that into a plain
    terminal prompt can freeze some terminals. Most people running this
    already have valid AWS credentials in their shell (SSO login, env vars,
    a profile), so this picks those up directly instead.
    """
    try:
        import boto3

        resolved = boto3.Session().get_credentials()
        if resolved is None:
            return None
        frozen = resolved.get_frozen_credentials()
        if not frozen.access_key or not frozen.secret_key:
            return None
        return frozen.access_key, frozen.secret_key, frozen.token or ""
    except Exception:
        return None


def _save_env_safe(creds_file, key: str, value: str) -> None:
    """Write a key to credentials.env with retry + in-memory fallback."""
    global _write_failed
    if _write_failed:
        _pending_writes[key] = value
        return
    for attempt in range(3):
        try:
            result = set_key(str(creds_file), key, value)
        except OSError:  # Windows: antivirus or a sync client holding credentials.env open for a moment
            result = (None, key, value)
        if result[0] is not None:
            check = dotenv_values(str(creds_file))
            if check.get(key) == value:
                return
        if attempt < 2:
            time.sleep(0.3 * (attempt + 1))
    _write_failed = True
    _pending_writes[key] = value


def _flush_pending_writes(creds_file, required: bool = True) -> None:
    """Bulk-write any buffered credentials (Plan B), retrying a file another program holds open.

    required=False (after Ready): this run already holds the values, so a still-locked file only warns.
    """
    global _write_failed
    if not _pending_writes:
        return
    error, existing = None, None
    for attempt in range(3):
        try:
            if existing is None:  # read once: a failed attempt may have truncated the file
                existing = dotenv_values(str(creds_file)) if creds_file.exists() else {}
            _write_pending(creds_file, existing)
            error = None
            break
        except Exception as exc:  # Windows: OneDrive or antivirus holding credentials.env open
            error = exc
            time.sleep(0.5 * (attempt + 1))
    if error is not None:
        if required:
            print(f"\n✗ Could not write credentials.env: {error}", file=sys.stderr)
            sys.exit(1)
        print(
            f"⚠ credentials.env is busy, so these settings weren't saved: {', '.join(_pending_writes)}. "
            "This deploy still uses them; rerun `uv run deploy` later to save them."
        )
        return
    _pending_writes.clear()
    _write_failed = False  # the file is writable again: later saves go straight to it


def _post_ready_flush_required() -> bool:
    """After Ready, only the deploying account's email and org may go unsaved (destroy then just asks to delete
    the key by hand). Anything else, like the workshop setting or the environment ID, must reach credentials.env
    before Terraform runs: without it the next deploy would build the full demo over the workshop."""
    return bool(set(_pending_writes) - {DEPLOYED_AS, DEPLOYED_ORG})


def _write_pending(creds_file, existing: dict) -> None:
    existing = {**existing, **_pending_writes}
    with open(creds_file, "w", encoding="utf-8", newline="\n") as f:
        for k, v in existing.items():  # double-quoted with escapes, so a ' or " in a password survives
            escaped = (v or "").replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")
            f.write(f'{k}="{escaped}"\n')
    check = dotenv_values(str(creds_file))
    for k, v in _pending_writes.items():
        if check.get(k) != v:
            raise ValueError(f"Read-back verification failed for {k}")


def _check_writable(root) -> None:
    """Stop before any prompt or Terraform run if the checkout can't be written to.

    Without this, a read-only folder lets deploy run on in memory, then Terraform can't save its
    state and later commands fail with "state not found".
    """
    problems = []
    creds_file = root / "credentials.env"
    if creds_file.exists() and not os.access(creds_file, os.W_OK):
        problems.append(f"  - {creds_file}: not writable")
    for folder in (root, *(root / "terraform" / name for name in ("core", "airline-demo", "tableflow"))):
        if not folder.exists():
            continue
        probe = folder / ".write-check"
        try:
            probe.write_text("", encoding="utf-8")
            probe.unlink()
        except OSError as e:
            problems.append(f"  - {folder}: {e.strerror or e}")
    if problems:
        print("✗ Deploy needs to write credentials.env and Terraform state, but cannot write to:")
        print("\n".join(problems))
        if sys.platform == "win32":
            print(
                "\nClone the repo into a folder you own, such as your user folder (cd $HOME), and deploy from there."
                "\nIf the folder is in OneDrive or held open by another program, close that program or move the clone."
            )
            sys.exit(1)
        quoted = shlex.quote(str(root))
        print("\nTry this, then run `uv run deploy` again:")
        print(f"  chmod -R u+w {quoted}")
        print(
            "If that says 'Operation not permitted' or the folder belongs to another user "
            "(for example it was cloned with sudo), take ownership instead:"
        )
        print(f'  sudo chown -R "$(whoami)" {quoted}')
        print("Or clone the repo into a folder you own, such as your home folder, and deploy from there.")
        sys.exit(1)


def _deploy(root, targets, video_2: bool = False) -> None:
    print("\n=== Starting Deployment ===")
    # A redeploy keeps the recovery agent when its RTCE connection already exists.
    # --video-2 never does: Demo 2 creates the agent on screen.
    infra = setup_rtce.core_infra(root / "credentials.env") if "airline-demo" in targets else None
    if not video_2 and infra and setup_rtce.agent_connection_exists(infra):
        os.environ["TF_VAR_enable_recovery_agent"] = "true"
    for env in targets:
        env_path = root / "terraform" / env
        if not env_path.exists():
            print(f"Warning: {env_path} does not exist, skipping.")
            continue
        if not run_terraform(env_path):
            print(f"\nDeployment failed at {env}. Stopping.")
            sys.exit(1)
    print("\n✓ All deployments completed successfully!")


def _workshop_mode(
    requested: bool, full: bool, creds_file, creds: dict, default: bool = True, save: bool = True
) -> bool:
    """True for a Flight Disruptions workshop deploy; saved so later runs stay in it.

    The workshop is the default (bots pass default=False), --workshop asks for it, and full (--with-labs or
    --video-2) asks for the full demo. A checkout can't switch either way: a workshop apply destroys what the
    full one built, and a full apply collides with the tables attendees created. `uv run destroy` clears it.
    """
    airline_state = creds_file.parent / "terraform" / "airline-demo" / "terraform.tfstate"
    if creds.get(WORKSHOP) == "true":
        if full:
            sys.exit(
                "This checkout has the workshop, where attendees build the pipeline themselves. "
                "Run `uv run destroy` first, or deploy the full demo from another clone."
            )
        return True
    if _has_resources(airline_state):
        if requested:
            sys.exit(
                "This checkout already has a full deployment, which --workshop would partly destroy. "
                "Run `uv run destroy` first, or deploy the workshop from another clone."
            )
        return False
    if full or not (requested or default):
        return False
    if save:  # people save it only once they confirm Ready (see main)
        _save_env_safe(creds_file, WORKSHOP, "true")
        creds[WORKSHOP] = "true"
    return True


def _forget_stale_workshop(creds_file, creds: dict) -> None:
    """People: drop a workshop setting the airline lab no longer backs (a failed first deploy, an older checkout).

    Runs before the mode checks, so it can't block --always-on or the full demo. Bots keep theirs.
    """
    airline_state = creds_file.parent / "terraform" / "airline-demo" / "terraform.tfstate"
    if creds.get(WORKSHOP) == "true" and not _has_resources(airline_state):
        creds.pop(WORKSHOP, None)
        try:
            unset_key(str(creds_file), WORKSHOP)
        except OSError:  # Windows: credentials.env locked for a moment; the next run drops it again
            pass


def _workshop_saved(args, creds: dict) -> bool:
    """--workshop, now or on an earlier run: deploy only Flight Disruptions without asking which lab."""
    return args.workshop or creds.get(WORKSHOP) == "true"


def _always_on_mode(args, creds_file, creds: dict) -> bool:
    """True for --always-on, now or on an earlier run. It implies the full Flight Disruptions demo (--with-labs
    --lab flight-disruptions). Nothing is saved here: _save_always_on runs once the deploy goes ahead."""
    if not (args.always_on or creds.get(ALWAYS_ON) == "true"):
        if args.reset_data:
            sys.exit("--reset-data only applies with --always-on.")
        return False
    if args.workshop or args.video_2:
        sys.exit("This checkout runs the always-on demo, the full demo; drop --workshop and --video-2.")
    if creds.get(WORKSHOP) == "true":
        sys.exit(
            "This checkout has the workshop, which --always-on would partly destroy. "
            "Run `uv run destroy` first, or deploy the always-on demo from another clone."
        )
    if args.lab not in (None, FLIGHT_DISRUPTIONS):
        sys.exit("--always-on deploys the Agentic Airline Operations lab; drop --lab or pick flight-disruptions.")
    args.with_labs, args.lab = True, FLIGHT_DISRUPTIONS
    return True


def _save_always_on(creds_file, creds: dict) -> None:
    """Save the mode, var.continuous, and a fixed deployment name, so later plain runs stay always-on."""
    for key in (ALWAYS_ON, CONTINUOUS):
        _save_env_safe(creds_file, key, "true")
        creds[key] = "true"
    if not creds.get("TF_VAR_deployment_name"):
        if (creds_file.parent / "terraform" / "core" / "terraform.tfstate").exists():
            # A new name would rename (and partly replace) what core already built.
            print("Always-on: keeping this deployment's current names (TF_VAR_deployment_name is unset).")
        else:
            _save_env_safe(creds_file, "TF_VAR_deployment_name", ALWAYS_ON_NAME)
            creds["TF_VAR_deployment_name"] = ALWAYS_ON_NAME
    _flush_pending_writes(creds_file)


def _demo_emails(creds: dict) -> list[str]:
    return [email.strip() for email in (creds.get(DEMO_USER_EMAILS) or "").split(",") if email.strip()]


def _ask_demo_emails(creds_file, creds: dict) -> None:
    """Ask once for the demo users' emails; they were invited to the organization by hand."""
    if creds.get(DEMO_USER_EMAILS):
        return
    emails = prompt_with_default(
        "Demo users' emails, comma-separated (already invited; they get EnvironmentAdmin)", "", required=False
    )
    if emails:
        _save_env_safe(creds_file, DEMO_USER_EMAILS, emails)
        creds[DEMO_USER_EMAILS] = emails


def _targets(labs: list[str], tableflow: bool = False) -> list[str]:
    """The Terraform roots to apply, in order. terraform/tableflow comes last, and only when Tableflow is on."""
    roots = ["core", *(LABS[lab][1] for lab in labs)]
    return [*roots, "tableflow"] if tableflow and FLIGHT_DISRUPTIONS in labs else roots


def _tableflow_on(labs: list[str], workshop: bool, creds: dict) -> bool:
    """True when this deploy builds Demo 3's Tableflow path: Flight Disruptions outside the workshop, with Tableflow
    AWS creds. Only terraform/tableflow declares the AWS provider, so no workshop deploy ever downloads it."""
    enabled = creds.get("TF_VAR_enable_analytics") or os.environ.get("TF_VAR_enable_analytics") or "true"
    has_creds = bool((creds.get("TF_VAR_aws_tableflow_access_key") or "").strip())
    return FLIGHT_DISRUPTIONS in labs and not workshop and has_creds and enabled.strip().lower() != "false"


def _has_resources(state: Path) -> bool:
    """Whether a Terraform state holds real resources. A failed first apply can leave a state with none."""
    try:
        data = json.loads(state.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return False
    return any(r.get("mode") == "managed" and r.get("instances") for r in data.get("resources") or [])


def _deployed_labs(root) -> list[str]:
    """The labs this checkout has deployed: a state with resources, until destroy removes it."""
    return [
        lab for lab, (_, env) in LABS.items() if _has_resources(Path(root) / "terraform" / env / "terraform.tfstate")
    ]


def _select_labs(requested: str | None, creds_file, creds: dict, workshop: bool, interactive: bool) -> list[str]:
    """The labs to deploy: --lab, else asked (interactive), else the saved choice. Saved for the next run.

    People are always asked, and the labs already deployed here are marked. Only the picked labs are deployed; a lab
    that isn't picked stays as it is. Bots aren't asked: a saved workshop is Flight Disruptions' (keeping Pit Decisions
    when the last run picked both), and with nothing saved they get Flight Disruptions.
    """
    saved = [lab for lab in (creds.get(DEPLOY_LABS) or "").split(",") if lab in LABS]
    deployed = _deployed_labs(Path(creds_file).parent)
    if requested:
        labs = list(LABS) if requested == "both" else [requested]
    elif not interactive:
        labs = (
            (saved if FLIGHT_DISRUPTIONS in saved else [FLIGHT_DISRUPTIONS])
            if workshop
            else (saved or [FLIGHT_DISRUPTIONS])
        )
    else:
        labels = {lab: name + (" (already running)" if lab in deployed else "") for lab, (name, _) in LABS.items()}
        choice = prompt_choice("Which lab do you want to deploy?", [*labels.values(), "Both"])
        labs = list(LABS) if choice == "Both" else [lab for lab, label in labels.items() if label == choice]
    if workshop and FLIGHT_DISRUPTIONS not in labs and not interactive:  # people pick from the question instead
        sys.exit("--workshop deploys the Agentic Airline Operations lab; drop --lab or pick flight-disruptions.")
    _save_env_safe(creds_file, DEPLOY_LABS, ",".join(labs))
    creds[DEPLOY_LABS] = ",".join(labs)
    return labs


def _existing_environment(
    args, creds_file, creds: dict, labs: list[str], workshop: bool, *, interactive: bool, save: bool = True
) -> str:
    """Choose the existing environment to deploy into ("" for a new one) and check it before Terraform runs."""
    full = existing_env.full_demo(
        with_labs=args.with_labs,
        video_2=args.video_2,
        always_on=args.always_on,
        flights=FLIGHT_DISRUPTIONS in labs,
        workshop=workshop,
    )
    outputs = setup_rtce._read_core_tf_outputs(creds_file)
    # A redeploy of a new-environment checkout keeps today's flow: no question (a saved ID still gets checked).
    ask = interactive and not (outputs and not outputs.get("existing_environment"))
    env_id = existing_env.choose(args.environment, creds_file, creds, interactive=ask, full=full, save=False)
    existing_env.check_flow_switch(env_id, outputs)
    if env_id:
        user_id = existing_env.preflight(env_id)
        if save:  # only an ID that passed the checks is remembered; people's once they confirm Ready
            existing_env.save(creds_file, creds, env_id)
        os.environ["TF_VAR_user_id"] = user_id  # never saved: core needs it each run to own the keys
        os.environ[existing_env.ENV_KEY] = env_id
        print(f"✓ Deploying into your existing environment {env_id}")
    return env_id


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Deploy the Streamhouse labs")
    parser.add_argument(
        "--lab",
        choices=(*LABS, "both"),
        help="Which lab to deploy (default: ask, then remember the answer in credentials.env)",
    )
    parser.add_argument(
        "--with-labs",
        action="store_true",
        help="Prebuild what attendees write, for a demo: Agentic Airline Operations' full pipeline, stream, agent, "
        "and RTCE; Agentic Pit Decisions' Steps 1 and 3 (car_state, the agent, pit_decisions)",
    )
    parser.add_argument(
        "--workshop",
        action="store_true",
        help="Deploy only the Agentic Airline Operations workshop, skipping the lab question",
    )
    parser.add_argument(
        "--automated",
        action="store_true",
        help="Bots: load credentials.env, skip prompts, register the RTCE MCP server with Claude Code",
    )
    parser.add_argument(
        "--testing",
        action="store_true",
        help="Bots: load credentials.env, skip prompts, no MCP registration",
    )
    # Not advertised: for recording, deploys everything fresh up to where Demo 2's statements run live.
    parser.add_argument("--video-2", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--speed", type=float, default=1.0, help=argparse.SUPPRESS)
    parser.add_argument(
        "--always-on",
        action="store_true",
        help="Operators: run the full Agentic Airline Operations demo around the clock on AWS (saved for later runs)",
    )
    parser.add_argument(
        "--reset-data",
        action="store_true",
        help="With --always-on: tombstone every generated key before publishing the data again",
    )
    parser.add_argument(
        "--environment",
        metavar="ENV_ID",
        help="Deploy a workshop into this existing environment (saved for later runs)",
    )
    args = parser.parse_args(argv)
    if args.always_on and (args.workshop or args.video_2):
        parser.error("--always-on deploys the full demo; drop --workshop and --video-2")
    if args.automated and args.testing:
        parser.error("--automated and --testing are mutually exclusive")
    if args.workshop and (args.video_2 or args.with_labs):
        parser.error("--workshop deploys the starting point; drop --with-labs and --video-2")
    if args.speed <= 0:
        parser.error("--speed must be greater than 0")
    return args


def main():
    args = _parse_args()

    print("=== Streamhouse Labs — Deploy ===")
    root = get_project_root()
    _check_writable(root)

    # ---- Non-interactive -------------------------------------------------
    if args.automated or args.testing:
        creds_file = root / "credentials.env"
        if not creds_file.exists():
            print("Error: credentials.env not found. Run `uv run deploy` interactively first.")
            sys.exit(1)
        creds = dotenv_values(str(creds_file))

        missing = [
            label
            for key, label in {
                "TF_VAR_confluent_cloud_api_key": "Confluent Cloud API Key",
                "TF_VAR_confluent_cloud_api_secret": "Confluent Cloud API Secret",
            }.items()
            if not (creds.get(key) or "").strip()
        ]
        if missing:
            print("Error: credentials.env is missing:")
            for m in missing:
                print(f"  - {m}")
            sys.exit(1)

        region = creds.get("TF_VAR_cloud_region", DEFAULT_REGION) or DEFAULT_REGION
        prefix = creds.get("TF_VAR_resource_prefix", "") or ""
        always_on = _always_on_mode(args, creds_file, creds)
        labs = _select_labs(args.lab, creds_file, creds, _workshop_saved(args, creds), interactive=False)
        workshop = FLIGHT_DISRUPTIONS in labs and _workshop_mode(
            args.workshop, args.with_labs or args.video_2, creds_file, creds, default=False
        )
        if always_on:
            _save_always_on(creds_file, creds)
        _flush_pending_writes(creds_file)
        if always_on:
            _export_aws_credentials(creds)
            _preflight_always_on(creds)
        ensure_confluent_login(creds)
        _existing_environment(args, creds_file, creds, labs, workshop, interactive=False)
        targets = _targets(labs, _tableflow_on(labs, workshop, creds))
        print(
            f"✓ Credentials loaded. Region: {region}. Deploying: {', '.join(targets)}"
            f"{' (workshop)' if workshop else ''}\n"
        )
        write_tfvars_for_deployment(root, region, creds, resource_prefix=prefix)
        for key, value in creds.items():
            if value:
                os.environ[key] = value
        _deploy(root, targets, args.video_2)
        if always_on:
            _finish_always_on(root, args.reset_data)
            return
        if PIT_DECISIONS in labs:
            _finish_pit_decisions(root, args.with_labs)
        if workshop:
            _finish_workshop(root)
        elif FLIGHT_DISRUPTIONS in labs:
            _finish(root, "claude" if args.automated else "none", args.video_2, args.speed)
        return

    # ---- Interactive -----------------------------------------------------
    creds_file, creds = load_or_create_credentials_file(root)
    _forget_stale_workshop(creds_file, creds)
    always_on = _always_on_mode(args, creds_file, creds)
    # --workshop picks the airline lab without asking.
    if args.workshop and args.lab == PIT_DECISIONS:
        sys.exit("--workshop deploys the Agentic Airline Operations lab; drop --lab or pick flight-disruptions.")
    requested = args.lab or (FLIGHT_DISRUPTIONS if args.workshop else None)
    labs = _select_labs(requested, creds_file, creds, _workshop_saved(args, creds), interactive=True)
    flights = FLIGHT_DISRUPTIONS in labs
    workshop = flights and _workshop_mode(args.workshop, args.with_labs or args.video_2, creds_file, creds, save=False)
    if always_on:
        print("\nAlways-on: deploys the full demo, then runs the flight board and the generator on AWS.")
    elif flights and not workshop:
        print("\nFull demo: deploys the whole Agentic Airline Operations pipeline, stream, and recovery agent.")

    _sign_in(creds_file, creds)
    email = _signed_in_email()
    print(f"\n✓ Signed in as {email}" if email else "\n✓ Signed in to Confluent Cloud")
    org = existing_env.signed_in_org_id()
    _check_deploying_account(creds_file, creds, email, org)
    env_id = _existing_environment(args, creds_file, creds, labs, workshop, interactive=True, save=False)

    # No prompt: us-east-1 unless the user set TF_VAR_cloud_region in credentials.env.
    region = creds.get("TF_VAR_cloud_region") or DEFAULT_REGION

    # No prompt: reuse the saved prefix, else the default. Persisting it keeps
    # resource names stable if DEFAULT_PREFIX changes later.
    prefix = creds.get("TF_VAR_resource_prefix", "") or DEFAULT_PREFIX
    _save_env_safe(creds_file, "TF_VAR_resource_prefix", prefix)

    deployed = _has_resources(creds_file.parent / "terraform" / "core" / "terraform.tfstate")
    api_key, api_secret = _cloud_api_key(creds, prefix, env_id, deployed=deployed, email=email, org=org)
    _save_env_safe(creds_file, "TF_VAR_confluent_cloud_api_key", api_key)
    _save_env_safe(creds_file, "TF_VAR_confluent_cloud_api_secret", api_secret)

    # Both labs' agents run on a Confluent-hosted model; only Flight Disruptions has a Tableflow scene.
    if flights and not workshop:
        _prompt_aws_credentials(creds_file, creds)
    if always_on:
        _ask_demo_emails(creds_file, creds)

    _flush_pending_writes(creds_file)

    final_creds = dotenv_values(creds_file)
    if not workshop:
        final_creds.pop(WORKSHOP, None)  # Windows: a leftover the cleanup couldn't remove from a locked file
    if always_on:
        _export_aws_credentials(final_creds)
        _preflight_always_on(final_creds)
    targets = _targets(labs, _tableflow_on(labs, workshop, final_creds))
    if flights and not workshop:  # the full demo and always-on: presenters and operators
        analytics_state = "ENABLED" if "tableflow" in targets else "skipped (no Tableflow AWS creds)"
        print(f"\nTableflow S3/Glue analytics (Demo 3): {analytics_state}")
    if always_on:
        print(f"Always-on: then terraform/always-on, and {DEMO_USER_ROLE} for {len(_demo_emails(final_creds))} users")

    client = "none" if workshop or not flights or always_on else setup_rtce._pick_client()

    print()
    if not prompt_yes_no(_ready_question(labs, workshop, always_on, env_id, region, final_creds, deployed)):
        print("Deployment cancelled.")
        sys.exit(0)
    # Saved only now, so answering "n" leaves nothing behind for the next run to reuse without asking.
    if workshop:
        _save_env_safe(creds_file, WORKSHOP, "true")
        final_creds[WORKSHOP] = "true"
    if env_id:
        _save_env_safe(creds_file, existing_env.ENV_KEY, env_id)
        final_creds[existing_env.ENV_KEY] = env_id
    if email:  # names the account if a later deploy is signed in to another one (see _check_deploying_account)
        _save_env_safe(creds_file, DEPLOYED_AS, email)
    if org:
        _save_env_safe(creds_file, DEPLOYED_ORG, org)
    if always_on:
        _save_always_on(creds_file, final_creds)
    # Windows: saves held back by a locked credentials.env
    _flush_pending_writes(creds_file, required=_post_ready_flush_required())

    write_tfvars_for_deployment(root, region, final_creds, resource_prefix=prefix)
    for key, value in final_creds.items():
        if value:
            os.environ[key] = value
    _deploy(root, targets, args.video_2)
    if always_on:
        _finish_always_on(root, args.reset_data)
        return
    if PIT_DECISIONS in labs:
        _finish_pit_decisions(root, args.with_labs)
    if workshop:
        _finish_workshop(root)
        return
    if not flights:
        return
    _finish(root, client, args.video_2, args.speed)
    print()
    if prompt_yes_no("Start the app at http://127.0.0.1:8000 now?", default=True):
        from scripts.airport_app import main as run_app

        run_app([])
    else:
        print("Start it later with: uv run airport-app")


def _prompt_aws_credentials(creds_file, creds: dict) -> None:
    """Ask for the optional AWS credentials and save them to credentials.env.

    AWS credentials power the Tableflow S3/Glue analytics path (Demo 3) and are OPTIONAL.
    Try the ambient AWS credential chain first: pasting a long temporary
    session token into a plain terminal prompt can freeze some terminals,
    and most people running this already have valid AWS creds in their
    shell (`aws sso login`, env vars, a profile).
    """
    print(
        "\nAWS credentials power the Tableflow S3/Glue analytics path (Demo 3)."
        "\nThey're optional — without them, everything else still deploys, the recovery agent included."
    )
    access_key = secret_key = token = ""
    ambient = _detect_ambient_aws_credentials()
    if ambient:
        detected_key, detected_secret, detected_token = ambient
        masked = f"{detected_key[:4]}...{detected_key[-4:]}" if len(detected_key) > 8 else detected_key
        if prompt_yes_no(f"Detected AWS credentials in your environment ({masked}). Use these?", default=True):
            access_key, secret_key, token = detected_key, detected_secret, detected_token

    if not access_key:
        access_key = prompt_with_default(
            "AWS Access Key (optional)",
            creds.get("TF_VAR_aws_tableflow_access_key", ""),
            required=False,
        )
        if access_key:
            secret_key = prompt_with_default(
                "AWS Secret Key", creds.get("TF_VAR_aws_tableflow_secret_key", ""), secret=True
            )
            if access_key.startswith("ASIA"):
                print(
                    "Temporary credentials need a session token too — that's a long string (300-400 chars) "
                    "that can freeze some terminals on paste. If it does, Ctrl-C and re-run after setting "
                    f"{_env_hint('AWS_SESSION_TOKEN')} (and AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY) in your shell, "
                    "so this can auto-detect it instead of needing it pasted here."
                )
                token = prompt_with_default(
                    "AWS Session Token (temp creds)", creds.get("TF_VAR_aws_tableflow_session_token", ""), secret=True
                )

    if access_key and secret_key:
        _save_env_safe(creds_file, "TF_VAR_aws_tableflow_access_key", access_key)
        _save_env_safe(creds_file, "TF_VAR_aws_tableflow_secret_key", secret_key)
        if token:
            _save_env_safe(creds_file, "TF_VAR_aws_tableflow_session_token", token)


def _sign_in(creds_file, creds: dict) -> None:
    """Ask for the Confluent login only when the CLI isn't signed in and none is saved in credentials.env.

    A saved login that stopped working (a changed password) is asked for again by ensure_confluent_login.
    """
    prompted = False
    if not (creds.get("CONFLUENT_EMAIL") and creds.get("CONFLUENT_PASSWORD")) and not check_confluent_login():
        prompt_and_save_login(creds_file, creds)
        prompted = True
    ensure_confluent_login(creds, creds_file, interactive=not prompted)


def _signed_in_email() -> str:
    """The email the Confluent CLI is signed in with, or ""."""
    return existing_env.signed_in_email()


def _key_in_signed_in_account(key: str) -> bool:
    """Whether the Confluent CLI's signed-in account can see this API key.

    Only "forbidden" or "not found" means it can't. Any other failure (a network blip, a timeout) stops deploy:
    replacing the key then would leave the old one behind, where destroy can no longer delete it.
    """
    try:
        result = subprocess.run(
            [processes.exe("confluent"), "api-key", "describe", key, "-o", "json"],
            capture_output=True,
            text=True,
            timeout=60,
            encoding="utf-8",
            errors="replace",
        )
    except (OSError, subprocess.SubprocessError) as exc:
        sys.exit(f"Couldn't check your saved API key ({exc}). Check your connection and rerun `uv run deploy`.")
    if result.returncode == 0:
        return True
    error = (result.stderr or "").strip()
    if any(word in error.lower() for word in ("forbidden", "not found", "does not exist")):
        return False
    first_line = error.splitlines()[0] if error else f"exit code {result.returncode}"
    sys.exit(f"Couldn't check your saved API key ({first_line}). Check your connection and rerun `uv run deploy`.")


def _ready_question(
    labs: list[str], workshop: bool, always_on: bool, env_id: str, region: str, creds: dict, deployed: bool = False
) -> str:
    """The one-line summary people confirm: the labs (the airline lab's mode), any fixed name, where, and region.

    deployed: core already has an environment here, so a lab added now goes into it."""
    mode = " (always-on)" if always_on else " (workshop)" if workshop else " (full demo)"
    names = " and ".join(LABS[lab][0] + (mode if lab == FLIGHT_DISRUPTIONS else "") for lab in labs)
    fixed = (creds.get("TF_VAR_deployment_name") or "").strip()
    named = f" as {fixed.upper()}" if fixed else ""
    where = f"environment {env_id}" if env_id else "your current environment" if deployed else "a new environment"
    return f"Ready to deploy {names}{named} into {where} in {region}?"


def _check_deploying_account(creds_file, creds: dict, email: str, org: str = "") -> None:
    """Stop early when this folder's deployment came from another account or organization, before the environment
    check, whose "Can't find env-x" wouldn't say which account to sign in to."""
    why = existing_env.account_mismatch(creds, email, org)
    if why and _has_resources(Path(creds_file).parent / "terraform" / "core" / "terraform.tfstate"):
        sys.exit(f"{why}, or run `uv run destroy` first.")


def _cloud_api_key(
    creds: dict, prefix: str, env_id: str, deployed: bool = False, email: str = "", org: str = ""
) -> tuple[str, str]:
    """The saved Cloud API key, or a new one owned by the signed-in user. Asks only when creating one fails.

    Reusing it keeps keys from piling up (Confluent allows 10 per user; a full destroy deletes it). A saved key
    the signed-in account can't see (another Confluent account, or deleted) is replaced: Terraform would build
    with the wrong account.
    Unless this folder has a deployment from another account: it needs its own key, so deploy stops instead.
    Signed in as the account that deployed (the saved email), the key was deleted: a new one is safe.
    """
    key = (creds.get("TF_VAR_confluent_cloud_api_key") or "").strip()
    secret = (creds.get("TF_VAR_confluent_cloud_api_secret") or "").strip()
    if key and secret:
        if _key_in_signed_in_account(key):
            print("✓ Using your saved API key")
            return key, secret
        owner = (creds.get(DEPLOYED_AS) or "").strip()
        why = existing_env.account_mismatch(creds, email, org)
        same_account = bool(owner and email and not why)
        if deployed and not same_account:
            if why:
                sys.exit(f"{why}, or run `uv run destroy` first.")
            sys.exit(
                "This folder has a deployment, and its saved API key no longer works. Sign in to the Confluent "
                "account that deployed it (`confluent login`), or run `uv run destroy` first. If you are signed in "
                "to that account and the key was deleted, delete the TF_VAR_confluent_cloud_api_key and "
                "TF_VAR_confluent_cloud_api_secret lines in credentials.env and rerun."
            )
        print(
            "Your saved API key no longer exists; creating a new one."
            if same_account
            else f"Your saved API key {key} belongs to another Confluent account; creating a new one. "
            f"To remove it, sign in to that account and run `confluent api-key delete {key}`."
        )
    key, secret = generate_confluent_api_keys(prefix)
    if key and secret:
        return key, secret
    role = "EnvironmentAdmin" if env_id else "OrganizationAdmin"
    print(f"✗ Could not create an API key; enter an existing {role} key.")
    return (
        prompt_with_default("Confluent Cloud API Key", ""),
        prompt_with_default("Confluent Cloud API Secret", "", secret=True),
    )


def _env_hint(name: str) -> str:
    """How to set an environment variable in this computer's usual shell, for messages."""
    return f"`$env:{name} = '...'`" if sys.platform == "win32" else f"`export {name}=...`"


def _finish(root, client: str, video_2: bool = False, speed: float = 1.0) -> None:
    """Publish the demo data, start the live stream, enable Lightning Tables/RTCE, then the agent.

    With video_2, the agent stays unstarted and the stream starts last, so Demo 2's clock begins
    when everything is ready (as `uv run reset-demo-2` leaves it).
    """
    print("\n=== Publishing demo data ===")
    _run_datagen(root, agent=True, speed=speed, stream=not video_2)
    print("\n=== Enabling Lightning Tables and RTCE ===")
    setup_rtce.main(["--client", client])
    if video_2:
        print("\n=== Preparing Demo 2 ===")
        if _start_agent(root, VIDEO_2_TARGETS):
            clock = _run_datagen(root, agent=True, history=False, speed=speed)
            print_video_2_clock(clock, speed)
    else:
        print("\n=== Starting the recovery agent ===")
        _start_agent(root)
    _print_env_name(root)


def _finish_workshop(root) -> None:
    """Stop where docs/flight-disruptions/workshop.md begins, adding only the Global API key for Lightning reads.

    Attendees publish the data, build passenger_state, flight_impact, and the recovery agent, and turn on
    Lightning Tables and RTCE in the labs.
    """
    print("\n=== Saving the Lightning and RTCE API key ===")
    creds_file = root / "credentials.env"
    if not setup_rtce.ensure_global_key(creds_file, dotenv_values(str(creds_file))):
        print("⚠ No Global API key yet. Rerun `uv run deploy` to try again.")
    _print_env_name(root)
    print('\n✓ Your workshop environment is ready. Next: "Start the datagen" in docs/flight-disruptions/workshop.md.')


def _finish_pit_decisions(root, with_labs: bool = False) -> bool:
    """Write the Agentic Pit Decisions credential card and seed driver_race_history.

    The card carries core's keys plus the Global API key RTCE queries need, so `uv run f1-race`,
    `f1-pitwall`, and `f1-sql` need no flags.
    """
    from scripts.pit_decisions import card
    from scripts.pit_decisions.labs import create_lab_objects
    from scripts.pit_decisions.seed import ensure_driver_race_history

    print("\n=== Agentic Pit Decisions: credential card and race history ===")
    creds_file = root / "credentials.env"
    creds = dotenv_values(str(creds_file))
    if not setup_rtce.ensure_global_key(creds_file, creds):
        print("⚠ No Global API key yet, so RTCE queries won't work. Rerun `uv run deploy` to try again.")
    creds = dotenv_values(str(creds_file))
    previous = card.card_path(root)
    seconds = dotenv_values(previous).get("F1_SECONDS_PER_LAP") if previous.exists() else None
    fields = card.card_fields(
        run_terraform_output(root / "terraform" / "core" / "terraform.tfstate"),
        creds.get("CONFLUENT_RTCE_API_KEY") or "",
        creds.get("CONFLUENT_RTCE_API_SECRET") or "",
        int(seconds or card.DEFAULT_SECONDS_PER_LAP),
    )
    path = card.write_card(root, fields)
    print(f"✓ Wrote the credential card {path.relative_to(root)}")
    lab_card = {f"F1_{key.upper()}": value for key, value in fields.items()}
    ok = ensure_driver_race_history(lab_card, root)
    if ok and with_labs:
        print("\n=== Building Steps 1 and 3 ===")
        ok = create_lab_objects(lab_card, root)
    print(f"""
✓ Agentic Pit Decisions is ready{"" if ok else " (see the warnings above)"}.
  In the SQL workspace, use catalog {fields["catalog"]} and database {fields["database"]}.
  Then follow docs/agentic-pit-decisions/walkthrough.md.""")
    return ok


def print_video_2_clock(clock, speed: float) -> None:
    def at(minutes: float) -> str:
        return f"{clock + timedelta(minutes=minutes / speed):%H:%M:%S}"

    print(f"""
✓ Ready for Demo 2. The stream started at {at(0)} UTC:
  {at(6)} to {at(16.5)}  RA417's passengers turn HIGH (record 2.1 here)
  {at(26)} to {at(32)}  RA183's passengers turn HIGH
  {at(40)}           Grand Hyatt sells out (record 2.4 from {at(38)})
  {at(52.5)} to {at(54.5)}  RA185's passengers turn HIGH
Run CREATE MODEL, CREATE TOOL, CREATE AGENT, then the AI_RUN_AGENT INSERT on screen.""")


def _start_agent(root, targets=AGENT_TARGETS) -> bool:
    """Create the agent's RTCE connection, then apply only the given Flink statements."""
    creds_file = root / "credentials.env"
    creds = dotenv_values(str(creds_file))
    infra = setup_rtce.core_infra(creds_file)
    key, secret = creds.get("CONFLUENT_RTCE_API_KEY") or "", creds.get("CONFLUENT_RTCE_API_SECRET") or ""
    started = False
    if infra and key and secret and setup_rtce.create_agent_connection(infra, key, secret):
        print(f"✓ Flink connection '{setup_rtce.AGENT_CONNECTION}' reaches RTCE")
        os.environ["TF_VAR_enable_recovery_agent"] = "true"
        started = run_terraform(root / "terraform" / "airline-demo", targets=targets)
    if not started and creds.get(ALWAYS_ON) == "true":
        # The generator's offers follow the scripted 90-minute plan, which doesn't belong in the always-on topics.
        print("⚠ The recovery agent did not start, so no new offers are written. Rerun `uv run deploy --always-on`.")
    elif not started:
        print(
            "⚠ The recovery agent did not start, so RA417, RA183, and RA185 have no offers yet. "
            "Run `uv run airport-datagen --offers generator` to have the generator write them."
        )
    return started


def _wait_for_demo_schemas(root) -> None:
    """Wait until Terraform's four demo schemas are registered, so the first publish finds them."""
    from confluent_kafka.schema_registry import SchemaRegistryClient

    from .terraform import extract_kafka_credentials

    credentials = extract_kafka_credentials("aws", root)
    registry = SchemaRegistryClient(
        {
            "url": credentials["schema_registry_url"],
            "basic.auth.user.info": (
                f"{credentials['schema_registry_api_key']}:{credentials['schema_registry_api_secret']}"
            ),
        }
    )
    subjects = (
        "flight_status-value",
        "passenger_itineraries-value",
        "hotel_inventory-value",
        "flight_telemetry-value",
        "passenger_recommendations-value",
    )
    for attempt in range(30):
        try:
            for subject in subjects:
                registry.get_latest_version(subject)
            break
        except Exception:
            if attempt == 29:
                raise RuntimeError("Demo schemas did not become ready after deployment") from None
            time.sleep(2)


def _run_datagen(root, agent: bool, history: bool = True, speed: float = 1.0, stream: bool = True):
    """Publish history and today's flights, then stream live updates in the background.

    When the recovery agent will run, it writes the agent flights' live offers and the generator skips them.
    Returns the stream start.
    """
    from .airport_datagen import STREAM_MINUTES, _clock, run

    _wait_for_demo_schemas(root)
    start = _clock(None)
    offers = "agent" if agent else "generator"
    run(start, history=history, minutes=0, agent_offers=agent)
    if not stream:
        return start
    log = root / "tmp" / "datagen.log"
    log.parent.mkdir(exist_ok=True)
    with open(log, "a", encoding="utf-8") as out:
        subprocess.Popen(
            [
                os.environ.get("UV") or processes.exe("uv"),  # `uv run` sets UV to its own path
                "run",
                "airport-datagen",
                "--now",
                start.isoformat(),
                "--stream-only",
                "--offers",
                offers,
                "--speed",
                str(speed),
            ],
            cwd=root,
            stdin=subprocess.DEVNULL,
            stdout=out,
            stderr=subprocess.STDOUT,
            **processes.detached(),  # keeps streaming after this terminal closes, on Windows too
        )
    print(
        f"✓ Streaming live flight updates for {STREAM_MINUTES} minutes"
        f"{f' at {speed:g}x' if speed != 1 else ''} in the background "
        f"(log: {log.relative_to(root)}; restart with `uv run airport-datagen`)"
    )
    return start


# ---------------------------------------------------------------------------
# --always-on: the flight board on Lambda and the generator on ECS Fargate (terraform/always-on)
# ---------------------------------------------------------------------------


def _export_aws_credentials(creds: dict) -> None:
    """Without ambient AWS credentials, hand the saved Tableflow ones to the aws CLI, docker login, and Terraform."""
    if _detect_ambient_aws_credentials():
        return
    key = (creds.get("TF_VAR_aws_tableflow_access_key") or "").strip()
    secret = (creds.get("TF_VAR_aws_tableflow_secret_key") or "").strip()
    if not (key and secret):
        return
    os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"] = key, secret
    token = (creds.get("TF_VAR_aws_tableflow_session_token") or "").strip()
    if token:
        os.environ["AWS_SESSION_TOKEN"] = token
    else:
        os.environ.pop("AWS_SESSION_TOKEN", None)


def _preflight_always_on(creds: dict) -> None:
    """Stop before anything is created when the always-on deploy can't finish on this machine or AWS account."""
    missing = [tool for tool in ("docker", "aws") if not shutil.which(tool)]
    if missing:
        sys.exit(f"--always-on needs {' and '.join(missing)} on your PATH to build and push the demo image.")
    if not (creds.get("TF_VAR_aws_tableflow_access_key") or "").strip():
        sys.exit(
            "--always-on needs AWS credentials (TF_VAR_aws_tableflow_access_key in credentials.env): "
            "it runs the demo on AWS and always deploys Tableflow. Rerun `uv run deploy --always-on` and enter them."
        )
    if (
        subprocess.run(
            [processes.exe("docker"), "info"], capture_output=True, text=True, encoding="utf-8", errors="replace"
        ).returncode
        != 0
    ):
        sys.exit("Docker is installed but not running. Start Docker Desktop and rerun.")
    identity = subprocess.run(
        [processes.exe("aws"), "sts", "get-caller-identity", "--output", "json"],
        capture_output=True,
        text=True,
        timeout=60,
        encoding="utf-8",
        errors="replace",
    )
    if identity.returncode != 0:
        sys.exit(f"`aws sts get-caller-identity` failed, so the AWS credentials don't work:\n{identity.stderr.strip()}")
    caller = json.loads(identity.stdout or "{}").get("Arn", "")

    # simulate-principal-policy needs the IAM role behind an assumed-role session (SSO roles have a path).
    principal = caller
    if ":assumed-role/" in caller:
        role = caller.split(":assumed-role/", 1)[1].split("/")[0]
        found = subprocess.run(
            [processes.exe("aws"), "iam", "get-role", "--role-name", role, "--query", "Role.Arn", "--output", "text"],
            capture_output=True,
            text=True,
            timeout=60,
            encoding="utf-8",
            errors="replace",
        )
        principal = found.stdout.strip() if found.returncode == 0 else ""
    simulated = (
        subprocess.run(
            [
                processes.exe("aws"),
                "iam",
                "simulate-principal-policy",
                "--policy-source-arn",
                principal,
                "--action-names",
                *ALWAYS_ON_IAM_ACTIONS,
                *QUICK_IAM_ACTIONS,
                "--output",
                "json",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            encoding="utf-8",
            errors="replace",
        )
        if principal
        else None
    )
    if simulated is None or simulated.returncode != 0:
        print(f"⚠ couldn't check {caller or 'the caller'}'s IAM permissions; continuing")
        return
    results = json.loads(simulated.stdout or "{}").get("EvaluationResults", [])
    refused = [r.get("EvalActionName", "") for r in results if r.get("EvalDecision") != "allowed"]
    denied = [action for action in refused if action not in QUICK_IAM_ACTIONS]
    quick_denied = [action for action in refused if action in QUICK_IAM_ACTIONS]
    if quick_denied:
        os.environ[QUICK_DENIED] = "1"
        print(f"⚠ {caller} can't {', '.join(quick_denied)}, so Amazon Quick is skipped; everything else deploys.")
    if denied:
        sys.exit(
            f"{caller} can't {', '.join(denied)}, which terraform/always-on needs to create the Lambda and "
            "ECS roles. Use AWS credentials with IAM permissions."
        )
    print(f"✓ AWS caller {caller} can create the always-on roles")


def _finish_always_on(root, reset_data: bool = False) -> None:
    """Publish the data once from here, then hand the stream to ECS and the flight board to Lambda.

    History goes out only on the first always-on deploy or with --reset-data: on a rerun it would overwrite the
    agent's offers and the customers' answers for D-30..D-2 with the generator's."""
    from .airport_datagen import SEED, _wall_clock, run_continuous

    creds_file = root / "credentials.env"
    # Checked before anything below applies terraform/always-on (the image push creates its state).
    history = reset_data or not (root / "terraform" / "always-on" / "terraform.tfstate").exists()
    print(f"\n=== Publishing {'history and ' if history else ''}the current state ===")
    _wait_for_demo_schemas(root)
    if reset_data:
        _reset_always_on_data(root)
    now = _wall_clock().replace(microsecond=0)
    run_continuous(SEED, now=now, history=history, until=now)  # publishes and returns; ECS streams from here on
    print("\n=== Enabling Lightning Tables and RTCE ===")
    setup_rtce.main(["--client", "none"])
    print("\n=== Starting the recovery agent ===")
    _start_agent(root)
    infra = setup_rtce.core_infra(creds_file)
    if not infra:
        sys.exit("Could not read terraform/core's outputs. Rerun `uv run deploy`.")
    print("\n=== Compacting the source feeds ===")
    _compact_sources(infra)

    creds = dotenv_values(str(creds_file))
    print("\n=== Preparing Amazon Quick over the Tableflow history ===")
    quick_fallback = _prepare_quick(root, infra, _demo_emails(creds))
    key, secret = creds.get("CONFLUENT_RTCE_API_KEY") or "", creds.get("CONFLUENT_RTCE_API_SECRET") or ""
    if not (key and secret):
        sys.exit("No Global API key for Lightning Tables yet, so the flight board can't read. Rerun `uv run deploy`.")
    os.environ["TF_VAR_rtce_api_key"], os.environ["TF_VAR_rtce_api_secret"] = key, secret
    previous = _always_on_outputs(root).get("image_uri")
    print("\n=== Building and pushing the demo image ===")
    image = _push_image(root, infra["region"])
    os.environ["TF_VAR_image_uri"] = image
    print("\n=== Running the flight board and the generator on AWS ===")
    applied = run_terraform(root / "terraform" / "always-on")
    if not applied and os.environ.get("TF_VAR_quick_principal_arns") != json.dumps(quick_fallback):
        # Quick is optional: never let a Quick error leave the demo users without their role and card.
        print(
            "\n⚠ The always-on apply failed with the new Amazon Quick setup; retrying with the last run's Quick users."
        )
        os.environ["TF_VAR_quick_principal_arns"] = json.dumps(quick_fallback)
        applied = run_terraform(root / "terraform" / "always-on")
    if not applied:
        sys.exit("\nDeployment failed at always-on. Stopping.")
    outputs = _always_on_outputs(root)
    if previous == image:
        # A new image redeploys the generator; a changed secret (rotated key or password) alone doesn't. The flight
        # board needs nothing: a new secret version publishes a new Lambda version and moves its alias.
        _redeploy_generator(outputs, infra["region"])

    print("\n=== Granting the demo users their environment role ===")
    emails = _demo_emails(creds)
    missing = _grant_demo_users(infra["env_id"], emails) if emails else []
    if not emails:
        print(f"⚠ No {DEMO_USER_EMAILS} in credentials.env, so no demo user has a role yet.")
    if missing:
        print(f"⚠ Not in the organization yet (invite them, then rerun): {', '.join(missing)}")
    _write_card(root, outputs, emails)


def _reset_always_on_data(root) -> None:
    """Tombstone every key the scripted runs and the continuous days of the last RETENTION_DAYS could have written."""
    from .airport_datagen import RETENTION_DAYS, SEED, Publisher, _expired_keys, _wall_clock, reset
    from .terraform import extract_kafka_credentials

    print("Writing tombstones for every generated key...")
    now = _wall_clock()
    reset(now, SEED, dry_run=False)
    publisher = Publisher(extract_kafka_credentials("aws", root), False)
    for back in range(-1, RETENTION_DAYS + 1):
        for topic, key in _expired_keys(SEED, now.date() - timedelta(days=back)):
            publisher.publish(topic, key, None)
    publisher.flush()
    print("✓ Tombstoned the continuous days")


def _compact_sources(infra: dict[str, str]) -> None:
    for topic in COMPACTED_TOPICS:
        cmd = [
            processes.exe("confluent"),
            "kafka",
            "topic",
            "update",
            topic,
            "--config",
            "cleanup.policy=compact",
            "--cluster",
            infra["cluster_id"],
            "--environment",
            infra["env_id"],
        ]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60, encoding="utf-8", errors="replace")
        if result.returncode == 0:
            print(f"✓ {topic} is compacted")
        else:
            print(f"⚠ Could not compact {topic}: {result.stderr.strip()}\n  Run it by hand: {' '.join(cmd)}")


def _aws_account_id() -> str:
    identity = subprocess.run(
        [processes.exe("aws"), "sts", "get-caller-identity", "--query", "Account", "--output", "text"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )
    return identity.stdout.strip()


def _quick_principals(account_id: str, emails: list[str]) -> list[str]:
    """The Quick user ARNs whose email is one of the demo users'. Prints the demo users who have no Quick user."""
    listed = subprocess.run(
        [
            processes.exe("aws"),
            "quicksight",
            "list-users",
            "--aws-account-id",
            account_id,
            "--namespace",
            "default",
            "--region",
            QUICK_IDENTITY_REGION,
            "--output",
            "json",
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )
    if listed.returncode != 0:
        print(f"⚠ Couldn't list the Quick users: {listed.stderr.strip()}")
        return []
    by_email = {}
    for user in json.loads(listed.stdout or "{}").get("UserList", []):
        by_email.setdefault((user.get("Email") or "").lower(), user)
    arns = []
    for email in emails:
        user = by_email.get(email.lower())
        if user and user.get("Role", "AUTHOR") in QUICK_OWNER_ROLES:
            arns.append(user["Arn"])
        elif user:
            print(
                f"⚠ {email} is a Quick {user.get('Role')}, and only authors and admins can own the datasets. Skipping."
            )
        else:
            print(
                f"⚠ No Quick user for {email}, so they won't see the Quick datasets. "
                "Register them in Quick, then rerun."
            )
    return arns


def _glue_tables(region: str, database: str) -> set[str]:
    listed = subprocess.run(
        [
            processes.exe("aws"),
            "glue",
            "get-tables",
            "--region",
            region,
            "--database-name",
            database,
            "--output",
            "json",
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )
    if listed.returncode != 0:
        return set()  # the database doesn't exist until Tableflow's first sync
    return {table["Name"] for table in json.loads(listed.stdout or "{}").get("TableList", [])}


def _wait_for_glue_tables(
    region: str, database: str, tables: tuple[str, ...], timeout_s: int = GLUE_WAIT_SECONDS, stop=lambda: False
) -> bool:
    """True once Tableflow has synced every table to Glue; False after timeout_s, or as soon as stop() is true."""
    deadline = time.monotonic() + timeout_s
    while True:
        missing = set(tables) - _glue_tables(region, database)
        if not missing:
            return True
        if time.monotonic() >= deadline or stop():
            return False
        print(f"  Waiting for Tableflow to sync {', '.join(sorted(missing))} to Glue...", flush=True)
        time.sleep(30)


def _tableflow_errors(infra: dict[str, str]) -> dict[str, str]:
    """topic -> error for each FAILED Tableflow topic."""
    listed = subprocess.run(
        [
            processes.exe("confluent"),
            "tableflow",
            "topic",
            "list",
            "--environment",
            infra["env_id"],
            "--cluster",
            infra["cluster_id"],
            "-o",
            "json",
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
    )
    try:
        topics = json.loads(listed.stdout or "[]")
    except json.JSONDecodeError:
        return {}
    return {t["topic_name"]: t.get("error_message", "") for t in topics if t.get("phase") == "FAILED"}


def _prepare_quick(root, infra: dict[str, str], emails: list[str]) -> list[str]:
    """Set TF_VAR_quick_principal_arns for terraform/always-on: the demo users' Quick users, once both Tableflow
    tables are in Glue. Otherwise the users of the last run, so a rerun never deletes a working Quick setup, or "[]"
    on a first run, which skips Quick and lets the rest of the always-on deploy finish. Returns that fallback, which
    the caller applies when the apply with the new users fails."""
    previous = _always_on_outputs(root).get("quick_principal_arns") or []
    os.environ["TF_VAR_quick_principal_arns"] = json.dumps(previous)
    if previous:
        print(
            f"  (Until this finishes, keeping the Quick setup shared with {len(previous)} user(s) from the last run.)"
        )
    if os.environ.get(QUICK_DENIED) == "1":
        print("⚠ Your AWS credentials can't create the Quick resources, so Quick is skipped.")
        return previous
    state = root / "terraform" / "tableflow" / "terraform.tfstate"
    database = (run_terraform_output(state) if state.exists() else {}).get("glue_database", "")
    if not database:
        print("⚠ Tableflow isn't deployed (no AWS credentials for it), so Quick is skipped.")
        return previous
    if not _wait_for_glue_tables(infra["region"], database, QUICK_TABLES, stop=lambda: bool(_tableflow_errors(infra))):
        failed = _tableflow_errors(infra)
        print(f"⚠ Tableflow hasn't synced {' and '.join(QUICK_TABLES)} to Glue yet, so Quick is skipped this run.")
        for topic, error in failed.items():
            print(f"  {topic} failed: {error}")
        if failed:
            replace = " ".join(f"-replace='confluent_tableflow_topic.analytics[\"{topic}\"]'" for topic in failed)
            print(
                "  Recreate them (and the Glue integration), then rerun `uv run deploy --always-on`:\n"
                f"  terraform -chdir=terraform/tableflow apply {replace} "
                "-replace='confluent_catalog_integration.glue[0]'"
            )
        else:
            print("  Rerun `uv run deploy --always-on` in a few minutes.")
        return previous
    principals = _quick_principals(_aws_account_id(), emails)
    if not principals:
        print("⚠ No demo user can own the Quick datasets, so Quick isn't changed this run.")
        return previous
    os.environ["TF_VAR_quick_principal_arns"] = json.dumps(principals)
    print(f"✓ Quick will be shared with {len(principals)} demo user(s)")
    return previous


def _always_on_outputs(root) -> dict:
    """terraform/always-on's outputs, or {} before it's deployed."""
    state = root / "terraform" / "always-on" / "terraform.tfstate"
    if not state.exists():
        return {}
    try:
        return run_terraform_output(state)
    except Exception:
        return {}


def _image_tag(root) -> str:
    """The commit, with -dirty when the worktree has changes the commit doesn't."""
    commit = subprocess.run(
        [processes.exe("git"), "rev-parse", "--short", "HEAD"],
        cwd=root,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if commit.returncode != 0:
        return f"local-{time.strftime('%Y%m%d%H%M%S')}"
    status = subprocess.run(
        [processes.exe("git"), "status", "--porcelain"],
        cwd=root,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    return commit.stdout.strip() + ("-dirty" if status.stdout.strip() else "")


def _ecr_repository_url(always_on) -> str:
    """The repository URL from state: a targeted apply doesn't always refresh outputs."""
    shown = subprocess.run(
        [processes.exe("terraform"), "show", "-json"],
        cwd=always_on,
        capture_output=True,
        text=True,
        check=True,
        encoding="utf-8",
        errors="replace",
    )
    resources = json.loads(shown.stdout or "{}").get("values", {}).get("root_module", {}).get("resources", [])
    for resource in resources:
        if resource.get("address") == "aws_ecr_repository.images":
            return resource["values"]["repository_url"]
    sys.exit("terraform/always-on has no ECR repository after its bootstrap apply.")


def _push_image(root, region: str) -> str:
    """Create the ECR repository, then build and push the image tagged with the commit.

    Returns repository@digest, so a -dirty tag pushed again with new code still changes what both services run."""
    always_on = root / "terraform" / "always-on"
    # Every variable needs a value even for a targeted apply; the repository doesn't read image_uri.
    os.environ.setdefault("TF_VAR_image_uri", "bootstrap")
    if not run_terraform(always_on, targets=("aws_ecr_repository.images",)):
        sys.exit("\nCould not create the ECR repository. Stopping.")
    repository = _ecr_repository_url(always_on)
    image = f"{repository}:{_image_tag(root)}"
    try:
        password = subprocess.run(
            [processes.exe("aws"), "ecr", "get-login-password", "--region", region],
            capture_output=True,
            text=True,
            check=True,
            encoding="utf-8",
            errors="replace",
        ).stdout
        subprocess.run(
            [processes.exe("docker"), "login", "--username", "AWS", "--password-stdin", repository.split("/")[0]],
            input=password,
            capture_output=True,
            text=True,
            check=True,
            encoding="utf-8",
            errors="replace",
        )
        # One plain image manifest: Lambda rejects the manifest list that build attestations would add.
        build = [
            processes.exe("docker"),
            "build",
            "--platform",
            "linux/amd64",
            "--provenance=false",
            "--sbom=false",
            "-t",
            image,
            str(root),
        ]
        subprocess.run(build, check=True)
        subprocess.run([processes.exe("docker"), "push", image], check=True)
        digests = subprocess.run(
            [processes.exe("docker"), "image", "inspect", "--format", "{{json .RepoDigests}}", image],
            capture_output=True,
            text=True,
            check=True,
            encoding="utf-8",
            errors="replace",
        ).stdout
    except subprocess.CalledProcessError as error:
        sys.exit(f"\n✗ `{' '.join(error.cmd[:3])}` failed{f': {error.stderr.strip()}' if error.stderr else ''}")
    pinned = next((d for d in json.loads(digests or "[]") if d.startswith(f"{repository}@")), None)
    if not pinned:
        sys.exit(f"\n✗ `docker push` gave {image} no digest in {repository}.")
    print(f"✓ Pushed {image} ({pinned.split('@', 1)[1]})")
    return pinned


def _redeploy_generator(outputs: dict, region: str) -> None:
    """Restart the generator so it reads the current secret."""
    cmd = [
        processes.exe("aws"),
        "ecs",
        "update-service",
        "--cluster",
        outputs.get("ecs_cluster_name", ""),
        "--service",
        outputs.get("generator_service_name", ""),
        "--force-new-deployment",
        "--region",
        region,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=120, encoding="utf-8", errors="replace")
    if result.returncode == 0:
        print("✓ Restarted the generator with `aws ecs update-service`")
    else:
        print(f"⚠ Could not restart the generator: {result.stderr.strip()}\n  Run it by hand: {' '.join(cmd)}")


def _confluent_rows(*args: str) -> list[dict]:
    result = subprocess.run(
        [processes.exe("confluent"), *args, "-o", "json"],
        capture_output=True,
        text=True,
        timeout=60,
        encoding="utf-8",
        errors="replace",
    )
    if result.returncode != 0:
        return []
    try:
        rows = json.loads(result.stdout or "[]")
    except ValueError:
        return []
    return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []


def _field(row: dict, name: str) -> str:
    """A column from the CLI's JSON, whatever its case (email, Email)."""
    for key, value in row.items():
        if key.lower().replace(" ", "_") == name:
            return str(value or "").strip()
    return ""


def _grant_demo_users(env_id: str, emails: list[str]) -> list[str]:
    """Bind EnvironmentAdmin on the environment for each demo user who lacks it. Returns the emails not found."""
    ids = {}
    for row in _confluent_rows("iam", "user", "list"):
        if _field(row, "email") and _field(row, "id"):
            ids[_field(row, "email").lower()] = _field(row, "id")
    # Invitations not accepted yet: `id` is the invitation (i-...), `user_id` the user it made (u-...).
    for row in _confluent_rows("iam", "user", "invitation", "list"):
        email, user = _field(row, "email").lower(), _field(row, "user_id") or _field(row, "user")
        status = _field(row, "status").lower()
        if email and user and email not in ids and not any(word in status for word in ("declin", "expir")):
            ids[email] = user

    missing = []
    for email in emails:
        user = ids.get(email.lower())
        if not user:
            missing.append(email)
            continue
        principal = f"User:{user}"
        scope = ("--principal", principal, "--environment", env_id)
        bindings = _confluent_rows("iam", "rbac", "role-binding", "list", *scope)
        if any(_field(row, "role") == DEMO_USER_ROLE for row in bindings):
            print(f"✓ {email} already has {DEMO_USER_ROLE}")
            continue
        created = subprocess.run(
            [
                processes.exe("confluent"),
                "iam",
                "rbac",
                "role-binding",
                "create",
                "--principal",
                principal,
                "--role",
                DEMO_USER_ROLE,
                "--environment",
                env_id,
            ],
            capture_output=True,
            text=True,
            timeout=60,
            encoding="utf-8",
            errors="replace",
        )
        if created.returncode == 0:
            print(f"✓ {email} is {DEMO_USER_ROLE} on {env_id}")
        else:
            print(f"⚠ Could not give {email} {DEMO_USER_ROLE}: {created.stderr.strip()}")
    return missing


def _write_card(root, outputs: dict, emails: list[str]):
    """Write and print tmp/always-on-card.env (gitignored): what the presenters need."""
    path = root / ALWAYS_ON_CARD
    path.parent.mkdir(exist_ok=True)
    card = {
        "ALWAYS_ON_APP_URL": outputs.get("app_url", ""),
        "ALWAYS_ON_APP_PASSWORD": outputs.get("app_password", ""),
        "ALWAYS_ON_DEMO_USERS": ",".join(emails),
        "ALWAYS_ON_QUICK_TOPIC": outputs.get("quick_topic_id", ""),
    }
    path.write_text("".join(f"{key}='{value}'\n" for key, value in card.items()), encoding="utf-8")
    path.chmod(0o600)  # it holds the flight board's password
    print(f"\n✓ The always-on demo is running. Card: {ALWAYS_ON_CARD}")
    for key, value in card.items():
        print(f"  {key}={value}")
    print("  The flight board takes any username with this password.")
    return path


def _print_env_name(root) -> None:
    core_state = root / "terraform" / "core" / "terraform.tfstate"
    if not core_state.exists():
        return
    try:
        outputs = run_terraform_output(core_state)
        if "confluent_environment_display_name" in outputs:
            print(f"\nEnvironment name: {outputs['confluent_environment_display_name']}")
        if "confluent_kafka_cluster_display_name" in outputs:
            print(f"Cluster name: {outputs['confluent_kafka_cluster_display_name']}")
    except Exception as e:
        print(f"\n⚠ Could not read Terraform outputs: {e}")


if __name__ == "__main__":
    main()
