#!/usr/bin/env python3
"""
Destroy the Streamhouse labs from Confluent Cloud.
Uses credentials from credentials.env for destruction via Terraform.

    uv run destroy                             # both labs and the shared core environment
    uv run destroy --lab agentic-pit-decisions # one lab's objects; core and the other lab stay

An always-on deployment (terraform/always-on) goes first, since its services read core's cluster.
"""

import argparse
import base64
import http.client
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from dotenv import dotenv_values, set_key, unset_key

from scripts import existing_env, processes

from .credentials import load_or_create_credentials_file
from .deploy import (
    ALWAYS_ON,
    ALWAYS_ON_CARD,
    CONTINUOUS,
    DEPLOY_LABS,
    FLIGHT_DISRUPTIONS,
    LABS,
    WORKSHOP,
)
from .local_port import stop_dashboard
from .login_checks import ensure_confluent_login
from .setup_rtce import unregister_rtce_server
from .terraform import get_project_root, run_terraform_output
from .terraform_runner import run_terraform_destroy


def cleanup_terraform_artifacts(env_path: Path) -> None:
    """
    Remove all terraform artifacts from a directory after successful destroy.

    Removes:
    - *.tfstate* files
    - *.tfvars* files
    - .terraform/ directory
    - .terraform.lock.hcl file
    - FLINK_SQL_COMMANDS.md (auto-generated summary)
    - mcp_commands.txt (legacy file)

    Does NOT remove credentials.env (which is in project root, not env directories);
    main() asks about that separately.

    Args:
        env_path: Path to terraform environment directory
    """
    try:
        # Remove all .tfstate files (including backups)
        for tfstate_file in env_path.glob("*.tfstate*"):
            tfstate_file.unlink()

        # Remove all .tfvars files (including backups)
        for tfvars_file in env_path.glob("*.tfvars*"):
            tfvars_file.unlink()

        # Remove .terraform directory
        terraform_dir = env_path / ".terraform"
        if terraform_dir.exists():
            shutil.rmtree(terraform_dir)

        # Remove .terraform.lock.hcl file
        lock_file = env_path / ".terraform.lock.hcl"
        if lock_file.exists():
            lock_file.unlink()

        # Remove auto-generated Flink SQL summary file
        flink_sql_summary = env_path / "FLINK_SQL_COMMANDS.md"
        if flink_sql_summary.exists():
            flink_sql_summary.unlink()

        # Remove legacy mcp_commands.txt file
        mcp_commands = env_path / "mcp_commands.txt"
        if mcp_commands.exists():
            mcp_commands.unlink()

    except Exception:
        # Silently continue if cleanup fails - destroy was successful
        pass


# Confluent can keep listing a Tableflow topic as a user of the provider
# integration after Tableflow is gone, sometimes for good, so deleting it returns
# 409 "integration is being used in some confluent resource". The catalog tags
# 409 the same way while a topic still carries them. Deleting the environment
# removes both regardless, so when only these are left in tableflow's state,
# drop them from state and let core's destroy take them.
TABLEFLOW_PROVIDER_INTEGRATION = "confluent_provider_integration.tableflow[0]"
CATALOG_TAG_PREFIX = "confluent_tag.demo["


def release_provider_integration(env_path: Path) -> bool:
    """Drop the provider integration and catalog tags from state if nothing else is left."""
    listed = subprocess.run(
        [processes.exe("terraform"), "state", "list"],
        cwd=env_path,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if listed.returncode != 0:
        return False
    managed = [r for r in listed.stdout.split() if not r.startswith("data.")]
    if not managed or not all(r == TABLEFLOW_PROVIDER_INTEGRATION or r.startswith(CATALOG_TAG_PREFIX) for r in managed):
        return False

    removed = subprocess.run([processes.exe("terraform"), "state", "rm", *managed], cwd=env_path)
    if removed.returncode != 0:
        return False
    print(
        "  ⚠ Confluent still lists the Tableflow provider integration or catalog tags as in use; "
        "core's destroy deletes them with the environment"
    )
    return True


# When core's environment was deleted outside Terraform (in the Console, or by an org
# cleanup), everything inside it went with it, including the Kafka API key the ACLs
# authenticate with, so refreshing them fails with 401 before destroy deletes anything.
# The service accounts belong to the organization and outlive the environment, so they
# stay in state for destroy to delete.
KEPT_AFTER_ENVIRONMENT = ("confluent_service_account.", "random_id.")


def _created_environment_id(env_path: Path) -> str:
    """The ID of the environment core created (not one the user brought), from its state file, else ""."""
    try:
        state = json.loads((env_path / "terraform.tfstate").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return ""
    for resource in state.get("resources", []):
        if resource.get("mode") == "managed" and resource.get("type") == "confluent_environment":
            for instance in resource.get("instances", []):
                if env_id := instance.get("attributes", {}).get("id"):
                    return env_id
    return ""


def release_deleted_environment(env_path: Path) -> bool:
    """Drop core's environment-scoped resources from state when Confluent says the environment is gone.

    Only a "not found" answer counts: any other failure (network, permissions) leaves state alone,
    so a live environment is never forgotten while it keeps running.
    """
    env_id = _created_environment_id(env_path)
    if not env_id:
        return False
    described = subprocess.run(
        [processes.exe("confluent"), "environment", "describe", env_id, "-o", "json"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if described.returncode == 0 or "not found" not in (described.stderr + described.stdout).lower():
        return False

    listed = subprocess.run(
        [processes.exe("terraform"), "state", "list"],
        cwd=env_path,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if listed.returncode != 0:
        return False
    gone = [r for r in listed.stdout.split() if not r.startswith(("data.", *KEPT_AFTER_ENVIRONMENT))]
    if not gone:
        return False

    print(f"  ⚠ Environment {env_id} was already deleted, and everything in it with it; destroying what's left")
    removed = subprocess.run([processes.exe("terraform"), "state", "rm", *gone], cwd=env_path)
    return removed.returncode == 0


def _cleanup_mcp(root: Path) -> None:
    """Remove MCP server config and registration if MCP was installed."""
    mcp_env = root / "terraform" / "core" / "confluent-mcp.env"
    node_modules = root / "node_modules" / "@confluentinc" / "mcp-confluent"

    if not mcp_env.exists() and not node_modules.exists():
        return

    try:
        if mcp_env.exists():
            mcp_env.unlink()

        subprocess.run(
            [processes.exe("claude"), "mcp", "remove", "confluent-cloud-mcp-server", "-s", "local"],
            capture_output=True,
        )

        # Removes the entire node_modules/ tree — assumes @confluentinc/mcp-confluent
        # is the only npm package installed in this project root.
        node_modules_root = root / "node_modules"
        if node_modules_root.exists():
            shutil.rmtree(node_modules_root)

        package_lock = root / "package-lock.json"
        if package_lock.exists():
            package_lock.unlink()

        print("✓ Removed MCP server config and registration")
    except Exception as e:
        print(f"⚠ MCP cleanup failed: {e}")


def _envs_to_destroy(lab: str | None, root: Path | None = None) -> list[str]:
    """Terraform roots in reverse dependency order: always-on (when deployed), tableflow, every lab, then core.

    A root with no state (never deployed) is skipped by the destroy loop."""
    always_on = ["always-on"] if root and (root / "terraform" / "always-on" / "terraform.tfstate").exists() else []
    if lab:
        return [*always_on, "tableflow", LABS[lab][1]] if lab == FLIGHT_DISRUPTIONS else [LABS[lab][1]]
    return [*always_on, "tableflow", "agentic-pit-decisions", "airline-demo", "core"]


def _prepare_always_on_destroy(creds: dict) -> None:
    """terraform/always-on's variables need values even to destroy. Its AWS provider uses the AWS CLI identity."""
    os.environ.setdefault("TF_VAR_image_uri", "destroy")
    os.environ.setdefault("TF_VAR_rtce_api_key", creds.get("CONFLUENT_RTCE_API_KEY") or "destroy")
    os.environ.setdefault("TF_VAR_rtce_api_secret", creds.get("CONFLUENT_RTCE_API_SECRET") or "destroy")


def _cleanup_pit_decisions(root: Path) -> None:
    """Delete the Agentic Pit Decisions credential card and seed marker, which point at a gone environment."""
    from .pit_decisions.card import delete_card
    from .pit_decisions.seed import SEED_MARKER

    delete_card(root)
    (root / SEED_MARKER).unlink(missing_ok=True)


def _kept_environment(root: Path) -> str:
    """The environment ID when core was deployed into an existing environment (destroy keeps it), else ""."""
    state = root / "terraform" / "core" / "terraform.tfstate"
    if not state.exists():
        return ""
    try:
        outputs = run_terraform_output(state)
    except Exception:
        return ""
    return (outputs.get("confluent_environment_id") or "") if outputs.get("existing_environment") else ""


def _user_for_core(creds: dict) -> str:
    """Core's variables require the user's ID in an existing environment, even to destroy.

    Sets TF_VAR_user_id and returns the ID; returns "" when no existing environment is saved or the lookup fails.
    """
    env_id = (creds.get(existing_env.ENV_KEY) or "").strip()
    if not env_id:
        return ""
    user_id = existing_env.current_user_id(env_id)
    if user_id:
        os.environ["TF_VAR_user_id"] = user_id
    return user_id


def _ensure_user_for_core(creds: dict, root: Path, envs_to_destroy: list[str]) -> None:
    """Exit before any Terraform runs when core's destroy would fail for want of the user's ID."""
    env_id = (creds.get(existing_env.ENV_KEY) or "").strip()
    if not env_id or _user_for_core(creds):
        return
    if "core" in envs_to_destroy and (root / "terraform" / "core" / "terraform.tfstate").exists():
        email = existing_env.signed_in_email() if creds.get("CONFLUENT_DEPLOYED_AS") else ""
        org = existing_env.signed_in_org_id() if creds.get("CONFLUENT_DEPLOYED_ORG") else ""
        if why := existing_env.account_mismatch(creds, email, org):
            sys.exit(f"{why}, then rerun `uv run destroy`.")
        sys.exit(
            f"Couldn't find your Confluent user ID for {env_id}; run `confluent login` "
            "(as the user with EnvironmentAdmin on it) and retry."
        )
    print("⚠ Couldn't find your Confluent user ID; a later destroy of core needs it (`confluent login`).")


def _settings_to_forget(testing: bool) -> tuple[str, ...]:
    """The deployment's settings a full destroy clears from credentials.env.

    A person's saved environment goes too, so their next deploy asks again; a bot (--testing) keeps it, since it
    can't be asked and would otherwise create a new environment.
    """
    keep_environment = (existing_env.ENV_KEY,) if not testing else ()
    return (
        WORKSHOP,
        DEPLOY_LABS,
        ALWAYS_ON,
        CONTINUOUS,
        "CONFLUENT_RTCE_API_KEY",
        "CONFLUENT_RTCE_API_SECRET",
        "CONFLUENT_DEPLOYED_AS",
        "CONFLUENT_DEPLOYED_ORG",
        *keep_environment,
    )


API_KEY, API_SECRET = "TF_VAR_confluent_cloud_api_key", "TF_VAR_confluent_cloud_api_secret"


IAM_API_KEYS = "https://api.confluent.cloud/iam/v2/api-keys/"


def _iam_api_key(method: str, key: str, secret: str) -> tuple[int | None, dict]:
    """Call Confluent's IAM API on this key, authenticated as the key itself. (status, body); None if unreachable."""
    request = urllib.request.Request(
        IAM_API_KEYS + urllib.parse.quote(key),
        method=method,
        headers={"Authorization": "Basic " + base64.b64encode(f"{key}:{secret}".encode()).decode()},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            body = response.read()
            return response.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        return exc.code, {}
    except (OSError, ValueError, http.client.HTTPException):  # HTTPException: e.g. a proxy cutting the reply short
        return None, {}


def _edit_env(creds_file: Path, changes: dict) -> bool:
    """Set (a value) or remove (None) keys in credentials.env, retrying a file another program holds open.

    Windows: OneDrive or antivirus can lock credentials.env for a moment. If it stays locked, say which lines
    to change by hand instead of ending destroy with a traceback.
    """
    for attempt in range(3):
        try:
            present = dotenv_values(str(creds_file)) if creds_file.exists() else {}
            for name, value in changes.items():
                if value is None:
                    if name in present:  # a retry skips what's already gone (dotenv would warn about it)
                        unset_key(str(creds_file), name)
                else:
                    set_key(str(creds_file), name, value)
            return True
        except OSError:
            time.sleep(0.5 * (attempt + 1))
    print(
        f"⚠ credentials.env is busy (another program has it open). Update or remove these lines: {', '.join(changes)}"
    )
    return False


def _forget_deploy_key(creds_file: Path, message: str = "✓ Deleted the deploy API key") -> None:
    print(message)
    _edit_env(creds_file, {API_KEY: None, API_SECRET: None})


def _delete_deploy_key(creds_file: Path) -> None:
    """Delete the Cloud API key deploy created, once Terraform is done with it: Confluent allows 10 per user, and
    every new folder makes one. A key the user typed in is kept.

    The key deletes itself through Confluent's API: it carries its owner's rights, so it doesn't matter which
    account or organization the CLI is signed in to. If the API can't (unreachable, or the key is rejected), the
    signed-in CLI tries, and says how to delete it by hand if it can't either.
    """
    saved = dotenv_values(str(creds_file)) if creds_file.exists() else {}
    key = (saved.get(API_KEY) or "").strip()
    secret = (saved.get(API_SECRET) or "").strip()
    if not key:
        return
    status, body = _iam_api_key("GET", key, secret) if secret else (None, {})
    if status == 200:
        if not str((body.get("spec") or {}).get("description", "")).endswith(" deploy key"):
            return
        if _iam_api_key("DELETE", key, secret)[0] in (200, 202, 204):
            _forget_deploy_key(creds_file)
            return
    _delete_deploy_key_with_cli(creds_file, saved, key, rejected=status == 401)


def _delete_deploy_key_with_cli(creds_file: Path, saved: dict, key: str, rejected: bool = False) -> None:
    """The fallback: delete the deploy key as the signed-in CLI user, which must own it.

    rejected: Confluent's API refused the key itself (401).
    """
    described = existing_env._cli_json("api-key", "describe", key)
    if isinstance(described, list):
        described = described[0] if described else None
    email, org = existing_env.signed_in_email(), existing_env.signed_in_org_id()
    owner_known = (saved.get("CONFLUENT_DEPLOYED_AS") or "").strip() and (
        saved.get("CONFLUENT_DEPLOYED_ORG") or ""
    ).strip()
    # Only a confirmed match counts: an unknown email or org (a failed CLI call) isn't proof.
    owner_signed_in = bool(owner_known and email and org) and not existing_env.account_mismatch(saved, email, org)
    if not isinstance(described, dict) and rejected and owner_signed_in:
        # The key refused itself and its owner can't see it: it was deleted already. Forget it, don't warn.
        _forget_deploy_key(creds_file, "✓ The deploy API key was already deleted")
        return
    if not isinstance(described, dict):  # another account or organization signed in, or the CLI failed
        owner = (saved.get("CONFLUENT_DEPLOYED_AS") or "").strip() or "the account that deployed"
        org = (saved.get("CONFLUENT_DEPLOYED_ORG") or "").strip()
        where = f"{owner} in organization {org} (`confluent organization use {org}`)" if org else owner
        print(
            f"⚠ Couldn't check the deploy API key {key}. If it's still there, delete it with "
            f"`confluent api-key delete {key}` while signed in to {where}."
        )
        return
    if not str(described.get("description", "")).endswith(" deploy key"):
        return
    result = subprocess.run(
        [processes.exe("confluent"), "api-key", "delete", key, "--force"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if result.returncode != 0:
        print(f"⚠ Couldn't delete the deploy API key {key}. Delete it with `confluent api-key delete {key}`.")
        return
    _forget_deploy_key(creds_file)


def _forget_lab(creds_file: Path, lab: str, testing: bool = False) -> None:
    """After a lab-only destroy, drop it from DEPLOY_LABS, and the airline lab's workshop setting with it.

    Bots (--testing) keep both, so their next `deploy --testing` rebuilds what it did before.
    """
    if testing or not creds_file.exists():
        return
    saved = dotenv_values(str(creds_file))
    labs = [name for name in (saved.get(DEPLOY_LABS) or "").split(",") if name and name != lab]
    changes = {DEPLOY_LABS: ",".join(labs)} if labs else {DEPLOY_LABS: None} if saved.get(DEPLOY_LABS) else {}
    if lab == "flight-disruptions" and saved.get(WORKSHOP):
        changes[WORKSHOP] = None
    if changes:
        _edit_env(creds_file, changes)


def main():
    """Main entry point for destroy."""
    # Parse command-line arguments
    parser = argparse.ArgumentParser(description="Destroy the Streamhouse lab resources")
    parser.add_argument(
        "--lab",
        choices=tuple(LABS),
        help="Destroy only this lab's Terraform root, keeping core and the other lab",
    )
    parser.add_argument(
        "--testing",
        action="store_true",
        help="Non-interactive mode: load from credentials.env, skip all prompts (for CI test runs)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force-clean local state files even if terraform destroy fails (use when resources are already gone)",
    )
    args = parser.parse_args()

    print("=== Streamhouse Labs — Destroy ===\n")
    if args.testing:
        print("Running in TESTING mode (non-interactive)\n")

    root = get_project_root()
    print(f"Project root: {root}")

    # TESTING MODE: Load from credentials.env and skip prompts
    if args.testing:
        creds_file = root / "credentials.env"
        if not creds_file.exists():
            print("Error: credentials.env not found.")
            sys.exit(1)

        creds = dotenv_values(str(creds_file))
        envs_to_destroy = _envs_to_destroy(args.lab, root)

        for key, value in creds.items():
            if value:
                os.environ[key] = value
        if creds.get(existing_env.ENV_KEY):
            ensure_confluent_login(creds)  # the user's ID comes from the CLI
        _ensure_user_for_core(creds, root, envs_to_destroy)

        print("✓ Destroying all resources")
        print(f"  Environments: {', '.join(envs_to_destroy)}")
        print()

    # INTERACTIVE MODE: Original flow
    else:
        # Step 0: Ensure Confluent CLI login
        env_creds = dotenv_values(str(root / "credentials.env"))
        ensure_confluent_login(env_creds, root / "credentials.env", interactive=True)
        print("✓ Confluent CLI logged in")

        envs_to_destroy = _envs_to_destroy(args.lab, root)
        print(f"✓ Will destroy: {', '.join(envs_to_destroy)}")

        # Load credentials file
        creds_file, creds = load_or_create_credentials_file(root)

        # Step 3: Load credentials into environment
        for key, value in creds.items():
            if value:
                os.environ[key] = value
        _ensure_user_for_core(creds, root, envs_to_destroy)

        # Step 4: Show summary and confirm
        print("\n--- Destroy Summary ---")
        print(f"Destroying: {', '.join(envs_to_destroy)}")
        kept = _kept_environment(root) if "core" in envs_to_destroy else ""
        if kept:
            print(f"\nYour environment {kept} is kept; the cluster, compute pool and keys are deleted.")
        else:
            print(f"\n⚠️  WARNING: This will permanently destroy {', '.join(envs_to_destroy)}!")

        confirm = input("\nAre you sure you want to proceed? (y/n): ").strip().lower()
        if confirm != "y":
            print("Destroy cancelled.")
            sys.exit(0)

    if "always-on" in envs_to_destroy:
        _prepare_always_on_destroy(creds)

    if "airline-demo" in envs_to_destroy:
        from .airport_datagen import stop_previous_stream

        stop_previous_stream(root)  # the live stream would keep writing to topics destroy is about to delete
        stop_dashboard(root, "airport-app")

    if "agentic-pit-decisions" in envs_to_destroy:
        stop_dashboard(root, "f1-pitwall")

    # Step 5: Destroy environments
    print("\n=== Starting Destroy ===")
    for env in envs_to_destroy:
        env_path = root / "terraform" / env
        if not env_path.exists():
            print(f"⊘ Skipping {env}: directory does not exist")
            continue

        # Check if terraform state exists (indicates it was deployed)
        state_file = env_path / "terraform.tfstate"
        if not state_file.exists():
            print(f"⊘ Skipping {env}: no terraform state found (never deployed)")
            continue

        print(f"\n→ Destroying {env}...")
        if env == "core":
            release_deleted_environment(env_path)
        destroyed = run_terraform_destroy(env_path)
        if destroyed and env == "agentic-pit-decisions":
            _cleanup_pit_decisions(root)
        if destroyed and env == "always-on":
            (root / ALWAYS_ON_CARD).unlink(missing_ok=True)
        if not destroyed and env == "tableflow" and release_provider_integration(env_path):
            destroyed = run_terraform_destroy(env_path)

        if destroyed:
            cleanup_terraform_artifacts(env_path)
        elif args.force:
            print(f"  ⚠ Destroy failed but --force set: cleaning local state for {env}")
            cleanup_terraform_artifacts(env_path)
        else:
            # Destroying core after a failed lab destroy deletes the environment
            # underneath the lab's state, so the next deploy fails with 401s.
            print(
                f"\n✗ Destroy failed at {env}. Stopping so later environments keep their state. "
                "Fix the error and rerun, or use --force to clean local state anyway."
            )
            sys.exit(1)

    if args.lab:
        _forget_lab(root / "credentials.env", args.lab, args.testing)
        print("\n✓ Destroy process completed! Core and any other lab are still deployed.")
        return

    _cleanup_mcp(root)
    unregister_rtce_server()
    print("✓ Removed the RTCE MCP server registration")
    _cleanup_pit_decisions(root)

    # With nothing deployed, the next deploy can be either kind again and asks which lab.
    creds_file = root / "credentials.env"
    saved = dotenv_values(str(creds_file)) if creds_file.exists() else {}
    if not args.testing:  # before the settings go: its warning names CONFLUENT_DEPLOYED_AS
        _delete_deploy_key(creds_file)
    # Core's destroy deleted the RTCE Global key, so the saved copy points at nothing.
    forget = {key: None for key in _settings_to_forget(args.testing) if saved.get(key)}
    if forget:
        _edit_env(creds_file, forget)

    print("\n✓ Destroy process completed!")

    # Asked last so a failed destroy never costs the user the keys they need to rerun it.
    if not args.testing and creds_file.exists():
        answer = input("\nAlso sign out of Confluent Cloud and delete credentials.env? (y/N): ").strip().lower()
        if answer == "y":
            creds_file.unlink()
            _sign_out()
            print("✓ Signed out and deleted credentials.env")
        else:
            print("Kept credentials.env")


def _sign_out() -> None:
    """Sign the Confluent CLI out, so a shared workshop machine keeps no one's login."""
    try:
        subprocess.run(
            [processes.exe("confluent"), "logout"],
            capture_output=True,
            stdin=subprocess.DEVNULL,
            encoding="utf-8",
            errors="replace",
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired):
        pass


if __name__ == "__main__":
    main()
