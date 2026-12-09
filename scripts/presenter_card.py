"""Print the presenter card for the always-on demo: what a presenter pastes into a terminal on their own laptop.

The steps that use it are in docs/flight-disruptions/presenter-guide.md. It holds the flight board's password and
the read-only RTCE key, so the operator sends it only by direct message.

Usage:
    uv run presenter-card
"""

from __future__ import annotations

import base64
import sys
from pathlib import Path

from dotenv import dotenv_values

from scripts import setup_rtce
from scripts.deploy import ALWAYS_ON_CARD

ROOT = Path(__file__).resolve().parent.parent


def card_values(root: Path = ROOT) -> dict[str, str]:
    """The card's values, from the always-on card and terraform/core's outputs. Exits naming what's missing."""
    card_file = root / ALWAYS_ON_CARD
    if not card_file.exists():
        sys.exit(f"No {ALWAYS_ON_CARD}: deploy the always-on demo first (uv run deploy --always-on).")
    card = dotenv_values(card_file)
    outputs = setup_rtce._read_core_tf_outputs(root / "credentials.env")
    infra = setup_rtce.core_infra(root / "credentials.env")
    key = str(outputs.get("rtce_global_api_key") or "").strip()
    secret = str(outputs.get("rtce_global_api_secret") or "").strip()
    if not (infra and key and secret):
        sys.exit("terraform/core has no environment or RTCE key: rerun uv run deploy --always-on.")
    return {
        "APP_URL": card.get("ALWAYS_ON_APP_URL") or "",
        "APP_PASSWORD": card.get("ALWAYS_ON_APP_PASSWORD") or "",
        "ENV_ID": infra["env_id"],
        "CLUSTER_ID": infra["cluster_id"],
        "MCP_URL": setup_rtce._mcp_url(infra),
        "TOKEN": base64.b64encode(f"{key}:{secret}".encode()).decode(),
    }


def render(values: dict[str, str]) -> str:
    """The card in both shells' syntax. Values are URLs, IDs, and base64, so single quotes need no escaping."""
    bash = "\n".join(f"export {name}='{value}'" for name, value in values.items())
    powershell = "\n".join(f"$env:{name} = '{value}'" for name, value in values.items())
    return f"# macOS / Linux\n{bash}\n\n# Windows PowerShell\n{powershell}\n"


def main() -> None:
    print(render(card_values()))
    print("Send this by direct message only: it holds the flight board password and the RTCE key.")


if __name__ == "__main__":
    main()
