"""Print what a presenter needs for the always-on demo: the flight board's address, its Presenter setup page, and the
password. The setup page (/presenter) shows the RTCE key and the commands, from the deployment's own settings.

The steps are in docs/flight-disruptions/presenter-guide.md. The password opens the board and the key, so the operator
sends this only by direct message.

Usage:
    uv run presenter-card
"""

from __future__ import annotations

import sys
from pathlib import Path

from dotenv import dotenv_values

from scripts.deploy import ALWAYS_ON_CARD

ROOT = Path(__file__).resolve().parent.parent


def card_values(root: Path = ROOT) -> dict[str, str]:
    """The board's address, setup page, and password, from the always-on card. Exits when there's no always-on demo."""
    card_file = root / ALWAYS_ON_CARD
    card = dotenv_values(card_file) if card_file.exists() else {}
    url = (card.get("ALWAYS_ON_APP_URL") or "").rstrip("/")
    password = card.get("ALWAYS_ON_APP_PASSWORD") or ""
    if not (url and password):
        sys.exit(f"No flight board in {ALWAYS_ON_CARD}: deploy the always-on demo first (uv run deploy --always-on).")
    return {"Flight board": url, "Presenter setup": f"{url}/presenter", "Password": password}


def render(values: dict[str, str]) -> str:
    width = max(len(name) for name in values)
    return "\n".join(f"{name.ljust(width)}  {value}" for name, value in values.items()) + "\n"


def main() -> None:
    print(render(card_values()))
    print("Send this to each presenter by direct message; sign in with any username and the password.")


if __name__ == "__main__":
    main()
