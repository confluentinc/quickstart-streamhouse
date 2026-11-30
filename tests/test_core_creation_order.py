"""A login that can't create environments must fail before core creates anything it can't delete.

Without the wait, Terraform created both service accounts alongside the environment; the environment
failed with 403 and an EnvironmentAdmin couldn't delete the service accounts (403 again).
"""

import re
from pathlib import Path

MAIN = Path(__file__).resolve().parents[1] / "terraform" / "core" / "main.tf"


def _block(kind: str, name: str) -> str:
    text = MAIN.read_text(encoding="utf-8")
    return re.search(rf'^resource "{kind}" "{name}" \{{(.*?)^\}}', text, re.S | re.M).group(1)


def test_service_accounts_wait_for_the_environment():
    for name in ("app-manager", "rtce-reader"):
        body = _block("confluent_service_account", name)
        assert re.search(r"depends_on\s*=\s*\[\s*confluent_environment\.staging\s*\]", body), name
