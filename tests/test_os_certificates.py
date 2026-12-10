"""Every entry point verifies HTTPS with the OS certificate store, so corporate TLS-inspecting proxies work."""

import subprocess
import sys
from pathlib import Path

import tomllib

ROOT = Path(__file__).resolve().parents[1]


def _python(code: str) -> subprocess.CompletedProcess:
    """Run code in a fresh interpreter (this one already imported scripts), from the repo root."""
    return subprocess.run(
        [sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace"
    )


def test_truststore_is_a_dependency():
    deps = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["dependencies"]
    assert any(d.replace(" ", "").startswith("truststore") for d in deps)


def test_every_entry_point_uses_the_os_certificate_store():
    scripts = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["scripts"]
    modules = sorted({target.split(":")[0] for target in scripts.values()})
    assert "scripts.setup_rtce" in modules and "scripts.airport_app" in modules
    for module in modules:
        result = _python(f"import {module}, ssl, truststore; print(ssl.SSLContext is truststore.SSLContext)")
        assert result.returncode == 0, f"{module}: {result.stderr[-2000:]}"
        assert result.stdout.strip().splitlines()[-1] == "True", module


def test_requests_and_httpx_get_os_store_contexts():
    result = _python(
        "import scripts, truststore, requests, httpx, urllib3.util.ssl_ as u\n"
        "print(isinstance(u.create_urllib3_context(), truststore.SSLContext))\n"
        "print(isinstance(httpx.create_ssl_context(), truststore.SSLContext))\n"
    )
    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.split() == ["True", "True"]


def test_a_broken_truststore_does_not_stop_the_tools():
    result = _python(
        "import sys; sys.modules['truststore'] = None\n"  # makes `import truststore` raise ImportError
        "import scripts, ssl; print(ssl.SSLContext.__module__)"
    )
    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.strip() == "ssl"
