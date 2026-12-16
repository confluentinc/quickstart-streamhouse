import pytest

from scripts import processes


@pytest.fixture(autouse=True)
def bare_program_names(request, monkeypatch):
    """Tests compare argv with bare names ("aws", "claude"); a .cmd shim on the test machine must not change them.

    test_processes.py checks the real lookup.
    """
    if request.module.__name__.rsplit(".", 1)[-1] != "test_processes":
        monkeypatch.setattr(processes, "exe", lambda name: name)


@pytest.fixture(autouse=True)
def no_real_cloud_api_keys(monkeypatch):
    """A test that reaches deploy's key step must stub it: a real key would be created in the signed-in account,
    and Confluent allows only 10 per user."""
    from scripts import deploy

    monkeypatch.setattr(
        deploy, "generate_confluent_api_keys", lambda prefix: pytest.fail("a test tried to create a real Cloud API key")
    )


@pytest.fixture(autouse=True)
def no_real_iam_api(monkeypatch):
    """Destroy calls Confluent's IAM API with the saved key; tests get "unreachable" unless they stub it."""
    from scripts import destroy

    monkeypatch.setattr(destroy, "_iam_api_key", lambda method, key, secret: (None, {}))


@pytest.fixture(autouse=True)
def no_assigned_environment(request, monkeypatch):
    """Interactive deploy asks the CLI for a workshop login's one environment; tests get none unless they test it."""
    if request.module.__name__.rsplit(".", 1)[-1] != "test_workshop_logins":
        from scripts import existing_env

        monkeypatch.setattr(existing_env, "assigned_environment", lambda: "")
