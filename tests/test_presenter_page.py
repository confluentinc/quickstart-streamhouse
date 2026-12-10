"""The flight board's /presenter page: the RTCE setup for presenters, from the deployment's own settings."""

import base64

from fastapi.testclient import TestClient

from scripts import airport_app
from scripts.airport_app import Deployment

SETTINGS = {
    "STREAMHOUSE_ENVIRONMENT_ID": "env-abc",
    "STREAMHOUSE_CLUSTER_ID": "lkc-xyz",
    "STREAMHOUSE_REGION": "us-east-1",
    "STREAMHOUSE_ORGANIZATION_ID": "org-1",
    "CONFLUENT_RTCE_API_KEY": "KEY",
    "CONFLUENT_RTCE_API_SECRET": "SECRET",
}


def _board(monkeypatch, password="s3cret", **overrides):
    for name, value in {**SETTINGS, **overrides}.items():
        monkeypatch.setenv(name, value)
    if password:
        monkeypatch.setenv("APP_PASSWORD", password)
    else:
        monkeypatch.delenv("APP_PASSWORD", raising=False)
    monkeypatch.setattr(airport_app, "deployment", Deployment())
    return TestClient(airport_app.app, base_url="https://testserver")


def test_presenter_page_shows_this_deployments_values(monkeypatch):
    page = _board(monkeypatch).get("/presenter", auth=("demo", "s3cret"))
    assert page.status_code == 200 and page.headers["cache-control"] == "no-store"
    token = base64.b64encode(b"KEY:SECRET").decode()
    assert "{{" not in page.text
    assert f"Authorization: Basic {token}" in page.text
    assert "/organizations/org-1/environments/env-abc/kafka-clusters/lkc-xyz" in page.text
    assert "https://sql.us-east-1.aws.confluent.cloud/query/v1alpha1" in page.text
    assert "confluent.cloud/environments/env-abc" in page.text


def test_presenter_page_needs_the_password(monkeypatch):
    client = _board(monkeypatch)
    signed_out = client.get("/presenter", headers={"Accept": "text/html"})
    assert 'action="/login"' in signed_out.text and "SECRET" not in signed_out.text
    assert 'name="next" value="/presenter"' in signed_out.text
    assert client.head("/presenter").status_code == 401
    assert client.head("/presenter", auth=("demo", "s3cret")).status_code == 200  # the board's link checks this


def test_sign_in_returns_to_the_presenter_page_but_never_off_site(monkeypatch):
    client = _board(monkeypatch)
    back = client.post("/login", data={"password": "s3cret", "next": "/presenter"}, follow_redirects=False)
    assert back.headers["location"] == "/presenter"
    elsewhere = client.post(
        "/login", data={"password": "s3cret", "next": "https://evil.example"}, follow_redirects=False
    )
    assert elsewhere.headers["location"] == "/"


def test_a_board_without_a_password_has_no_presenter_page(monkeypatch):
    client = _board(monkeypatch, password=None)
    assert client.get("/presenter").status_code == 404
    assert client.head("/presenter").status_code == 404  # so a local board hides the link


def test_values_are_escaped(monkeypatch):
    page = _board(monkeypatch, STREAMHOUSE_ENVIRONMENT_ID="env-<b>x</b>").get("/presenter", auth=("demo", "s3cret"))
    assert "<b>x</b>" not in page.text and "env-&lt;b&gt;x&lt;/b&gt;" in page.text
