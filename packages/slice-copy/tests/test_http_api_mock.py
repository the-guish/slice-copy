import json
import urllib.request

import pytest

from tests.utils.http_api_mock import HttpApiMock

TOKEN = "test-secret"
PORT = 18765


@pytest.fixture
def mock_server():
    server = HttpApiMock(secret_token=TOKEN, port=PORT)
    yield server
    server.stop()


def _headers():
    return {"Authorization": f"Bearer {TOKEN}", "Content-Type": "application/json"}


def post(path: str, body: dict) -> int:
    data = json.dumps(body).encode()
    req = urllib.request.Request(
        f"http://localhost:{PORT}/{path}",
        data=data,
        headers=_headers(),
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        return resp.status


def get(path: str) -> dict:
    req = urllib.request.Request(
        f"http://localhost:{PORT}/{path}",
        headers=_headers(),
        method="GET",
    )
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read())


def test_post_stores_and_get_retrieves(mock_server):
    body = {"title": "Fix bug", "priority": "high"}

    status = post("tickets/1", body)
    assert status == 201
    assert mock_server.data == {"tickets": {"1": body}}

    retrieved = get("tickets/1")
    assert retrieved == body
