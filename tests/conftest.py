from __future__ import annotations

import json


class FakeResponse:
    def __init__(
        self,
        text: str = "",
        json_body: dict | None = None,
        status_code: int = 200,
        headers: dict | None = None,
    ):
        self.text = text
        self._json_body = json_body
        self.status_code = status_code
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests

            raise requests.HTTPError(f"status {self.status_code}")

    def json(self):
        if self._json_body is not None:
            return self._json_body
        return json.loads(self.text)


class FakeSession:
    """Records every call and returns canned responses in order."""

    def __init__(self, responses: list[FakeResponse]):
        self._responses = list(responses)
        self.calls: list[dict] = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params, "timeout": timeout})
        if not self._responses:
            raise AssertionError("FakeSession ran out of canned responses")
        return self._responses.pop(0)
