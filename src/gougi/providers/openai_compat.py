# SPDX-License-Identifier: Apache-2.0
"""OpenAI-compatible chat-completions provider (standard library only).

The API key is referenced by environment-variable name, never embedded
in configuration files or logs.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

from ..core.errors import ProviderUnavailableError
from ..core.fallback import classify_http


class OpenAICompatProvider:
    def __init__(self, name, base_url, model, *, api_key_env=None,
                 extra_headers=None):
        self.name = name
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key_env = api_key_env
        self.extra_headers = dict(extra_headers or {})

    def run(self, prompt, *, timeout_s=600.0, effort=None):
        payload = {"model": self.model,
                   "messages": [{"role": "user", "content": str(prompt)}]}
        if effort:
            payload["reasoning_effort"] = effort
        headers = {"Content-Type": "application/json", **self.extra_headers}
        if self.api_key_env:
            key = os.environ.get(self.api_key_env)
            if key:
                headers["Authorization"] = "Bearer " + key
        request = urllib.request.Request(
            self.base_url + "/chat/completions",
            data=json.dumps(payload).encode(),
            headers=headers, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=timeout_s) as resp:
                data = json.loads(resp.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as exc:
            raise classify_http(exc.code,
                                exc.read().decode("utf-8", "replace")) from None
        except (urllib.error.URLError, TimeoutError) as exc:
            raise ProviderUnavailableError(str(exc)) from None
        try:
            return data["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError):
            raise ProviderUnavailableError(
                "unexpected response shape") from None
