# SPDX-License-Identifier: Apache-2.0
"""Optional Mattermost transport (REST, standard library only).

Token is referenced by environment-variable name. Seat-to-user mapping
is host configuration, supplied as a plain dict.
"""
from __future__ import annotations

import json
import os
import urllib.request


class MattermostTransport:
    def __init__(self, base_url, *, token_env="GOUGI_MATTERMOST_TOKEN",
                 seat_users=None, timeout=30):
        self.base_url = base_url.rstrip("/")
        self.token_env = token_env
        self.seat_users = dict(seat_users or {})
        self.timeout = timeout

    def _request(self, method, path, payload=None):
        token = os.environ.get(self.token_env)
        if not token:
            raise RuntimeError(f"{self.token_env} is not set")
        request = urllib.request.Request(
            self.base_url + path,
            data=json.dumps(payload).encode() if payload is not None else None,
            headers={"Authorization": "Bearer " + token,
                     "Content-Type": "application/json"},
            method=method)
        with urllib.request.urlopen(request, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8", "replace"))

    def post(self, channel, text, root_id=None):
        payload = {"channel_id": channel, "message": str(text)}
        if root_id:
            payload["root_id"] = root_id
        return self._request("POST", "/api/v4/posts", payload)["id"]

    def poll(self, channel, since_id=None):
        path = f"/api/v4/channels/{channel}/posts?per_page=60"
        if since_id:
            path += f"&after={since_id}"
        data = self._request("GET", path)
        posts = data.get("posts") or {}
        return [posts[pid] for pid in reversed(data.get("order") or [])]

    def resident_user_id(self, seat):
        return self.seat_users.get(seat, seat)

    def resident_users(self):
        return dict(self.seat_users)

    def all_bot_user_ids(self):
        return set(self.seat_users.values())
