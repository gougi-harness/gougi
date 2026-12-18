# SPDX-License-Identifier: Apache-2.0
"""In-memory transport for demos and tests."""
from __future__ import annotations

import itertools


class MemoryTransport:
    def __init__(self):
        self.posts = []
        self._ids = itertools.count(1)

    def post(self, channel, text, root_id=None):
        post_id = str(next(self._ids))
        self.posts.append({"id": post_id, "channel_id": channel,
                           "root_id": root_id or post_id,
                           "message": str(text)})
        return post_id

    def poll(self, channel, since_id=None):
        return [p for p in self.posts
                if p["channel_id"] == channel
                and (since_id is None or int(p["id"]) > int(since_id))]
