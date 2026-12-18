# SPDX-License-Identifier: Apache-2.0
"""CLI transport: posts go to stdout, poll reads queued lines."""
from __future__ import annotations

import itertools
import sys


class CliTransport:
    def __init__(self, out=None):
        self.out = out or sys.stdout
        self._queue = []
        self._ids = itertools.count(1)

    def post(self, channel, text, root_id=None):
        post_id = str(next(self._ids))
        print(f"[{channel}] {text}", file=self.out)
        return post_id

    def feed(self, channel, text):
        post_id = str(next(self._ids))
        self._queue.append({"id": post_id, "channel_id": channel,
                            "root_id": post_id, "message": str(text)})
        return post_id

    def poll(self, channel, since_id=None):
        return [p for p in self._queue if p["channel_id"] == channel]
