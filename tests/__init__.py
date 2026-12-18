# SPDX-License-Identifier: Apache-2.0
"""Shared test fixture: generic seats and transport identities."""
import os

from gougi.core import seats, settings, transport

SEAT_IDS = ["seat-a", "seat-b", "seat-c", "seat-e", "seat-d", "seat-f",
            "seat-j", "seat-g", "seat-h", "seat-l", "seat-i", "seat-k",
            "seat-m", "valve", "main"]

seats.configure({seat: {"aliases": [],
                        "chunk_dispatch": 5 if seat == "seat-i" else None}
                 for seat in SEAT_IDS})
transport.register_users(
    lambda: {seat: "uid-fake-%s" % seat for seat in SEAT_IDS})
os.environ.setdefault("GOUGI_CHANNELS", '{"main": "ch-fake-main"}')
settings.TRIAL_DIR = os.environ.get("GOUGI_TRIAL_DIR", ".")
settings._token_cache = {}
