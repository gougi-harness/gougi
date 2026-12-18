# SPDX-License-Identifier: Apache-2.0
"""Shared test fixture: generic seats and transport identities."""
import os

from gougi.core import seats, settings, transport

SEAT_IDS = ["seat-b", "seat-a", "seat-c", "seat-e", "seat-d", "seat-f",
            "seat-j", "seat-g", "seat-h", "seat-l", "seat-i", "seat-k",
            "seat-m", "valve", "main"]

seats.configure({seat: {"aliases": [],
                        "chunk_dispatch": 5 if seat == "seat-i" else None,
                        "integrator_ok": seat not in (
                            "seat-i", "seat-m", "valve", "main")}
                 for seat in SEAT_IDS})
transport.register_users(
    lambda: {**{seat: "uid-fake-%s" % seat for seat in SEAT_IDS},
         "lite": "uid-fake-lite"})
os.environ.setdefault("GOUGI_VALVE", "1")
settings.NON_ASSIGNABLE_SEATS = frozenset({"seat-k", "seat-l"})
os.environ.setdefault("GOUGI_CHANNELS", '{"main": "ch-fake-main"}')
settings.TRIAL_DIR = os.environ.get("GOUGI_TRIAL_DIR", ".")
settings._token_cache = {}
