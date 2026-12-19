# gougi

**Bring your AI coding CLIs to the same table.** Assign different models
to planning, implementation, and independent review without replacing
your existing tools.

`gougi` (合議, "deliberation") coordinates multiple AI agents as seats in a
shared case: work is dispatched as legs, failures hand over to a free seat,
stalls are detected by leg circulation rather than wall-clock time, and
delivery is gated on verified artifacts instead of fluent reports.

## Quickstart

Install, then try it — no API key needed for the demo:

```sh
pip install gougi
gougi demo        # offline mock E2E, about a second
gougi init        # write a starter gougi.json
gougi check       # which provider keys are set
gougi team planner:write-a-plan   # run assignments from gougi.json
```

Connect a real provider in one line. Keys come from environment
variables; local servers need none:

```sh
export OPENAI_API_KEY=...        # or OPENROUTER_API_KEY
gougi ask "hello"
gougi ask --provider ollama --model llama3.1 "hello"   # local, no key
```

```python
from gougi.providers.presets import openai, ollama, openrouter
from gougi.core import fallback

provider, text = fallback.run_chain(
    [openai("gpt-4o-mini"), ollama("llama3.1")], "summarize this")
```

Install for development:

```sh
python -m venv .venv && .venv/bin/pip install -e .
.venv/bin/python -m unittest discover -s tests
```

Python 3.11+. The core has zero runtime dependencies (standard library +
SQLite). Optional extras: `gougi[yaml]` for YAML config,
`gougi[mattermost]` for the Mattermost transport.

## Concepts

- **Seat** — one agent slot. Seats are host configuration; the core ships
  none. Configure via `gougi.core.seats.configure({...})`, the
  `GOUGI_SEATS` environment variable (JSON), or a config file.
- **Case** — one unit of work with a plan, dispatches, and a delivery gate.
- **Leg** — one attempt by one seat. Quota/supply errors park the leg
  without burning attempts or draft budget; deterministic errors
  (model-not-found, context overflow) surface immediately.
- **Handover** — a failed required node moves to a free seat with a
  structured handoff state instead of raw history replay.
- **Deliverable gate** — named files must exist, pass a content floor, and
  pass a syntax check before delivery counts.

## Configuration

JSON always; YAML with the optional dependency. Secrets are referenced by
environment-variable name (`*_env` keys), never stored as values.

```json
{
  "workspace": ".",
  "seats": {
    "planner": {"aliases": ["plan"], "provider": "openai",
                "model": "gpt-4o-mini"},
    "builder": {"aliases": ["build"], "cli": "codex"}
  }
}
```

Environment variables: `GOUGI_DB`, `GOUGI_WORKSPACE`,
`GOUGI_SHARED_WORKSPACE`, `GOUGI_SEATS`, `GOUGI_VALVE_SEAT`,
`GOUGI_NON_ASSIGNABLE`, `GOUGI_COMMAND_USER_IDS`.

## Providers and transports

Providers implement one method, `run(prompt, timeout_s=..., effort=...)`:
mock, OpenAI-compatible HTTP, and CLI-agent (sandboxed). Transports
implement `post`/`poll`: memory, CLI, and Mattermost (optional).

## Security

- CLI agents run under bubblewrap with `--clearenv`, an explicit
  environment allowlist, and PID/IPC/network namespaces unshared.
  No profile means no run (fail closed); unsandboxed execution requires
  an explicit opt-in.
- API keys are referenced by environment-variable name and never logged.
- `tools/secret_scan.py` runs in CI and blocks secret-like or
  personal-operation traces. It detects only; removal is manual.

## Status

Pre-alpha. Core (including inbox/outbox/runner), providers, sandbox, and
transports are extracted and the mock E2E demo passes. The generic part
of the historical test suite is ported (278 tests); some failures are
pre-existing in the original suite and are tracked, not hidden.

## License

Apache-2.0
