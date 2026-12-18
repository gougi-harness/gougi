# gougi guide

## Install

```sh
pip install gougi
gougi demo
```

## Connect seats

A seat is one agent slot. Describe seats in `gougi.json`; keys stay in
environment variables, CLI seats ride your signed-in CLI harness.

```json
{
  "seats": {
    "planner": {"provider": "openai", "model": "gpt-4o-mini"},
    "builder": {"cli": "codex"},
    "local":   {"provider": "ollama", "model": "llama3.1"},
    "router":  {"provider": "openrouter", "model": "openai/gpt-4o-mini"}
  }
}
```

Providers: `openai` (OPENAI_API_KEY), `openrouter`
(OPENROUTER_API_KEY), `ollama` and `lmstudio` (local, no key),
`mock` (offline). CLI harnesses: `claude-code`, `codex`,
`gemini-cli`, `opencode`, `aider`.

## Run a team

```sh
gougi check
gougi team planner:write-the-plan builder:build-it
```

Assignments run in parallel. If a seat hits a quota or supply error,
the assignment hands over to the next seat instead of failing; a
deterministic error (model not found, context overflow) surfaces
immediately. Named outputs pass a deliverable gate before they count
as done.

## Use as a library

```python
from gougi.config import load_config
from gougi.team import Team

team = Team(load_config("gougi.json"), workspace="work")
outcome = team.run_case("case-1", [
    {"seat": "planner", "task": "write the plan", "output": "plan.md"},
    {"seat": "builder", "task": "build it", "output": "result.md"},
])
```

## Concepts

- **Seat** — one agent slot, host-configured; the core ships none.
- **Case** — one unit of work with assignments and a delivery gate.
- **Leg** — one attempt by one seat. Quota parks a leg without
  burning attempts; deterministic errors surface at once.
- **Handover** — failed required work moves to a free seat.
- **Deliverable gate** — named files must exist and pass a content
  floor; fluent reports alone do not count as delivery.
