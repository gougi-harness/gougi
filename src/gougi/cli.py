# SPDX-License-Identifier: Apache-2.0
"""gougi command line: demo, init, check, ask, team.

    gougi demo                      # offline mock E2E, no keys needed
    gougi init                      # write gougi.json starter config
    gougi check                     # show which provider keys are set
    gougi ask "hello"               # one prompt via a preset provider
    gougi ask --provider ollama --model llama3.1 "hello"
    gougi team planner:write-a-plan # run assignments from gougi.json
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from .providers.presets import PRESETS

STARTER_CONFIG = {
    "seats": {
        "planner": {"aliases": ["plan"], "integrator_ok": True,
                    "provider": "mock"},
        "builder": {"aliases": ["build"], "provider": "mock"},
    },
    "workspace": ".",
}

KEY_ENVS = {
    "openai": "OPENAI_API_KEY",
    "openrouter": "OPENROUTER_API_KEY",
    "ollama": None,
    "lmstudio": None,
}


def _demo(_args):
    from .demo import run_demo
    run_demo()
    return 0


def _init(args):
    path = Path(args.path)
    if path.exists() and not args.force:
        print(f"{path} already exists (use --force to overwrite)",
              file=sys.stderr)
        return 1
    path.write_text(json.dumps(STARTER_CONFIG, indent=2) + "\n",
                    encoding="utf-8")
    print(f"wrote {path}")
    print("next: gougi check   # verify provider keys")
    print('      gougi ask "hello"')
    print('      gougi team planner:write-a-plan')
    return 0


def _check(_args):
    for name, env in KEY_ENVS.items():
        if env is None:
            print(f"{name:12s} local, no key needed")
        else:
            state = "set" if os.environ.get(env) else "missing"
            print(f"{name:12s} {env}: {state}")
    from .providers.cli_presets import available_cli_harnesses
    found = available_cli_harnesses()
    print("cli harnesses:", ", ".join(found) if found else "none on PATH")
    return 0


def _ask(args):
    factory = PRESETS[args.provider]
    kwargs = {}
    if args.model:
        kwargs["model"] = args.model
    elif args.provider == "openrouter":
        print("openrouter needs --model", file=sys.stderr)
        return 2
    provider = factory(**kwargs)
    print(provider.run(args.prompt, timeout_s=args.timeout))
    return 0


def _team(args):
    from .config import load_config
    from .team import Team
    config = load_config(args.config)
    workspace = (args.workspace if args.workspace is not None
                 else config.get("workspace", "."))
    assignments = []
    for item in args.assignments:
        seat, sep, task = item.partition(":")
        if not sep or not seat.strip() or not task.strip():
            print(f"invalid assignment {item!r}: expected seat:task",
                  file=sys.stderr)
            return 2
        assignments.append({"seat": seat, "task": task.replace("-", " "),
                            "output": f"{seat}.md"})
    try:
        team = Team(config, workspace=workspace)
        outcome = team.run_case("cli-case", assignments)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    for r in outcome["results"]:
        print(f"{r['seat']}: served by {r['served_by']}, "
              f"output {r.get('output')}, gate {r.get('gate_ok')}")
    print("invariant violations:", outcome["invariant_violations"])
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(prog="gougi")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="offline mock E2E demo")
    p_init = sub.add_parser("init", help="write starter config")
    p_init.add_argument("--path", default="gougi.json")
    p_init.add_argument("--force", action="store_true")
    sub.add_parser("check", help="show provider key status")
    p_ask = sub.add_parser("ask", help="one prompt via a preset provider")
    p_ask.add_argument("prompt")
    p_ask.add_argument("--provider", choices=sorted(PRESETS),
                       default="openai")
    p_ask.add_argument("--model")
    p_ask.add_argument("--timeout", type=float, default=120.0)
    p_team = sub.add_parser("team", help="run assignments from config")
    p_team.add_argument("--config", default="gougi.json")
    p_team.add_argument("--workspace", default=None,
                        help="workspace directory (overrides config)")
    p_team.add_argument("assignments", nargs="+",
                        help="seat:task pairs, e.g. planner:write-a-plan")
    args = parser.parse_args(argv)
    handler = {"demo": _demo, "init": _init, "check": _check,
               "ask": _ask, "team": _team}[args.command]
    return handler(args)


if __name__ == "__main__":
    raise SystemExit(main())
