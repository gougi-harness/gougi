# SPDX-License-Identifier: Apache-2.0
"""Shared test helpers for the harness suite.

Stage 0 of the orchestration v2 work changes dispatch instruction
text several times (case header, committed-input sections, declared
outputs). Tests must therefore assert on required fragments, never on
full instruction equality (orchestration v2 design, appendix).
"""


def assert_instruction_contains(case, instruction, *fragments):
    """Fail unless every fragment appears in the instruction text."""
    text = instruction or ""
    for fragment in fragments:
        case.assertIn(fragment, text)


def run_ticks(advance, store, client, n):
    """Run the orchestrator advance n times; return the last outcome."""
    outcome = None
    for _ in range(n):
        outcome = advance(store, client)
    return outcome
