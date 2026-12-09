# Ultracode

A Claude Code-style **dynamic workflow** engine for AI agents that runs in **Gemini web task mode** — deterministic, code-owned multi-agent orchestration that produces deeper, more reliable output. Built for research and code review.

Ultracode ports the Claude Code Dynamic Workflows pattern onto Gemini's web task mode, where the main agent acts as a tool bridge and dispatches subagents. Instead of letting an LLM improvise orchestration turn by turn, a plain Python state machine owns the plan, loops, deduplication, schema validation, and stopping rules. Isolated subagents perform focused reasoning in fresh context windows, while the main agent stays a thin dispatcher.

## Why code-owned orchestration

Conversation-driven multi-agent loops fail at scale in three predictable ways:

- **Agentic laziness** — dropping items partway through a 50-file list.
- **Self-preferential bias** — grading its own work inside the same context.
- **Goal drift** — losing constraints during context compaction.

Moving control flow into a deterministic Python script eliminates orchestration token tax, guarantees every item is processed, enforces JSON Schema contracts, and enables instant prefix-cached replay.

## Features

- **Durable execution** — `journal.jsonl` records every agent result; `--resume` replays unchanged prefixes at zero cost.
- **Schema-enforced outputs** — pre-flight JSON Schema contradiction checks plus exact-N validation retries with self-contained repair prompts.
- **Fan-out / fan-in** — `wf.parallel()` barriers and `wf.pipeline()` wave-batched streaming across thousands of items.
- **Adversarial verification** — refute-by-default majority voting to filter hallucinated findings.
- **Bounded loops** — explicit round caps with stagnation and dry-round guards.
- **Safe writes** — readers fan out; writes go through a single writer or isolated git worktrees (`isolation="worktree"`).
- **No silent caps** — truncation and sampling are always logged.

## Repository layout

```
SKILL.md                     Skill definition: protocol, API, guardrails
references/patterns.md       Copy-paste workflow templates (10 recipes)
scripts/ultracode_engine.py  Deterministic workflow runtime (Python 3, no dependencies)
```

## Quick start

Ultracode is packaged as an agent skill. Install the folder into your agent's skills directory, or load `SKILL.md` directly. The engine has no third-party dependencies (Python 3.9+).

```bash
python scripts/ultracode_engine.py --help
```

Typical engine loop:

```bash
# 1. Initialize and validate a run (workflow.py defines META and run(wf))
python scripts/ultracode_engine.py init \
  --workflow workflow.py \
  --args args.json \
  --run-dir artifacts/ultracode/my-run \
  --size medium --step

# 2. Dispatch the returned jobs to subagents, then ingest their JSON results
python scripts/ultracode_engine.py ingest \
  --run-dir artifacts/ultracode/my-run \
  --results results.json --step

# 3. Repeat until status is COMPLETED, then clean up worktrees
python scripts/ultracode_engine.py cleanup --run-dir artifacts/ultracode/my-run
```

A workflow is a plain Python file:

```python
META = {
    "name": "code-review-fanout",
    "description": "Fan out reviewers, then synthesize cross-cutting findings.",
    "phases": ["Scope", "Review", "Synthesize"],
}

def run(wf):
    wf.phase("Review")
    reviews = wf.parallel([
        (lambda path=path: wf.agent(
            f"Read-only review of {path}. Report grounded P0-P3 findings.",
            label=f"review-{i}",
            role="Code Reviewer",
            schema=FINDINGS_SCHEMA,
        ))
        for i, path in enumerate(wf.args["files"])
    ])
    # ...synthesize cross-cutting findings
```

See `references/patterns.md` for map-reduce reviews, wave pipelines, risk-gated routing, adversarial verification, gate-first repair loops, pairwise tournaments, and more.

## Best for

- Large fan-out code reviews and multi-angle audits
- Research sweeps with adversarial fact-checking
- Codebase-wide migrations and bounded repair loops
- Architecture tournaments and design comparisons

## Scope and guardrails

Ultracode is opt-in by design: use it when a task genuinely needs multi-agent orchestration. It is not a fit for trivial edits, single-file fixes, or work that requires mid-run human decisions. Fan out readers, never writers; quarantine untrusted input in read-only workers; bound every loop.

The included skill targets Gemini web task mode (`invoke_subagent` / `execute_bash` tooling). The runtime itself is harness-agnostic — only the dispatch loop in `SKILL.md` needs adapting for another agent.
