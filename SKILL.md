---
name: ultracode
description: Orchestrate large-scale, multi-stage, or high-rigor tasks using deterministic code-owned dynamic workflows ported from Claude Code Dynamic Workflows (ultracode). Use whenever the user says "ultracode", asks for a dynamic workflow, or requests large fan-out/fan-in code reviews, codebase-wide migrations, multi-angle audits with adversarial verification, pairwise design tournaments, or bounded evaluator-optimizer repair loops across many files or items.
---

# Ultracode

Run code-owned, deterministic multi-agent workflows where a Python state-machine script (`workflow.py`) owns the plan, loops, deduplication, schema validation, and stopping rules, while isolated Gemini subagents perform focused reasoning in fresh context windows.

## Why Code-Owned Orchestration

Conversation-driven multi-agent loops fail at scale in three ways: agentic laziness (dropping items partway through a 50-file list), self-preferential bias (grading own work inside the same context), and goal drift (losing constraints during context compaction). Moving control flow into a deterministic Python script backed by `scripts/ultracode_engine.py` eliminates orchestration token tax, guarantees every item is processed, enforces JSON Schema contracts, and enables instant prefix-cached replay (`--resume`).

## Explicit Opt-In & Primitive Decision Matrix

Only invoke `ultracode` when the user explicitly opts into multi-agent orchestration (says `ultracode`, asks for a dynamic workflow, or asks to fan out / orchestrate subagents). For tasks that merely benefit from parallelism without explicit opt-in, use a single subagent or briefly explain scope and expected cost and ask first.

Choose the lightest primitive that guarantees the required outcome:

- **Direct Single-Agent Loop**: Trivial edits, Q&A, single-file fixes, or tightly sequential debugging. Do not use `ultracode`.
- **Ad-Hoc Subagents**: 2 to 4 independent side tasks with simple prose synthesis and no loops, retries, or verification gates.
- **Ultracode Dynamic Workflow**: Enumerable high-volume fan-out (5 to 1,000 items), multi-stage pipelines, adversarial verification (refute-by-default majority vote), pairwise tournaments, or bounded check-fix-recheck loops where code must enforce convergence and completeness.

Do not use `ultracode` when the task requires mid-run interactive human-in-the-loop decisions (split into separate chained single-phase workflows instead) or lacks clear completion criteria.

## Scaling & Hybrid Chaining Rules

- **Scale to the request**: Match agent count per round to user intent. Quick bug check: small finder pool + single-vote verify. Thorough audit, comprehensive review, or explicit `ultracode`: larger finder pool + 3 to 5 vote adversarial verification + synthesis + completeness critic, prioritizing exhaustiveness and correctness.
- **Hybrid scout-first & phase chaining**: Scout inline first (list files, inspect diff, measure scope) to discover the work list before authoring `workflow.py`. For large multi-phase work (`Understand -> Design -> Implement -> Review`), run sequential single-phase workflows across turns so you read each phase's output and stay in the loop.
- **No silent caps**: Whenever a workflow bounds coverage (top-N, sampling, or skipping retries), call `wf.log(...)` explicitly stating what was omitted so results never masquerade as exhaustive.

## Core Execution Protocol (Tool-Bridge Loop)

Because Gemini exposes `invoke_subagent` to the main agent rather than inside the VM shell, `ultracode` separates responsibilities cleanly: `scripts/ultracode_engine.py` owns durable state, replay, batching, and schema validation, while you act as the thin Tool-Bridge dispatching subagent batches.

### Step 1: Load Bundled Engine & Scope Size

1. Call `get_skill_resources` for `scripts/ultracode_engine.py` (and `references/patterns.md` when selecting a topology) to obtain their exact `workspacePath` on disk.
2. Determine the size guideline from the user prompt (default `medium`, or `unrestricted` when the user explicitly requests `ultracode` at scale):
   - `small`: fewer than 5 agents
   - `medium`: fewer than 10 agents
   - `large`: fewer than 50 agents
   - `unrestricted`: up to 1,000 agents (default concurrency 16, configurable 1 to 256)

3. Capture shared context once via `execute_bash` (for example, `git diff --stat`, absolute file paths, or baseline test output) and pass it into `args.json` so parallel workers do not redundantly re-read identical files.

### Step 2: Author Deterministic `workflow.py`

Write a plain Python script defining `META` and `run(wf)` using only deterministic logic. Because `run(wf)` replays from line 1 on every `step`, pass timestamps/seeds via `args.json` and wrap any local side-effectful or state-reading call (such as `subprocess.run`) inside `wf.memo(key, fn)`:

- `wf.agent(prompt, label=..., phase=..., schema=..., role=..., isolation=None, max_retries=5, model_hint=None, read_only=False)`: Spawns one isolated subagent (`isolation` must be `None` or `"worktree"`; `read_only=True` injects strict read-only/quarantine directives; note `read_only` and `model_hint` are advisory/prompt-enforced on Gemini). Uncaught `AgentFailedError` aborts the workflow.
- `wf.memo(key_name, fn)`: Runs a local Python/shell helper once, persists its JSON-serializable result in `journal.jsonl`, and replays it on subsequent steps.
- `wf.parallel(thunks)`: Synchronization barrier awaiting all thunks with branch-scoped cache keys. Only `AgentFailedError` resolves to `None` (configuration `WorkflowError` and Python bugs fail fast). Always filter `[r for r in res if r is not None]`. Limit: 4,096 items.
- `wf.pipeline(items, stage1, stage2, ...)`: Default for multi-stage per-item work. Tracks in-flight keys so completed items advance to Stage 2 without re-dispatching slower siblings. Use `parallel()` only when Stage N genuinely needs cross-item context from all of Stage N-1.
- `wf.worktree_for(label)` and `wf.worktree_paths()`: Retrieve created isolated worktree paths for downstream diff/patch review.
- `wf.phase(title)`, `wf.log(msg)`, `wf.dedupe_by_key(items, key_fn)`, `wf.majority_vote(verdicts, predicate, threshold)`: Progress and zero-token aggregation helpers.

### Step 3: Initialize, Pre-Flight Validate & First Step

Run `init --step` in one `execute_bash` call using the `workspacePath` of `ultracode_engine.py` (reusing an existing `--run-dir` with prior state fails fast unless `--overwrite` is passed):

```bash
python3 <engine_workspace_path> init \
  --workflow <path/to/workflow.py> \
  --args <path/to/args.json> \
  --run-dir <workspace>/artifacts/ultracode/<run_name> \
  --repo-dir <absolute_repo_path_if_applicable> \
  --size medium \
  --step
```

Pre-flight validation statically checks `META` and catches JSON Schema contradictions (such as `required` keys forbidden by `additionalProperties: false`, enum-vs-type mismatches, null bounds, unsupported `$ref`/`not`, or inverted ranges) before any subagent launches. If `step` returns a `warning` about exceeding the size guideline or 25 agents (and the user did not explicitly authorize unrestricted scale), pause and confirm scope before dispatching.

### Step 4: Dispatch, Wait, Ingest & Replay

Repeat until `step` returns `"status": "COMPLETED"`:

1. **Dispatch Batch & Yield**: When `step` returns `"status": "DISPATCH_NEEDED"`, issue `invoke_subagent` calls **in parallel** in a single turn for every job in `jobs`, using each job's `role` (2 to 5 words) and verbatim `worker_prompt`, then end your turn to await completion wakeups. If `step` returns `"status": "AWAITING_IN_FLIGHT"`, wait for remaining active subagents without re-dispatching. If `init` or `step` returns `"PREFLIGHT_ERROR"` or `"FAILED"`, inspect the error and fix `workflow.py` before retrying.
2. **Collect Completed Subagents**: On wakeup, proactively check ALL subagents via `conversations:list(only_return_subagents=true)` and read completed transcripts via `conversations:read`. Never auto-approve a subagent in `CONVERSATION_STATUS_BLOCKED`.
3. **Ingest & Advance**: Pipe `{ "<job_id>": { "text": "<final_agent_text>", "conversation_id": "<id>", "failed": false } }` into `ingest --results - --step`:

```bash
python3 <engine_workspace_path> ingest \
  --run-dir <run_dir> \
  --results - \
  --step << 'EOF'
{ "<job_id>": { "text": "...", "conversation_id": "..." } }
EOF
```

4. **Handle Schema Retries**: If `ingest` returns `"status": "RETRY_NEEDED"`, either send `repair_prompt` to the existing `conversation_id` via `send_message`, or dispatch a fresh `invoke_subagent` using the self-contained `retry_worker_prompt` and `role` (up to `max_retries=5` retries), then re-ingest. If a subagent errors or exhausts retries, mark `"failed": true` so `parallel()`/`pipeline()` degrades that slot cleanly to `None`.
5. **Finish & Cleanup**: When `step` returns `"status": "COMPLETED"`, synthesize the final user-facing answer directly from `result` and `usage` in `workflow-final-state.json`. If `isolation="worktree"` was used, extract and apply verified diffs onto a feature branch (`git diff` / `git apply`), then run `python3 <engine_workspace_path> cleanup --run-dir <run_dir>`.

### Step 5: Resuming & Editing a Run (`--resume`)

To tweak a downstream stage without re-running expensive upstream agents, edit `workflow.py` and pass `--resume <previous_run_dir>` to `init`. The engine replays the unchanged prefix from the prior read-only journal at zero cost, persists prefix invalidation durably at the first changed or failed call, and never evicts freshly executed live results.

## Guardrails & Safety Rules

- **Fan out readers, never fan out writers**: Keep parallel workers read-only (`read_only=True`) and merge through a single writer agent. If parallel file edits are unavoidable, pass `--repo-dir <repo>` to `init` and `isolation="worktree"` on mutating `wf.agent()` calls, apply verified patches on a feature branch, and run `cleanup`.
- **Quarantine untrusted data**: Parse untrusted public inputs (issues, emails, web pages) in `read_only=True` workers with strict JSON Schemas before passing structured fields to any acting worker.
- **Bound every loop**: Every `for`/`while` loop calling `wf.agent()` must have an explicit `max_rounds` cap plus a stagnation or dry-round exit guard (typically 2 stagnant or dry rounds, deduplicating against `seen`, never `confirmed`).
- **No nested subagents**: Subagents cannot call `invoke_subagent`. Keep all orchestration inside the top-level `workflow.py` (compose reusable sub-workflows by importing Python functions that accept `wf`).

## Gotchas

- **Non-deterministic prompts or unmemoized local calls break replay**: Pass fixed values in `args.json` and wrap local shell/file reads inside `wf.memo()`.
- **Isolated subagent working directories**: Subagents run in their own workspace directory, not your `Cwd`. Always pass `--repo-dir` or absolute file paths in `args.json`.
- **Silent `None` slots in `parallel()` and `pipeline()`**: Always filter `[r for r in results if r is not None]` before indexing or passing to downstream stages.
- **Context bloat in main thread**: Do not paste raw multi-page subagent transcripts into your final synthesis; let `workflow.py` aggregate structured JSON and return only concise validated findings.
