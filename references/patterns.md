# Ultracode Workflow Patterns & Recipes

Copy and adapt these deterministic `workflow.py` templates for `scripts/ultracode_engine.py`.
Every `workflow.py` must define `META` (`name`, `description`, `phases`) and `run(wf)`.
Always pass absolute paths (or configure `--repo-dir`) in `args.json` because Gemini subagents run in isolated working directories.

## 1. Fan-Out & Synthesize (Map-Reduce)

Partition enumerable items, analyze each slice in a fresh context, drop failed slots (`None`), and run one cross-cutting synthesis pass.

```python
META = {
    "name": "code-review-fanout",
    "description": "Scope a diff, fan out bucket reviewers, synthesize cross-cutting findings.",
    "phases": ["Scope", "Review", "Synthesize"],
}

SCOPE_SCHEMA = {
    "type": "object",
    "required": ["groups"],
    "additionalProperties": False,
    "properties": {
        "groups": {
            "type": "array",
            "items": {
                "type": "object",
                "required": ["key", "files"],
                "additionalProperties": False,
                "properties": {
                    "key": {"type": "string"},
                    "files": {"type": "array", "items": {"type": "string"}},
                },
            },
        }
    },
}

FINDINGS_SCHEMA = {
    "type": "object",
    "required": ["findings"],
    "additionalProperties": False,
    "properties": {
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "required": ["severity", "location", "summary"],
                "additionalProperties": False,
                "properties": {
                    "severity": {"type": "string", "enum": ["P0", "P1", "P2", "P3"]},
                    "location": {"type": "string"},
                    "summary": {"type": "string"},
                },
            },
        }
    },
}

def run(wf):
    diff_index = wf.args.get("diff_index", "")

    wf.phase("Scope")
    scope = wf.agent(
        f"Read-only scoping task. Group these changed absolute paths into at most 6 buckets:\n{diff_index}",
        label="scope",
        role="Diff Scoper",
        schema=SCOPE_SCHEMA,
    )
    groups = scope.get("groups", [])
    if not groups:
        return {"status": "no_changes"}

    wf.phase("Review")
    raw_reviews = wf.parallel([
        (lambda g=g: wf.agent(
            f"Read-only review of bucket '{g['key']}'. Inspect full files: {g['files']}. "
            "Report only grounded P0-P3 findings with file:line locations. Do not edit files.",
            label=f"review-{g['key']}",
            role="Bucket Code Reviewer",
            schema=FINDINGS_SCHEMA,
        ))
        for g in groups
    ])
    reviews = [r for r in raw_reviews if r is not None]

    wf.phase("Synthesize")
    synthesis = wf.agent(
        "You are the lead reviewer. Trace cross-bucket data/control flow and report ONLY "
        f"net-new cross-cutting findings.\n\nBucket reports:\n{reviews}",
        label="synthesize",
        role="Lead Code Reviewer",
        schema=FINDINGS_SCHEMA,
    )
    return {"status": "reviewed", "bucket_reviews": reviews, "cross_cutting": synthesis}
```

## 2. Wave-Batched Pipeline (`wf.pipeline`)

Default for multi-stage per-item work (e.g., Extract -> Verify). Completed items advance to Stage 2 immediately on the next `step` while the engine suppresses duplicate dispatch of any still-in-flight siblings.

```python
def run(wf):
    items = wf.args.get("items", [])

    def extract(item, orig, idx):
        return wf.agent(
            f"Extract structured claims from item #{idx}: {item}",
            label=f"extract-{idx}",
            phase="Extract",
            role="Claim Extractor",
            schema=EXTRACT_SCHEMA,
        )

    def verify(extracted, orig, idx):
        return wf.agent(
            f"Verify these extracted claims against source {orig}: {extracted}",
            label=f"verify-{idx}",
            phase="Verify",
            role="Claim Verifier",
            schema=VERIFY_SCHEMA,
        )

    results = wf.pipeline(items, extract, verify)
    return {"verified": [r for r in results if r is not None]}
```

## 3. Classify & Act (Risk-Gated Routing)

Route items to different specialist prompts and verification depths based on a deterministic enum classification.

```python
CLASS_SCHEMA = {
    "type": "object",
    "required": ["risk", "category"],
    "additionalProperties": False,
    "properties": {
        "risk": {"type": "string", "enum": ["low", "medium", "high"]},
        "category": {"type": "string", "enum": ["bug", "feature", "security", "docs"]},
    },
}

def run(wf):
    wf.phase("Classify")
    cls = wf.agent(
        f"Classify this change request:\n{wf.args['request']}",
        label="classify",
        role="Risk Classifier",
        schema=CLASS_SCHEMA,
    )
    depth = {"low": 1, "medium": 2, "high": 3}[cls["risk"]]
    wf.log(f"Routed category={cls['category']} risk={cls['risk']} -> {depth}x verification")
```

## 4. Adversarial & Perspective-Diverse Verification

Fight self-preferential bias by spawning independent skeptics in fresh contexts tasked with disproving each candidate finding. When a finding can fail in multiple ways, assign distinct lenses (`correctness`, `security`, `repro`) instead of identical copies.

```python
VERDICT_SCHEMA = {
    "type": "object",
    "required": ["refuted", "evidence"],
    "additionalProperties": False,
    "properties": {
        "refuted": {"type": "boolean"},
        "evidence": {"type": "string"},
    },
}

def survives_scrutiny(wf, claim, idx):
    lenses = ["correctness", "security", "reproducibility"]
    votes = wf.parallel([
        (lambda lens=lens: wf.agent(
            f"Try to REFUTE this claim via the '{lens}' lens by checking actual source code or "
            f"primary evidence: '{claim}'. Default to refuted=true if uncertain or unverified.",
            label=f"refute-{idx}-{lens}",
            phase="Verify",
            role="Adversarial Verifier",
            schema=VERDICT_SCHEMA,
        ))
        for lens in lenses
    ])
    return wf.majority_vote(votes, predicate=lambda v: not v["refuted"], threshold=2)
```

## 5. Gate-First Review & Bounded Evaluator-Optimizer Loop

Run one cheap dedicated gate before fanning out expensive parallel lenses; if the gate fails, skip the lenses and loop directly back to the producer. Always bound rounds and guard against stagnation.

```python
META = {
    "name": "gate-first-repair-loop",
    "description": "Gate-first check followed by parallel review lenses and bounded repair.",
    "phases": ["Gate", "Lenses", "Repair"],
}

GATE_SCHEMA = {
    "type": "object",
    "required": ["ready", "error_count", "errors"],
    "additionalProperties": False,
    "properties": {
        "ready": {"type": "boolean"},
        "error_count": {"type": "integer", "minimum": 0},
        "errors": {"type": "array", "items": {"type": "string"}},
    },
}

def run(wf):
    repo = wf.args["repo_dir"]
    max_rounds = wf.args.get("max_rounds", 3)
    prev_errors = float("inf")
    stagnant = 0

    for r in range(1, max_rounds + 1):
        wf.phase(f"Gate-Round-{r}")
        gate = wf.agent(
            f"Run the test/typecheck suite in `{repo}`. Return ready=true iff error_count==0.",
            label=f"gate-{r}",
            role="Gate Checker",
            schema=GATE_SCHEMA,
        )
        if gate["ready"]:
            wf.phase(f"Lenses-Round-{r}")
            lenses = ["security", "performance", "maintainability"]
            reviews = wf.parallel([
                (lambda l=l: wf.agent(
                    f"Review `{repo}` strictly through the '{l}' lens. Report blocking issues.",
                    label=f"lens-{l}-{r}",
                    role="Specialist Reviewer",
                ))
                for l in lenses
            ])
            return {"status": "passed", "round": r, "lens_reviews": [x for x in reviews if x]}

        if gate["error_count"] >= prev_errors:
            stagnant += 1
        else:
            stagnant = 0
        if stagnant >= 2:
            return {"status": "stalled", "round": r, "remaining": gate}

        wf.phase(f"Repair-Round-{r}")
        wf.agent(
            f"Fix ONLY these verified errors in `{repo}`:\n{gate['errors']}",
            label=f"fix-{r}",
            role="Targeted Fixer",
        )
        prev_errors = gate["error_count"]

    return {"status": "max_rounds_reached", "rounds": max_rounds}
```

## 6. Pairwise Tournament & Idea Grafting

For open-ended architecture or design choices, avoid drifting 1-10 scores. Generate N distinct candidates, compare pairwise (`A vs B`), and graft winning ideas from runners-up.

```python
META = {
    "name": "architecture-tournament",
    "description": "Generate 3 competing designs, judge pairwise, graft best runner-up ideas.",
    "phases": ["Generate", "Judge", "Graft"],
}

JUDGE_SCHEMA = {
    "type": "object",
    "required": ["winner", "rationale", "graft_ideas"],
    "additionalProperties": False,
    "properties": {
        "winner": {"type": "string", "enum": ["A", "B"]},
        "rationale": {"type": "string"},
        "graft_ideas": {"type": "array", "items": {"type": "string"}},
    },
}

def run(wf):
    brief = wf.args["brief"]
    angles = ["mvp-first", "risk-first", "scale-first"]

    wf.phase("Generate")
    proposals = wf.parallel([
        (lambda a=a: wf.agent(
            f"Design a concrete solution for this brief using a '{a}' philosophy:\n{brief}",
            label=f"propose-{a}",
            role="Solution Architect",
        ))
        for a in angles
    ])
    candidates = [(a, p) for a, p in zip(angles, proposals) if p]
    if len(candidates) < 2:
        return {"status": "insufficient_candidates", "candidates": candidates}

    wf.phase("Judge")
    champ_name, champ_doc = candidates[0]
    grafts = []
    for idx, (challenger_name, challenger_doc) in enumerate(candidates[1:], 1):
        match = wf.agent(
            f"Compare Proposal A ({champ_name}) vs Proposal B ({challenger_name}) for:\n{brief}\n\n"
            f"--- PROPOSAL A ---\n{champ_doc}\n\n--- PROPOSAL B ---\n{challenger_doc}",
            label=f"judge-{idx}",
            role="Pairwise Judge",
            schema=JUDGE_SCHEMA,
        )
        grafts.extend(match["graft_ideas"])
        if match["winner"] == "B":
            champ_name, champ_doc = challenger_name, challenger_doc

    wf.phase("Graft")
    final_design = wf.agent(
        f"Produce the final specification based on winning proposal ({champ_name}), "
        f"incorporating these runner-up ideas: {grafts}\n\nWinning proposal:\n{champ_doc}",
        label="graft-final",
        role="Lead Architect",
    )
    return {"winner": champ_name, "graft_ideas": grafts, "final_design": final_design}
```

## 7. Loop-Until-Dry Discovery Guard (`seen` vs `confirmed`)

Stop iterative bug-hunting or research discovery after 2 consecutive rounds yielding zero net-new keys. Always deduplicate against ALL `seen` keys (not only `confirmed`), otherwise judge-rejected false positives reappear every round and the loop never converges.

```python
seen = set()
confirmed = []
dry = 0
for r in range(1, 6):
    if dry >= 2:
        break
    batch = wf.parallel([...])
    found = [item for res in batch if res for item in res.get("items", [])]
    fresh = [x for x in found if x["id"] not in seen]
    if not fresh:
        dry += 1
        continue
    dry = 0
    for x in fresh:
        seen.add(x["id"])
    # Verify only `fresh` items and append survivors to `confirmed`
```

## 8. Multi-Modal Sweep, Completeness Critic & No Silent Caps

- **Multi-modal sweep**: Fan out parallel searchers using orthogonal retrieval strategies (`by-container`, `by-content`, `by-entity`, `by-time`) so each worker surfaces what other angles miss.
- **Completeness critic**: At the end of a thorough audit or research run, spawn one critic agent asking: *"What is missing: which modality was not run, which claim remains unverified, or which primary source was unread?"* Feed any concrete gaps into a bounded follow-up pass.
- **No silent caps**: Whenever code truncates results (e.g., `items[:20]`) or skips retries, call `wf.log(f"Truncated {len(items) - 20} remaining items due to cap")` so callers know exact coverage.

## 9. File-Conflict Avoidance & Git Worktrees

Default rule: **fan out readers, never fan out writers**. Parallel read-only analysts return structured notes to a single writer agent.

When parallel code mutations are truly required:

1. Pass `--repo-dir <git_repo_path>` to `ultracode_engine.py init` (required; omitting it fails fast).
2. Pass `isolation="worktree"` on each mutating `wf.agent(...)` call.
3. The engine creates a detached git worktree per worker under `<run_dir>/worktrees/` and injects the isolated path into `worker_prompt`.
4. After the batch completes, inspect `wf.worktree_paths()` / `wf.worktree_for(label)`, extract patches via `git -C <wt> diff`, and apply them sequentially onto a feature branch via `git apply --check && git apply` (never directly onto `main`).
5. Run `python3 <engine> cleanup --run-dir <run_dir>` to remove detached worktrees and prune `.git/worktrees/` (if any removal fails, `worktrees.json` retains failed paths for safe retry).

## 10. Untrusted Input Quarantine

When processing untrusted external inputs (public issues, emails, scraped web pages), isolate them in read-only extraction workers that return strict JSON matching a schema. Never grant untrusted-input parsers write or shell mutation authority; pass only validated structured fields to downstream acting workers.
