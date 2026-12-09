#!/usr/bin/env python3
"""
ultracode_engine.py - Deterministic Durable-Execution Workflow Runtime for Gemini.

Ports Claude Code Dynamic Workflows (ultracode) 1:1 onto Gemini's tool model:
- The orchestrator is deterministic Python code, not LLM turns.
- Gemini acts as a thin Tool-Bridge dispatching batches of `invoke_subagent` calls.
- Durable journal replay (`journal.jsonl`) keyed by `v2:<sha256>` enables 0ms
  prefix replay and `--resume <old_run_dir>` cache reuse with persisted invalidation.
- Supports `wf.agent()`, `wf.parallel()` (barrier, None on AgentFailedError),
  `wf.pipeline()` (wave-batched multi-stage streaming with in-flight tracking),
  JSON Schema pre-flight contradiction checks + exact N validation retries with
  self-contained retry prompts, `isolation="worktree"` + `cleanup`, and guardrails.
"""

import argparse
import hashlib
import importlib.util
import json
import os
import re
import subprocess
import sys
import time
import traceback
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

MAX_ITEMS_PER_COLLECTION = 4096
DEFAULT_MAX_CONCURRENT = 16  # Gemini subagents run remotely; do not throttle on local sandbox vCPUs
DEFAULT_MAX_TOTAL_AGENTS = 1000
DEFAULT_MAX_RETRIES = 5
LARGE_WORKFLOW_WARNING_THRESHOLD = 25

SIZE_GUIDELINES = {
    "small": 5,
    "medium": 10,
    "large": 50,
    "unrestricted": DEFAULT_MAX_TOTAL_AGENTS,
}

VALID_SCHEMA_TYPES = {
    "object",
    "array",
    "string",
    "integer",
    "number",
    "boolean",
    "null",
}

JSON_START_MARKER = "ULTRACODE_JSON_START"
JSON_END_MARKER = "ULTRACODE_JSON_END"


class WorkflowError(Exception):
    """Fatal workflow, schema, or configuration error (fails fast)."""


class AgentFailedError(WorkflowError):
    """Raised when a subagent fails or exhausts retries (caught by parallel/pipeline)."""


class BudgetExceededError(WorkflowError):
    """Raised when total agent spawns hit the configured hard cap."""


class _PendingBatch(Exception):
    """Internal control-flow signal carrying ready jobs for Gemini to dispatch."""

    def __init__(self, jobs: List[Dict[str, Any]], in_flight: Optional[List[str]] = None):
        self.jobs = jobs
        self.in_flight = in_flight or []


def canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def humanize_role(label: str) -> str:
    """Converts a slug/label into a clean 2-5 word Title Case role for invoke_subagent."""
    cleaned = re.sub(r"[^a-zA-Z0-9]+", " ", label or "").strip()
    words = [w.capitalize() for w in cleaned.split() if w][:5]
    if len(words) == 0:
        return "Workflow Worker"
    if len(words) == 1:
        return f"{words[0]} Worker"
    return " ".join(words)


def compute_call_key(
    prompt: str,
    schema: Optional[Dict[str, Any]],
    role: str,
    isolation: Optional[str],
    model_hint: Optional[str],
    occurrence: int,
) -> str:
    payload = {
        "prompt": prompt,
        "schema": schema,
        "role": role,
        "isolation": isolation,
        "model_hint": model_hint,
        "occurrence": occurrence,
    }
    digest = hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()
    return f"v2:{digest}"


def _matches_type(value: Any, expected: str) -> bool:
    if expected == "null":
        return value is None
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "string":
        return isinstance(value, str)
    if expected == "array":
        return isinstance(value, list)
    if expected == "object":
        return isinstance(value, dict)
    return False


def _json_equal(a: Any, b: Any) -> bool:
    """Recursive JSON equality distinguishing bool from int/float at all nesting levels."""
    if isinstance(a, bool) != isinstance(b, bool):
        return False
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_json_equal(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_json_equal(a[k], b[k]) for k in a)
    return a == b


def _type_aware_in_enum(value: Any, enum_vals: List[Any]) -> bool:
    """Compares JSON enum membership without Python's True==1 / False==0 coercion."""
    return any(_json_equal(value, cand) for cand in enum_vals)


def _is_num(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool)


def check_schema_contradictions(schema: Any, path: str = "$") -> List[str]:
    """Static pre-flight check matching Claude Code's schema contradiction detector."""
    errors: List[str] = []
    if not isinstance(schema, dict):
        return [f"{path}: schema must be a JSON object"]

    stype = schema.get("type")
    allowed_types: Optional[List[str]] = None
    if stype is not None:
        if isinstance(stype, str):
            if stype not in VALID_SCHEMA_TYPES:
                errors.append(f"{path}: invalid type '{stype}'")
            else:
                allowed_types = [stype]
        elif isinstance(stype, list):
            if len(stype) == 0:
                errors.append(f"{path}: 'type' list must be non-empty")
            else:
                valid_list = []
                for t in stype:
                    if t not in VALID_SCHEMA_TYPES:
                        errors.append(f"{path}: invalid type '{t}' in type list")
                    else:
                        valid_list.append(t)
                allowed_types = valid_list if valid_list else None
        else:
            errors.append(f"{path}: 'type' must be string or list of strings")

    if "enum" in schema:
        if not isinstance(schema["enum"], list) or len(schema["enum"]) == 0:
            errors.append(f"{path}: 'enum' must be a non-empty list")
        elif allowed_types is not None:
            for ev in schema["enum"]:
                if not any(_matches_type(ev, t) for t in allowed_types):
                    errors.append(
                        f"{path}: contradiction - enum value {ev!r} does not match type {allowed_types}"
                    )

    for lo_key, hi_key in [("minimum", "maximum"), ("minItems", "maxItems"), ("minLength", "maxLength")]:
        has_lo = lo_key in schema
        has_hi = hi_key in schema
        lo_val = schema.get(lo_key)
        hi_val = schema.get(hi_key)
        if has_lo and not _is_num(lo_val):
            errors.append(f"{path}: '{lo_key}' must be a number")
        if has_hi and not _is_num(hi_val):
            errors.append(f"{path}: '{hi_key}' must be a number")
        if has_lo and has_hi and _is_num(lo_val) and _is_num(hi_val):
            if lo_val > hi_val:
                errors.append(f"{path}: {lo_key} ({lo_val}) > {hi_key} ({hi_val})")

    props = schema.get("properties")
    if "properties" in schema and not isinstance(props, dict):
        errors.append(f"{path}: 'properties' must be an object")
        props = None

    req = schema.get("required")
    addl = schema.get("additionalProperties", True)
    if "required" in schema:
        if not isinstance(req, list) or not all(isinstance(k, str) for k in req):
            errors.append(f"{path}: 'required' must be a list of strings")
        elif addl is False:
            prop_keys = set(props.keys()) if isinstance(props, dict) else set()
            for key in req:
                if key not in prop_keys:
                    errors.append(
                        f"{path}: contradiction - required key '{key}' is forbidden by additionalProperties=false"
                    )

    if isinstance(props, dict):
        for k, sub in props.items():
            errors.extend(check_schema_contradictions(sub, f"{path}.{k}"))

    if isinstance(addl, dict):
        errors.extend(check_schema_contradictions(addl, f"{path}.*"))

    if "items" in schema and isinstance(schema["items"], dict):
        errors.extend(check_schema_contradictions(schema["items"], f"{path}[]"))

    for unsup in ("$ref", "$defs", "not"):
        if unsup in schema:
            errors.append(f"{path}: unsupported JSON Schema keyword '{unsup}'")

    if "pattern" in schema:
        if not isinstance(schema["pattern"], str):
            errors.append(f"{path}: 'pattern' must be a regex string")
        else:
            try:
                re.compile(schema["pattern"])
            except re.error as exc:
                errors.append(f"{path}: invalid regex in 'pattern': {exc}")

    for lo_key, hi_key in [("exclusiveMinimum", "exclusiveMaximum"), ("minProperties", "maxProperties")]:
        has_lo, has_hi = lo_key in schema, hi_key in schema
        lo_val, hi_val = schema.get(lo_key), schema.get(hi_key)
        if has_lo and not _is_num(lo_val):
            errors.append(f"{path}: '{lo_key}' must be a number")
        if has_hi and not _is_num(hi_val):
            errors.append(f"{path}: '{hi_key}' must be a number")
        if has_lo and has_hi and _is_num(lo_val) and _is_num(hi_val) and lo_val > hi_val:
            errors.append(f"{path}: {lo_key} ({lo_val}) > {hi_key} ({hi_val})")

    for comb in ("anyOf", "oneOf", "allOf"):
        if comb in schema:
            if not isinstance(schema[comb], list) or len(schema[comb]) == 0:
                errors.append(f"{path}: '{comb}' must be a non-empty list")
            else:
                for idx, sub in enumerate(schema[comb]):
                    errors.extend(check_schema_contradictions(sub, f"{path}.{comb}[{idx}]"))

    return errors


def validate_json_schema(value: Any, schema: Dict[str, Any], path: str = "$") -> List[str]:
    """Dependency-free JSON Schema validator for structured subagent outputs."""
    errors: List[str] = []
    if not isinstance(schema, dict):
        return errors

    stype = schema.get("type")
    if stype is not None:
        allowed = [stype] if isinstance(stype, str) else list(stype)
        if not any(_matches_type(value, t) for t in allowed):
            errors.append(f"{path}: expected type {allowed}, got {type(value).__name__}")
            return errors

    if "const" in schema and not _json_equal(value, schema["const"]):
        errors.append(f"{path}: value {value!r} != const {schema['const']!r}")

    if "enum" in schema and not _type_aware_in_enum(value, schema["enum"]):
        errors.append(f"{path}: value {value!r} not in enum {schema['enum']!r}")

    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if schema.get("minimum") is not None and value < schema["minimum"]:
            errors.append(f"{path}: {value} < minimum {schema['minimum']}")
        if schema.get("maximum") is not None and value > schema["maximum"]:
            errors.append(f"{path}: {value} > maximum {schema['maximum']}")
        if schema.get("exclusiveMinimum") is not None and value <= schema["exclusiveMinimum"]:
            errors.append(f"{path}: {value} <= exclusiveMinimum {schema['exclusiveMinimum']}")
        if schema.get("exclusiveMaximum") is not None and value >= schema["exclusiveMaximum"]:
            errors.append(f"{path}: {value} >= exclusiveMaximum {schema['exclusiveMaximum']}")

    if isinstance(value, str):
        if schema.get("minLength") is not None and len(value) < schema["minLength"]:
            errors.append(f"{path}: length {len(value)} < minLength {schema['minLength']}")
        if schema.get("maxLength") is not None and len(value) > schema["maxLength"]:
            errors.append(f"{path}: length {len(value)} > maxLength {schema['maxLength']}")
        if isinstance(schema.get("pattern"), str) and not re.search(schema["pattern"], value):
            errors.append(f"{path}: string does not match pattern {schema['pattern']!r}")

    if isinstance(value, list):
        if schema.get("minItems") is not None and len(value) < schema["minItems"]:
            errors.append(f"{path}: length {len(value)} < minItems {schema['minItems']}")
        if schema.get("maxItems") is not None and len(value) > schema["maxItems"]:
            errors.append(f"{path}: length {len(value)} > maxItems {schema['maxItems']}")
        if schema.get("uniqueItems") is True:
            for i in range(len(value)):
                for j in range(i + 1, len(value)):
                    if _json_equal(value[i], value[j]):
                        errors.append(f"{path}: duplicate items at [{i}] and [{j}] (uniqueItems=true)")
                        break
        item_schema = schema.get("items")
        if isinstance(item_schema, dict):
            for idx, elem in enumerate(value):
                errors.extend(validate_json_schema(elem, item_schema, f"{path}[{idx}]"))

    if isinstance(value, dict):
        if schema.get("minProperties") is not None and len(value) < schema["minProperties"]:
            errors.append(f"{path}: property count {len(value)} < minProperties {schema['minProperties']}")
        if schema.get("maxProperties") is not None and len(value) > schema["maxProperties"]:
            errors.append(f"{path}: property count {len(value)} > maxProperties {schema['maxProperties']}")
        req = schema.get("required") or []
        for key in req:
            if key not in value:
                errors.append(f"{path}: missing required key '{key}'")
        props = schema.get("properties")
        props = props if isinstance(props, dict) else {}
        addl = schema.get("additionalProperties", True)
        for key, val in value.items():
            if key in props:
                errors.extend(validate_json_schema(val, props[key], f"{path}.{key}"))
            elif addl is False:
                errors.append(f"{path}: unexpected additional property '{key}'")
            elif isinstance(addl, dict):
                errors.extend(validate_json_schema(val, addl, f"{path}.{key}"))

    if isinstance(schema.get("allOf"), list):
        for idx, sub in enumerate(schema["allOf"]):
            errors.extend(validate_json_schema(value, sub, f"{path}.allOf[{idx}]"))

    if isinstance(schema.get("anyOf"), list):
        if not any(len(validate_json_schema(value, sub, path)) == 0 for sub in schema["anyOf"]):
            errors.append(f"{path}: value did not match any schema in anyOf")

    if isinstance(schema.get("oneOf"), list):
        matches = sum(1 for sub in schema["oneOf"] if len(validate_json_schema(value, sub, path)) == 0)
        if matches != 1:
            errors.append(f"{path}: value matched {matches} schemas in oneOf (expected exactly 1)")

    return errors


def _reject_non_standard_float(token: str) -> None:
    raise ValueError(f"Non-standard JSON constant not allowed: {token}")


def _strip_json_fence(text: str) -> str:
    s = text.strip()
    m = re.match(r"^```(?:json)?\s*(.*?)\s*```$", s, re.DOTALL | re.IGNORECASE)
    return m.group(1).strip() if m else s


def extract_json_payload(raw_text: str) -> Tuple[Optional[Any], Optional[str]]:
    """Extracts JSON from line-anchored markers, inline markers (last-to-first), fences, or raw JSON."""
    if not isinstance(raw_text, str) or not raw_text.strip():
        return None, "Empty response text"

    candidates: List[str] = []

    line_start_re = re.compile(r"^\s*" + re.escape(JSON_START_MARKER) + r"\s*$", re.MULTILINE)
    line_end_re = re.compile(r"^\s*" + re.escape(JSON_END_MARKER) + r"\s*$", re.MULTILINE)
    line_starts = list(line_start_re.finditer(raw_text))
    line_ends = list(line_end_re.finditer(raw_text))
    if line_starts and line_ends:
        for s_m in reversed(line_starts):
            for e_m in reversed(line_ends):
                if e_m.start() > s_m.end():
                    candidates.append(_strip_json_fence(raw_text[s_m.end() : e_m.start()]))
                    break

    marker_pattern = re.compile(
        re.escape(JSON_START_MARKER) + r"\s*(.*?)\s*" + re.escape(JSON_END_MARKER),
        re.DOTALL,
    )
    for m in reversed(list(marker_pattern.finditer(raw_text))):
        candidates.append(_strip_json_fence(m.group(1)))

    last_start = raw_text.rfind(JSON_START_MARKER)
    last_end = raw_text.rfind(JSON_END_MARKER)
    if last_start != -1 and last_end > last_start:
        span = raw_text[last_start + len(JSON_START_MARKER) : last_end]
        candidates.append(_strip_json_fence(span))

    fence_matches = re.findall(r"```(?:json)?\s*(.*?)\s*```", raw_text, re.DOTALL | re.IGNORECASE)
    for fm in reversed(fence_matches):
        candidates.append(fm.strip())

    # 3. Raw text fallback
    candidates.append(raw_text.strip())

    last_err = "Could not parse JSON"
    seen: Set[str] = set()
    for cand in candidates:
        if not cand or cand in seen:
            continue
        seen.add(cand)
        try:
            return json.loads(cand, parse_constant=_reject_non_standard_float), None
        except (json.JSONDecodeError, ValueError) as exc:
            last_err = f"JSON decode error: {exc}"
    return None, last_err


def build_worker_prompt(
    job_id: str,
    label: str,
    prompt: str,
    schema: Optional[Dict[str, Any]],
    worktree_path: Optional[str],
    repo_dir: Optional[str],
    read_only: bool = False,
) -> str:
    parts = [
        f"[ultracode_job_id: {job_id} | label: {label}]",
        "You are an isolated worker subagent spawned by an ultracode workflow orchestration script.",
        "Your final output IS raw data consumed by the parent script, not a human-facing chat reply. Skip filler or acknowledgments.",
        "Complete ONLY the assigned task with high precision. Do not invent unverified facts. Do not spawn nested subagents.",
        "STRICT OUTPUT RULES: Always use absolute file paths. Include code snippets ONLY when exact text is load-bearing (do not recap code you merely read). Do NOT create report/summary/findings/analysis .md files; return all findings directly in your final output.",
    ]
    if read_only:
        parts.append(
            "READ-ONLY QUARANTINE MODE: Do NOT modify files, run mutating commands, or invoke side-effectful actions. Inspect and return structured findings only."
        )
    if worktree_path:
        parts.append(
            f"ISOLATED GIT WORKTREE: Perform ALL file reads and edits strictly inside `{worktree_path}`."
        )
    elif repo_dir:
        parts.append(
            f"PROJECT REPOSITORY ROOT: `{repo_dir}` (use absolute paths when accessing repository files)."
        )

    parts.append("\n--- TASK ---\n" + prompt.strip())

    if schema is not None:
        schema_str = json.dumps(schema, indent=2, ensure_ascii=False)
        parts.append(
            "\n--- REQUIRED STRUCTURED OUTPUT ---\n"
            f"Return your final answer as a single valid JSON value wrapped strictly between "
            f"the exact start line `{JSON_START_MARKER}` and end line `{JSON_END_MARKER}` "
            f"(no extra text inside the markers) matching this JSON Schema:\n"
            f"```json\n{schema_str}\n```"
        )
    return "\n".join(parts)


class Journal:
    """Append-only execution journal (`journal.jsonl`) with durable state & invalidation."""

    def __init__(self, path: Path):
        self.path = path
        self.results: Dict[str, Any] = {}
        self.failed: Dict[str, str] = {}
        self.in_flight: Set[str] = set()
        self.attempts: Dict[str, int] = {}
        self.conversations: Dict[str, str] = {}
        self.order: List[str] = []
        self.replayed_keys: Set[str] = set()
        self.total_retries: int = 0
        self.resume_invalidated: bool = False
        self._load()

    def _load(self) -> None:
        if not self.path.exists():
            return
        with self.path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                rtype = rec.get("type")
                if rtype == "resume_invalidated":
                    self.resume_invalidated = True
                    continue
                key = rec.get("key")
                if not key:
                    continue
                if rtype == "started":
                    if key not in self.order:
                        self.order.append(key)
                    if key not in self.results and key not in self.failed:
                        self.in_flight.add(key)
                    if rec.get("conversation_id"):
                        self.conversations[key] = rec["conversation_id"]
                elif rtype == "retry":
                    self.attempts[key] = rec.get("attempt", self.attempts.get(key, 0) + 1)
                    self.total_retries += 1
                    self.in_flight.add(key)
                    if rec.get("conversation_id"):
                        self.conversations[key] = rec["conversation_id"]
                elif rtype == "result":
                    self.results[key] = rec.get("result")
                    if rec.get("replayed"):
                        self.replayed_keys.add(key)
                    self.failed.pop(key, None)
                    self.in_flight.discard(key)
                    if key not in self.order:
                        self.order.append(key)
                elif rtype == "failed":
                    self.failed[key] = rec.get("error", "agent failed")
                    self.results.pop(key, None)
                    self.in_flight.discard(key)
                    if key not in self.order:
                        self.order.append(key)

    def append(self, record: Dict[str, Any]) -> None:
        record = dict(record)
        record.setdefault("ts", int(time.time() * 1000))
        with self.path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")
        rtype = record.get("type")
        if rtype == "resume_invalidated":
            self.resume_invalidated = True
            return
        key = record.get("key")
        if not key:
            return
        if rtype == "result":
            self.results[key] = record.get("result")
            if record.get("replayed"):
                self.replayed_keys.add(key)
            self.failed.pop(key, None)
            self.in_flight.discard(key)
            if key not in self.order:
                self.order.append(key)
        elif rtype == "failed":
            self.failed[key] = record.get("error", "agent failed")
            self.results.pop(key, None)
            self.in_flight.discard(key)
            if key not in self.order:
                self.order.append(key)
        elif rtype == "retry":
            self.attempts[key] = record.get("attempt", self.attempts.get(key, 0) + 1)
            self.total_retries += 1
            self.in_flight.add(key)
            if record.get("conversation_id"):
                self.conversations[key] = record["conversation_id"]
        elif rtype == "started":
            if key not in self.order:
                self.order.append(key)
            if key not in self.results and key not in self.failed:
                self.in_flight.add(key)
            if record.get("conversation_id"):
                self.conversations[key] = record["conversation_id"]


class BudgetTracker:
    def __init__(
        self,
        max_total_agents: int,
        max_concurrent: int,
        size_guideline: str,
        initial_used: int = 0,
    ):
        self.max_total_agents = max_total_agents
        self.max_concurrent = max_concurrent
        self.size_guideline = size_guideline
        self.initial_used = initial_used
        self.dispatched_count = 0
        self.cache_hits = 0

    def used(self) -> int:
        return self.initial_used + self.dispatched_count

    def remaining(self) -> int:
        return max(0, self.max_total_agents - self.used())


class WorkflowContext:
    """Runtime API injected into user `workflow.py`'s `run(wf)` function."""

    def __init__(
        self,
        run_dir: Path,
        args: Any,
        journal: Journal,
        config: Dict[str, Any],
        resume_journal: Optional[Journal] = None,
    ):
        self.run_dir = run_dir
        self.args = args
        self.journal = journal
        self.resume_journal = resume_journal
        self.config = config
        self.current_phase = "Default"
        self.logs: List[str] = []
        initial_used = len(journal.results) + len(journal.failed) + len(journal.in_flight)
        self.budget = BudgetTracker(
            max_total_agents=config.get("max_total_agents", DEFAULT_MAX_TOTAL_AGENTS),
            max_concurrent=config.get("max_concurrent", DEFAULT_MAX_CONCURRENT),
            size_guideline=config.get("size_guideline", "medium"),
            initial_used=initial_used,
        )
        self._key_occurrences: Dict[str, int] = {}
        self._scope_stack: List[str] = []
        self._seen_in_replay: int = 0

    def phase(self, title: str) -> None:
        self.current_phase = title
        self.log(f"[Phase] {title}")

    def log(self, message: str) -> None:
        self.logs.append(message)

    def _next_occurrence(self, base_sig: str) -> int:
        occ = self._key_occurrences.get(base_sig, 0)
        self._key_occurrences[base_sig] = occ + 1
        return occ

    def _make_job_spec(
        self,
        key: str,
        prompt: str,
        label: str,
        phase: str,
        schema: Optional[Dict[str, Any]],
        role: str,
        isolation: Optional[str],
        max_retries: int,
        model_hint: Optional[str],
        read_only: bool = False,
    ) -> Dict[str, Any]:
        worktree_path = None
        if isolation == "worktree":
            wt_name = re.sub(r"[^a-zA-Z0-9_-]", "-", label or key[3:15])[:32]
            worktree_path = str(self.run_dir / "worktrees" / f"{wt_name}-{key[3:15]}")

        eff_label = label or key[3:11]
        return {
            "job_id": key,
            "label": eff_label,
            "role": role,
            "phase": phase,
            "raw_prompt": prompt,
            "schema": schema,
            "isolation": isolation,
            "worktree_path": worktree_path,
            "max_retries": max_retries,
            "model_hint": model_hint,
            "worker_prompt": build_worker_prompt(
                job_id=key,
                label=eff_label,
                prompt=prompt,
                schema=schema,
                worktree_path=worktree_path,
                repo_dir=self.config.get("repo_dir"),
                read_only=read_only,
            ),
        }

    def _invalidate_resume_prefix(self, reason: str) -> None:
        if not self.journal.resume_invalidated:
            self.journal.append({"type": "resume_invalidated", "reason": reason})

    def memo(self, key_name: str, fn: Callable[[], Any]) -> Any:
        """Durable local-execution memoization: runs fn() once and replays from journal.jsonl."""
        scope_path = "/".join(self._scope_stack)
        digest = hashlib.sha256(canonical_json({"memo": key_name, "sc": scope_path}).encode("utf-8")).hexdigest()
        key = f"memo:{digest}"
        if key in self.journal.results:
            return self.journal.results[key]
        if self.resume_journal is not None and not self.journal.resume_invalidated:
            if key in self.resume_journal.results:
                val = self.resume_journal.results[key]
                self.journal.append({"type": "result", "key": key, "result": val, "replayed": True})
                return val
            self._invalidate_resume_prefix(f"memo_diverged at {key_name}")
        val = fn()
        self.journal.append({"type": "result", "key": key, "result": val})
        return val

    def worktree_paths(self) -> List[Dict[str, str]]:
        """Returns structured [{job_id, label, worktree_path}] for all created worktrees in this run."""
        mp = self.run_dir / "worktrees.json"
        if not mp.exists():
            return []
        data = json.loads(mp.read_text(encoding="utf-8"))
        out = []
        for entry in data:
            if isinstance(entry, dict):
                out.append(entry)
            elif isinstance(entry, str):
                out.append({"job_id": "", "label": Path(entry).name, "worktree_path": entry})
        return out

    def worktree_for(self, label: str) -> Optional[str]:
        """Returns the isolated worktree path created for a given agent label, if any."""
        for entry in self.worktree_paths():
            if entry.get("label") == label:
                return entry.get("worktree_path")
        return None

    def agent(
        self,
        prompt: str,
        *,
        label: str = "",
        phase: Optional[str] = None,
        schema: Optional[Dict[str, Any]] = None,
        role: Optional[str] = None,
        isolation: Optional[str] = None,
        max_retries: int = DEFAULT_MAX_RETRIES,
        model_hint: Optional[str] = None,
        read_only: bool = False,
    ) -> Any:
        if isolation not in (None, "worktree"):
            raise WorkflowError(f"Unsupported isolation mode '{isolation}'. Allowed: None, 'worktree'.")
        if schema is not None:
            contradictions = check_schema_contradictions(schema)
            if contradictions:
                raise WorkflowError(
                    f"Schema contradiction in agent '{label}': {'; '.join(contradictions)}"
                )

        eff_phase = phase or self.current_phase
        eff_role = role.strip() if isinstance(role, str) and role.strip() else humanize_role(label)
        scope_path = "/".join(self._scope_stack)
        base_sig = hashlib.sha256(
            canonical_json(
                {"p": prompt, "s": schema, "r": eff_role, "i": isolation, "m": model_hint, "sc": scope_path}
            ).encode("utf-8")
        ).hexdigest()
        occ = self._next_occurrence(base_sig)
        key = compute_call_key(
            prompt, schema, f"{eff_role}@{scope_path}" if scope_path else eff_role, isolation, model_hint, occ
        )

        self._seen_in_replay += 1
        if self._seen_in_replay > self.budget.max_total_agents:
            raise BudgetExceededError(
                f"Exceeded max_total_agents ({self.budget.max_total_agents})"
            )

        # 1. Live results in current run's journal always win
        if key in self.journal.results:
            self.budget.cache_hits += 1
            return self.journal.results[key]

        if key in self.journal.failed:
            raise AgentFailedError(
                f"Agent '{label or key[:12]}' failed: {self.journal.failed[key]}"
            )

        # 2. Read-only resume cache lookup (until prefix diverges or hits a prior failure)
        if self.resume_journal is not None and not self.journal.resume_invalidated:
            if key in self.resume_journal.results and key not in self.resume_journal.failed:
                # Materialize accepted prefix cache hit into current run's journal
                res_val = self.resume_journal.results[key]
                self.journal.append({"type": "result", "key": key, "result": res_val, "replayed": True})
                self.budget.cache_hits += 1
                return res_val
            else:
                reason = "prior_failed" if key in self.resume_journal.failed else "prefix_diverged"
                self._invalidate_resume_prefix(f"{reason} at {key}")

        # 3. If already in-flight (started, awaiting ingest), do NOT re-emit duplicate dispatch
        if key in self.journal.in_flight:
            raise _PendingBatch(jobs=[], in_flight=[key])

        self.budget.dispatched_count += 1
        job = self._make_job_spec(
            key=key,
            prompt=prompt,
            label=label,
            phase=eff_phase,
            schema=schema,
            role=eff_role,
            isolation=isolation,
            max_retries=max_retries,
            model_hint=model_hint,
            read_only=read_only,
        )
        raise _PendingBatch(jobs=[job])

    def parallel(self, thunks: List[Callable[[], Any]]) -> List[Any]:
        """Synchronization barrier: runs all thunks, collects pending jobs, maps AgentFailedError to None."""
        if len(thunks) > MAX_ITEMS_PER_COLLECTION:
            raise WorkflowError(
                f"parallel() received {len(thunks)} items (limit: {MAX_ITEMS_PER_COLLECTION})"
            )
        results: List[Any] = []
        pending_jobs: List[Dict[str, Any]] = []
        in_flight_ids: List[str] = []
        seen_ids: Set[str] = set()

        for slot_idx, thunk in enumerate(thunks):
            self._scope_stack.append(f"par:{slot_idx}")
            try:
                results.append(thunk())
            except _PendingBatch as pb:
                for job in pb.jobs:
                    if job["job_id"] not in seen_ids:
                        seen_ids.add(job["job_id"])
                        pending_jobs.append(job)
                in_flight_ids.extend(pb.in_flight)
                results.append(None)
            except AgentFailedError as exc:
                self.log(f"[parallel] slot failed -> None: {exc}")
                results.append(None)
            finally:
                self._scope_stack.pop()

        if pending_jobs or in_flight_ids:
            avail = max(0, self.budget.max_concurrent - len(in_flight_ids))
            raise _PendingBatch(pending_jobs[:avail], in_flight=in_flight_ids)
        return results

    def pipeline(self, items: List[Any], *stages: Callable[..., Any]) -> List[Any]:
        """Wave-batched multi-stage streaming: advances completed items while tracking in-flight siblings."""
        if len(items) > MAX_ITEMS_PER_COLLECTION:
            raise WorkflowError(
                f"pipeline() received {len(items)} items (limit: {MAX_ITEMS_PER_COLLECTION})"
            )
        results: List[Any] = []
        pending_jobs: List[Dict[str, Any]] = []
        in_flight_ids: List[str] = []
        seen_ids: Set[str] = set()

        for idx, orig_item in enumerate(items):
            val = orig_item
            item_pending = False
            for stage_idx, stage_fn in enumerate(stages):
                self._scope_stack.append(f"pipe:{idx}:{stage_idx}")
                try:
                    val = stage_fn(val, orig_item, idx)
                except _PendingBatch as pb:
                    for job in pb.jobs:
                        if job["job_id"] not in seen_ids:
                            seen_ids.add(job["job_id"])
                            pending_jobs.append(job)
                    in_flight_ids.extend(pb.in_flight)
                    item_pending = True
                    break
                except AgentFailedError as exc:
                    self.log(f"[pipeline] item {idx} failed -> None: {exc}")
                    val = None
                    break
                finally:
                    self._scope_stack.pop()
            results.append(None if item_pending else val)

        if pending_jobs or in_flight_ids:
            avail = max(0, self.budget.max_concurrent - len(in_flight_ids))
            raise _PendingBatch(pending_jobs[:avail], in_flight=in_flight_ids)
        return results

    @staticmethod
    def dedupe_by_key(items: List[Any], key_fn: Callable[[Any], str]) -> List[Any]:
        seen = set()
        out = []
        for item in items:
            k = key_fn(item)
            if k not in seen:
                seen.add(k)
                out.append(item)
        return out

    @staticmethod
    def majority_vote(
        verdicts: List[Any],
        predicate: Callable[[Any], bool],
        threshold: Optional[int] = None,
    ) -> bool:
        valid = [v for v in verdicts if v is not None]
        if not valid:
            return False
        votes = sum(1 for v in valid if predicate(v))
        needed = threshold if threshold is not None else (len(valid) // 2 + 1)
        return votes >= needed


def load_workflow_module(workflow_path: Path):
    spec = importlib.util.spec_from_file_location("ultracode_user_workflow", str(workflow_path))
    if spec is None or spec.loader is None:
        raise WorkflowError(f"Unable to load workflow module: {workflow_path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    meta = getattr(mod, "META", None)
    if not isinstance(meta, dict) or not meta.get("name") or not meta.get("description"):
        raise WorkflowError("workflow.py must define META dict with 'name' and 'description'")
    if not callable(getattr(mod, "run", None)):
        raise WorkflowError("workflow.py must define a callable run(wf) function")
    return mod


def ensure_worktrees_for_jobs(run_dir: Path, jobs: List[Dict[str, Any]], repo_dir: Optional[str]) -> None:
    manifest_path = run_dir / "worktrees.json"
    created: List[str] = []
    if manifest_path.exists():
        created = json.loads(manifest_path.read_text(encoding="utf-8"))

    try:
        for job in jobs:
            wt_path = job.get("worktree_path")
            if not wt_path:
                continue
            if not repo_dir:
                raise WorkflowError(
                    f"Job '{job['label']}' requested isolation='worktree' but --repo-dir was not provided at init."
                )
            p = Path(wt_path)
            if p.exists():
                if (p / ".git").exists():
                    continue
                raise WorkflowError(f"Worktree path already exists but is not a git worktree: {wt_path}")
            p.parent.mkdir(parents=True, exist_ok=True)
            res = subprocess.run(
                ["git", "-C", repo_dir, "worktree", "add", "--detach", str(p), "HEAD"],
                capture_output=True,
                text=True,
            )
            if res.returncode != 0:
                raise WorkflowError(f"Failed to create git worktree at {wt_path}: {res.stderr.strip()}")
            existing_paths = {e["worktree_path"] if isinstance(e, dict) else e for e in created}
            if str(p) not in existing_paths:
                created.append({"job_id": job["job_id"], "label": job["label"], "worktree_path": str(p)})
    finally:
        if created:
            manifest_path.write_text(json.dumps(created, indent=2), encoding="utf-8")


def _load_pending_map(run_dir: Path) -> Dict[str, Dict[str, Any]]:
    pending_path = run_dir / "pending_batch.json"
    if not pending_path.exists():
        return {}
    data = json.loads(pending_path.read_text(encoding="utf-8"))
    if isinstance(data, list):
        return {j["job_id"]: j for j in data}
    if isinstance(data, dict):
        return data
    return {}


def _save_pending_map(run_dir: Path, pending_map: Dict[str, Dict[str, Any]]) -> None:
    pending_path = run_dir / "pending_batch.json"
    if not pending_map:
        if pending_path.exists():
            pending_path.unlink()
        return
    pending_path.write_text(
        json.dumps(list(pending_map.values()), indent=2, ensure_ascii=False), encoding="utf-8"
    )


def _public_job_view(job: Dict[str, Any]) -> Dict[str, Any]:
    """Concise stdout view omitting duplicated schema/raw_prompt (retained in pending_batch.json)."""
    return {
        "job_id": job["job_id"],
        "label": job["label"],
        "role": job["role"],
        "phase": job["phase"],
        "isolation": job["isolation"],
        "worktree_path": job["worktree_path"],
        "max_retries": job["max_retries"],
        "model_hint": job["model_hint"],
        "worker_prompt": job["worker_prompt"],
    }


def run_step(run_dir: Path) -> Dict[str, Any]:
    config = json.loads((run_dir / "config.json").read_text(encoding="utf-8"))
    wf_args = json.loads((run_dir / "args.json").read_text(encoding="utf-8"))
    journal = Journal(run_dir / "journal.jsonl")
    resume_journal = None
    if config.get("resume_source") and not journal.resume_invalidated:
        rs_path = Path(config["resume_source"])
        if rs_path.exists():
            resume_journal = Journal(rs_path)

    mod = load_workflow_module(run_dir / "workflow.py")
    wf = WorkflowContext(
        run_dir=run_dir,
        args=wf_args,
        journal=journal,
        config=config,
        resume_journal=resume_journal,
    )
    start_ms = int(time.time() * 1000)

    try:
        final_result = mod.run(wf)
    except _PendingBatch as pb:
        ensure_worktrees_for_jobs(run_dir, pb.jobs, config.get("repo_dir"))
        pending_map = _load_pending_map(run_dir)
        for job in pb.jobs:
            journal.append({"type": "started", "key": job["job_id"], "label": job["label"]})
            pending_map[job["job_id"]] = job
        _save_pending_map(run_dir, pending_map)

        total_so_far = len(journal.results) + len(journal.failed) + len(journal.in_flight)
        warning = None
        if config["size_guideline"] != "unrestricted" and total_so_far > config["size_limit"]:
            warning = (
                f"Projected agents ({total_so_far}) exceed size_guideline "
                f"'{config['size_guideline']}' ({config['size_limit']})."
            )
        elif total_so_far > LARGE_WORKFLOW_WARNING_THRESHOLD and config["size_guideline"] != "unrestricted":
            warning = f"Large workflow warning: {total_so_far} agents scheduled."

        status = "DISPATCH_NEEDED" if pb.jobs else "AWAITING_IN_FLIGHT"
        return {
            "status": status,
            "run_id": config["run_id"],
            "phase": wf.current_phase,
            "batch_size": len(pb.jobs),
            "in_flight_ids": pb.in_flight,
            "completed_count": len(journal.results),
            "failed_count": len(journal.failed),
            "cache_hits": wf.budget.cache_hits,
            "warning": warning,
            "logs": wf.logs[-10:],
            "jobs": [_public_job_view(j) for j in pb.jobs],
        }
    except Exception as exc:
        err_state = {
            "status": "FAILED",
            "run_id": config["run_id"],
            "error": str(exc),
            "traceback": traceback.format_exc(),
            "logs": wf.logs,
        }
        (run_dir / "workflow-final-state.json").write_text(
            json.dumps(err_state, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return err_state

    duration_ms = int(time.time() * 1000) - config.get("created_at", start_ms)
    final_state = {
        "status": "COMPLETED",
        "run_id": config["run_id"],
        "name": config["name"],
        "result": final_result,
        "usage": {
            "completed_agents": sum(1 for k in journal.results if not k.startswith("memo:")),
            "failed_agents": len(journal.failed),
            "resume_cache_hits": sum(1 for k in journal.replayed_keys if not k.startswith("memo:")),
            "total_retries": journal.total_retries,
            "total_spawns": sum(1 for k in journal.results if not k.startswith("memo:") and k not in journal.replayed_keys) + len(journal.failed) + journal.total_retries,
            "memo_entries": sum(1 for k in journal.results if k.startswith("memo:")),
            "duration_ms": duration_ms,
        },
        "logs": wf.logs,
    }
    (run_dir / "workflow-final-state.json").write_text(
        json.dumps(final_state, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return final_state


def cmd_init(args: argparse.Namespace) -> None:
    wf_src = Path(args.workflow).resolve()
    if not wf_src.exists():
        raise WorkflowError(f"Workflow file not found: {wf_src}")

    mod = load_workflow_module(wf_src)
    meta = mod.META

    schema_errors: List[str] = []
    for attr_name in dir(mod):
        if attr_name.endswith("_SCHEMA"):
            val = getattr(mod, attr_name)
            if isinstance(val, dict):
                schema_errors.extend(check_schema_contradictions(val, attr_name))
    if schema_errors:
        print(json.dumps({"status": "PREFLIGHT_ERROR", "errors": schema_errors}, indent=2))
        sys.exit(1)

    meta_name = meta["name"]
    run_id = args.run_id or f"wf_{hashlib.sha256(f'{meta_name}-{time.time()}'.encode()).hexdigest()[:10]}"
    run_dir = Path(args.run_dir).resolve() if args.run_dir else Path.cwd() / "artifacts" / "ultracode" / run_id
    if run_dir.exists() and any((run_dir / f).exists() for f in ("journal.jsonl", "pending_batch.json")):
        if not args.overwrite:
            raise WorkflowError(
                f"Run directory already contains active/prior state: {run_dir}. Use a new --run-dir, pass --resume, or pass --overwrite."
            )
        if (run_dir / "worktrees.json").exists():
            raise WorkflowError(f"Cannot --overwrite {run_dir} while uncleaned worktrees.json exists. Run `cleanup` first.")
        for stale in ("journal.jsonl", "pending_batch.json", "workflow-final-state.json"):
            (run_dir / stale).unlink(missing_ok=True)
    run_dir.mkdir(parents=True, exist_ok=True)

    wf_dest = run_dir / "workflow.py"
    if wf_src != wf_dest:
        wf_dest.write_text(wf_src.read_text(encoding="utf-8"), encoding="utf-8")

    wf_args: Any = {}
    if args.args:
        if os.path.exists(args.args):
            wf_args = json.loads(Path(args.args).read_text(encoding="utf-8"))
        else:
            wf_args = json.loads(args.args)
    (run_dir / "args.json").write_text(json.dumps(wf_args, indent=2, ensure_ascii=False), encoding="utf-8")

    resume_source = None
    resumed_available = 0
    if args.resume:
        old_journal_path = Path(args.resume).resolve() / "journal.jsonl"
        if not old_journal_path.exists():
            raise WorkflowError(f"Resume journal not found: {old_journal_path}")
        old_j = Journal(old_journal_path)
        resume_source = str(old_journal_path)
        resumed_available = len(old_j.results)

    config = {
        "run_id": run_id,
        "name": meta["name"],
        "description": meta["description"],
        "phases": meta.get("phases", []),
        "size_guideline": args.size,
        "size_limit": SIZE_GUIDELINES[args.size],
        "max_concurrent": max(1, min(256, args.max_concurrent)),
        "max_total_agents": max(1, min(DEFAULT_MAX_TOTAL_AGENTS, args.max_total_agents)),
        "repo_dir": str(Path(args.repo_dir).resolve()) if args.repo_dir else None,
        "created_at": int(time.time() * 1000),
        "resume_source": resume_source,
    }
    (run_dir / "config.json").write_text(json.dumps(config, indent=2, ensure_ascii=False), encoding="utf-8")

    if args.step:
        out = run_step(run_dir)
        out["run_dir"] = str(run_dir)
        print(json.dumps(out, indent=2, ensure_ascii=False))
    else:
        print(
            json.dumps(
                {
                    "status": "INITIALIZED",
                    "run_id": run_id,
                    "run_dir": str(run_dir),
                    "meta": meta,
                    "size_guideline": args.size,
                    "size_limit": SIZE_GUIDELINES[args.size],
                    "resumed_available": resumed_available,
                },
                indent=2,
                ensure_ascii=False,
            )
        )


def cmd_step(args: argparse.Namespace) -> None:
    out = run_step(Path(args.run_dir).resolve())
    print(json.dumps(out, indent=2, ensure_ascii=False))


def cmd_ingest(args: argparse.Namespace) -> None:
    run_dir = Path(args.run_dir).resolve()
    journal = Journal(run_dir / "journal.jsonl")
    pending_map = _load_pending_map(run_dir)
    if not pending_map:
        raise WorkflowError("No pending jobs found in pending_batch.json. Run `step` first.")

    if args.results == "-":
        raw_results = json.loads(sys.stdin.read())
    else:
        raw_results = json.loads(Path(args.results).read_text(encoding="utf-8"))

    if not isinstance(raw_results, dict):
        raise WorkflowError("Results payload must be a JSON object mapping job_id -> result dict")

    unknown_ids = [jid for jid in raw_results.keys() if jid not in pending_map and jid not in journal.results and jid not in journal.failed]
    if unknown_ids:
        raise WorkflowError(f"Unknown job_id(s) not in pending batch: {unknown_ids}")

    for jid, payload in raw_results.items():
        if not isinstance(payload, dict):
            raise WorkflowError(f"Result entry for '{jid}' must be a JSON object")
        if not payload.get("failed") and not isinstance(payload.get("text", ""), str):
            raise WorkflowError(f"Result 'text' for '{jid}' must be a string")

    retries: List[Dict[str, Any]] = []
    accepted: List[str] = []
    failed: List[str] = []
    skipped_already_resolved: List[str] = []

    for job_id, payload in raw_results.items():
        if not isinstance(payload, dict):
            raise WorkflowError(f"Result entry for '{job_id}' must be a JSON object")

        if job_id in journal.results or job_id in journal.failed:
            skipped_already_resolved.append(job_id)
            pending_map.pop(job_id, None)
            continue

        job = pending_map.get(job_id)
        if not job:
            continue

        conv_id = payload.get("conversation_id", "")
        if payload.get("failed"):
            err_msg = str(payload.get("error", "subagent failed or stopped"))
            journal.append({"type": "failed", "key": job_id, "error": err_msg, "conversation_id": conv_id})
            failed.append(job_id)
            pending_map.pop(job_id, None)
            continue

        raw_text = payload.get("text", "")
        if not isinstance(raw_text, str):
            raise WorkflowError(f"Result 'text' for '{job_id}' must be a string")

        schema = job.get("schema")
        if schema is None:
            journal.append({"type": "result", "key": job_id, "result": raw_text, "conversation_id": conv_id})
            accepted.append(job_id)
            pending_map.pop(job_id, None)
            continue

        parsed, parse_err = extract_json_payload(raw_text)
        val_errors = [parse_err] if parse_err else validate_json_schema(parsed, schema)

        if not val_errors:
            journal.append({"type": "result", "key": job_id, "result": parsed, "conversation_id": conv_id})
            accepted.append(job_id)
            pending_map.pop(job_id, None)
            continue

        attempt = journal.attempts.get(job_id, 0) + 1
        max_retries = job.get("max_retries", DEFAULT_MAX_RETRIES)
        if attempt > max_retries:
            err_msg = f"Schema validation failed after {max_retries} retries ({attempt} attempts): {'; '.join(val_errors)}"
            journal.append({"type": "failed", "key": job_id, "error": err_msg, "conversation_id": conv_id})
            failed.append(job_id)
            pending_map.pop(job_id, None)
        else:
            journal.append(
                {
                    "type": "retry",
                    "key": job_id,
                    "attempt": attempt,
                    "errors": val_errors,
                    "conversation_id": conv_id,
                }
            )
            repair_prompt = (
                "Your previous output failed JSON Schema validation with these errors:\n- "
                + "\n- ".join(val_errors)
                + f"\n\nReturn ONLY a corrected valid JSON value wrapped strictly between "
                f"`{JSON_START_MARKER}` and `{JSON_END_MARKER}`."
            )
            snippet = raw_text[-1200:] if len(raw_text) > 1200 else raw_text
            retry_worker_prompt = (
                job["worker_prompt"]
                + "\n\n--- PREVIOUS INVALID OUTPUT (FIX THESE ERRORS) ---\n"
                + f"Previous output excerpt:\n{snippet}\n\n"
                + "Validation errors:\n- "
                + "\n- ".join(val_errors)
            )
            retries.append(
                {
                    "job_id": job_id,
                    "label": job["label"],
                    "role": job["role"],
                    "worktree_path": job.get("worktree_path"),
                    "conversation_id": conv_id,
                    "attempt": attempt,
                    "max_retries": max_retries,
                    "errors": val_errors,
                    "repair_prompt": repair_prompt,
                    "retry_worker_prompt": retry_worker_prompt,
                }
            )

    _save_pending_map(run_dir, pending_map)
    still_pending = list(pending_map.keys())

    if retries:
        print(
            json.dumps(
                {
                    "status": "RETRY_NEEDED",
                    "accepted": accepted,
                    "failed": failed,
                    "skipped_already_resolved": skipped_already_resolved,
                    "still_pending_job_ids": still_pending,
                    "retries": retries,
                },
                indent=2,
                ensure_ascii=False,
            )
        )
        return

    if args.step:
        out = run_step(run_dir)
        out["ingested_accepted"] = accepted
        out["ingested_failed"] = failed
        out["skipped_already_resolved"] = skipped_already_resolved
        out["still_pending_job_ids"] = still_pending
        print(json.dumps(out, indent=2, ensure_ascii=False))
    else:
        print(
            json.dumps(
                {
                    "status": "INGESTED",
                    "accepted": accepted,
                    "failed": failed,
                    "skipped_already_resolved": skipped_already_resolved,
                    "still_pending_job_ids": still_pending,
                },
                indent=2,
                ensure_ascii=False,
            )
        )


def cmd_cleanup(args: argparse.Namespace) -> None:
    run_dir = Path(args.run_dir).resolve()
    config = json.loads((run_dir / "config.json").read_text(encoding="utf-8"))
    repo_dir = config.get("repo_dir")
    manifest_path = run_dir / "worktrees.json"
    removed: List[str] = []
    errors: List[str] = []

    if manifest_path.exists() and repo_dir:
        paths = json.loads(manifest_path.read_text(encoding="utf-8"))
        remaining: List[str] = []
        for entry in paths:
            wt = entry["worktree_path"] if isinstance(entry, dict) else entry
            res = subprocess.run(
                ["git", "-C", repo_dir, "worktree", "remove", "--force", wt],
                capture_output=True,
                text=True,
            )
            if res.returncode == 0:
                removed.append(wt)
            else:
                errors.append(f"{wt}: {res.stderr.strip()}")
                remaining.append(entry)
        subprocess.run(["git", "-C", repo_dir, "worktree", "prune"], capture_output=True, text=True)
        if remaining:
            manifest_path.write_text(json.dumps(remaining, indent=2), encoding="utf-8")
        else:
            manifest_path.unlink(missing_ok=True)

    print(json.dumps({"status": "CLEANED", "removed_worktrees": removed, "errors": errors}, indent=2))


def cmd_status(args: argparse.Namespace) -> None:
    run_dir = Path(args.run_dir).resolve()
    config = json.loads((run_dir / "config.json").read_text(encoding="utf-8"))
    journal = Journal(run_dir / "journal.jsonl")
    final_path = run_dir / "workflow-final-state.json"
    final_status = None
    if final_path.exists():
        final_status = json.loads(final_path.read_text(encoding="utf-8")).get("status")
    print(
        json.dumps(
            {
                "run_id": config["run_id"],
                "name": config["name"],
                "final_status": final_status,
                "completed_agents": len(journal.results),
                "failed_agents": len(journal.failed),
                "in_flight_agents": len(journal.in_flight),
                "resume_invalidated": journal.resume_invalidated,
                "size_guideline": config["size_guideline"],
            },
            indent=2,
            ensure_ascii=False,
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Ultracode deterministic workflow engine")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init", help="Initialize and pre-flight validate a workflow run")
    p_init.add_argument("--workflow", required=True, help="Path to workflow.py")
    p_init.add_argument("--args", default=None, help="JSON string or path to JSON args file")
    p_init.add_argument("--run-dir", default=None, help="Run directory path")
    p_init.add_argument("--run-id", default=None, help="Explicit run ID")
    p_init.add_argument("--size", choices=list(SIZE_GUIDELINES.keys()), default="medium")
    p_init.add_argument("--max-concurrent", type=int, default=DEFAULT_MAX_CONCURRENT)
    p_init.add_argument("--max-total-agents", type=int, default=DEFAULT_MAX_TOTAL_AGENTS)
    p_init.add_argument("--repo-dir", default=None, help="Git repo root (required for isolation='worktree')")
    p_init.add_argument("--resume", default=None, help="Prior run directory to replay cached prefix from")
    p_init.add_argument("--overwrite", action="store_true", help="Clear prior journal/pending state if --run-dir exists")
    p_init.add_argument("--step", action="store_true", help="Immediately run first step after init")
    p_init.set_defaults(func=cmd_init)

    p_step = sub.add_parser("step", help="Replay workflow and emit next batch or final result")
    p_step.add_argument("--run-dir", required=True)
    p_step.set_defaults(func=cmd_step)

    p_ing = sub.add_parser("ingest", help="Ingest subagent results, validate schemas, optionally step")
    p_ing.add_argument("--run-dir", required=True)
    p_ing.add_argument("--results", required=True, help="Path to JSON map or '-' for stdin")
    p_ing.add_argument("--step", action="store_true", help="Immediately advance to next step if no retries")
    p_ing.set_defaults(func=cmd_ingest)

    p_cln = sub.add_parser("cleanup", help="Remove detached git worktrees created by a run")
    p_cln.add_argument("--run-dir", required=True)
    p_cln.set_defaults(func=cmd_cleanup)

    p_st = sub.add_parser("status", help="Show workflow run status")
    p_st.add_argument("--run-dir", required=True)
    p_st.set_defaults(func=cmd_status)

    parsed = parser.parse_args()
    try:
        parsed.func(parsed)
    except WorkflowError as exc:
        print(json.dumps({"status": "ERROR", "error": str(exc)}, indent=2))
        sys.exit(1)


if __name__ == "__main__":
    main()
