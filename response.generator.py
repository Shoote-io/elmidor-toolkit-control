#!/usr/bin/env python3
# ============================================================
# KAYA / ELMIDOR NEXUS
# RESPONSE GENERATOR
# ============================================================

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

VERSION = "1.1.0"
SCHEMA_VERSION = "1.0.0"
DEFAULT_INPUT = Path("SYSTEM/RESPONSE/outcomes/notification-candidates.jsonl")
DEFAULT_TEMPLATES = Path("SYSTEM/RESPONSE/templates/templates.json")
DEFAULT_OUTPUT = Path("SYSTEM/RESPONSE/output")
MAX_MESSAGE_CHARS = 2000
MAX_EVIDENCE_ITEMS = 12

SECRET_PATTERNS = [
    re.compile(r"(?i)((?:access|refresh)[_-]?token\s*[:=]\s*)[^\s,;\"']+"),
    re.compile(r"(?i)((?:page_access_token|client_secret|password|api[_-]?key)\s*[:=]\s*)[^\s,;\"']+"),
    re.compile(r"(?i)(authorization\s*[:=]\s*bearer\s+)[^\s,;\"']+"),
    re.compile(r"(?i)(\bbearer\s+)[A-Za-z0-9._~+/-]+=*"),
    re.compile(r"-----BEGIN [^-]*PRIVATE KEY-----.*?-----END [^-]*PRIVATE KEY-----", re.I | re.S),
]
PLACEHOLDER_RE = re.compile(r"\{([a-zA-Z][a-zA-Z0-9_]*)\}")

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

def stable_id(prefix: str, value: str, length: int = 24) -> str:
    digest = hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()[:length]
    return f"{prefix}-{digest}"

def redact(value: Any) -> str:
    text = "" if value is None else str(value)
    for pattern in SECRET_PATTERNS:
        if pattern.groups:
            text = pattern.sub(lambda m: (m.group(1) or "") + "[REDACTED]", text)
        else:
            text = pattern.sub("[REDACTED]", text)
    return text.strip()

def clean_text(value: Any, limit: int = 500) -> str:
    text = redact(value)
    text = re.sub(r"[\x00-\x08\x0b\x0c\x0e-\x1f]", " ", text)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text).strip()
    return text[:limit]

def read_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8-sig") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f"JSON root must be an object: {path}")
    return data

def read_jsonl(path: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    if not path.is_file():
        raise FileNotFoundError(f"Notification input not found: {path}")
    records: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8-sig") as f:
        for line_no, line in enumerate(f, 1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
                if isinstance(item, dict):
                    records.append(item)
                else:
                    errors.append({"line": line_no, "error": "JSONL_RECORD_NOT_OBJECT"})
            except json.JSONDecodeError as exc:
                errors.append({"line": line_no, "error": "INVALID_JSON", "detail": str(exc)})
    return records, errors

def atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=path.stem + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            json.dump(value, f, ensure_ascii=False, indent=2)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise

def append_jsonl(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as f:
        f.write(json.dumps(value, ensure_ascii=False, separators=(",", ":")) + "\n")
        f.flush()
        os.fsync(f.fileno())

def walk_dict(value: Any, depth: int = 0):
    if depth > 10:
        return
    if isinstance(value, dict):
        for k, v in value.items():
            yield str(k).lower(), v
            yield from walk_dict(v, depth + 1)
    elif isinstance(value, list):
        for v in value:
            yield from walk_dict(v, depth + 1)

def resolve_root(context_path: Path | None) -> Path:
    env_root = os.environ.get("NEXUS_ROOT") or os.environ.get("KAYA_ROOT")
    if env_root:
        return Path(env_root).expanduser().resolve()
    if context_path and context_path.is_file():
        try:
            data = read_json(context_path)
            for key, value in walk_dict(data):
                if key in {"runtime_root", "kaya_root", "root_path", "nexus_root", "root"} and isinstance(value, str):
                    p = Path(value)
                    if p.is_absolute():
                        return p.resolve()
        except Exception:
            pass
        for parent in (context_path.parent, *context_path.parents):
            if parent.name.lower() == "kaya":
                return parent.resolve()
        if len(context_path.parents) >= 4:
            return context_path.parents[3].resolve()
    raise RuntimeError("Cannot resolve KAYA root. Set NEXUS_ROOT or NEXUS_CONTEXT_PATH.")

def configure_paths(args: argparse.Namespace) -> dict[str, Path]:
    context_text = args.context_path or os.environ.get("NEXUS_CONTEXT_PATH")
    context = Path(context_text).expanduser() if context_text else None
    # Explicit paths make the worker independently testable and runnable without
    # requiring NEXUS_CONTEXT_PATH. Resolve relative explicit paths from CWD.
    all_explicit = bool(args.input and args.templates and args.output_dir)
    if all_explicit:
        root = Path.cwd().resolve()
    else:
        root = resolve_root(context)

    def resolve(arg: str | None, default: Path) -> Path:
        if arg:
            p = Path(arg).expanduser()
            return (p if p.is_absolute() else root / p).resolve()
        return (root / default).resolve()

    output = resolve(args.output_dir, DEFAULT_OUTPUT)
    template_path = resolve(args.templates, DEFAULT_TEMPLATES)
    if not args.templates and not template_path.is_file():
        legacy_template_paths = (
            root / "SYSTEM/RESPONSE/template/templates.json",
            root / "SYSTEM/RESPONSE/templates.json",
        )
        template_path = next((p.resolve() for p in legacy_template_paths if p.is_file()), template_path)
    log_path = resolve(args.log, Path("RUNTIME/LOGS/response.generator.log")) if args.log or not all_explicit else output / "response.generator.log"
    return {
        "root": root,
        "input": resolve(args.input, DEFAULT_INPUT),
        "templates": template_path,
        "output": output,
        "log": log_path,
        "context": context or Path(),
    }

def load_templates(path: Path) -> dict[str, Any]:
    config = read_json(path)
    if config.get("schema_version") not in {"1.0.0", "1.0", 1, None}:
        raise ValueError("Unsupported templates schema_version")
    templates = config.get("templates")
    if not isinstance(templates, dict):
        raise ValueError("templates.json must contain an object named 'templates'")
    config["default_language"] = str(
        config.get("default_language") or config.get("language_default") or "ht"
    ).lower()
    for candidate_type in ("ACTION_OUTCOME", "SYSTEM_HEALTH_ALERT"):
        if not isinstance(templates.get(candidate_type), dict):
            raise ValueError(f"Missing templates.{candidate_type}")
    return config

def get_nested(data: dict[str, Any], *keys: str, default: Any = None) -> Any:
    current: Any = data
    for key in keys:
        if not isinstance(current, dict):
            return default
        current = current.get(key)
    return default if current is None else current

def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}

def _as_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []

def _first_text(*values: Any, limit: int = 300, default: str = "") -> str:
    for value in values:
        if isinstance(value, str) and value.strip():
            return clean_text(value, limit)
    return default

def _platform_label(value: Any) -> str:
    raw = clean_text(value, 40).strip()
    return raw[:1].upper() + raw[1:] if raw else "Platfòm"

def _localize_fact(value: Any) -> str:
    raw = clean_text(value, 240)
    translations = {
        "Facebook publication succeeded.": "Facebook pibliye videyo a avèk siksè.",
        "YouTube publication result is uncertain.": "Rezilta piblikasyon YouTube la poko konfime.",
        "YouTube requires reconciliation before retry.": "Fòk nou verifye rezilta YouTube la anvan nou eseye ankò.",
        "python is available.": "Python disponib.",
        "git is unavailable.": "Git pa disponib.",
        "node is unavailable.": "Node pa disponib.",
        "ffmpeg is available.": "FFmpeg disponib.",
        "queue.engine.ps1 is running.": "queue.engine.ps1 ap fonksyone.",
        "update.engine.ps1 is running.": "update.engine.ps1 ap fonksyone.",
        "listener.engine.ps1 is running.": "listener.engine.ps1 ap fonksyone.",
    }
    return translations.get(raw, raw)

def _format_timestamp(value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        return ""
    raw = value.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt = dt.astimezone(timezone.utc)
        return dt.strftime("%d/%m/%Y %H:%M:%S UTC")
    except ValueError:
        return clean_text(value, 40)


def _format_duration(value: Any) -> str:
    try:
        milliseconds = max(0, int(value))
    except (TypeError, ValueError):
        return ""
    if milliseconds < 1000:
        return f"{milliseconds} ms"
    seconds = milliseconds / 1000
    if seconds < 60:
        return f"{seconds:.1f} segonn"
    minutes, remainder = divmod(int(seconds), 60)
    return f"{minutes} minit {remainder} segonn"


def _short_id(value: Any, length: int = 8) -> str:
    text = clean_text(value, 100).strip()
    return text[:length] if text else ""


def derive_action_context(candidate: dict[str, Any]) -> dict[str, Any]:
    """Build a user-facing summary from normalized candidate facts and execution details."""
    action = _as_dict(candidate.get("action"))
    subject = candidate.get("subject")
    result = _as_dict(candidate.get("result"))
    message_context = _as_dict(candidate.get("message_context"))

    details = (
        message_context.get("execution_details")
        if isinstance(message_context.get("execution_details"), list)
        else result.get("execution_details")
    )
    details = [x for x in _as_list(details) if isinstance(x, dict)]
    primary_detail = details[0] if details else {}

    subjects = subject if isinstance(subject, list) else _as_list(result.get("subjects"))
    subject_names = [clean_text(x, 180) for x in subjects if isinstance(x, str) and x.strip()]
    if not subject_names:
        subject_obj = _as_dict(subject)
        one = _first_text(subject_obj.get("file_name"), result.get("subject"), limit=180)
        if one:
            subject_names = [one]

    worker = _first_text(
        action.get("worker"), candidate.get("worker"), primary_detail.get("worker"),
        primary_detail.get("script_name"), limit=120
    )
    machine = _first_text(primary_detail.get("machine"), result.get("machine"), limit=120)
    script_name = _first_text(primary_detail.get("script_name"), worker, limit=120)
    script_version = _first_text(primary_detail.get("script_version"), limit=40)
    execution_status = _first_text(primary_detail.get("status"), result.get("primary_result"), limit=40).upper()

    tools = [x for x in _as_list(primary_detail.get("tools")) if isinstance(x, dict)]
    runtime_components = [
        x for x in _as_list(primary_detail.get("runtime_components")) if isinstance(x, dict)
    ]
    summary_data = _as_dict(primary_detail.get("summary"))
    tools_total = summary_data.get("tools_total")
    tools_available = summary_data.get("tools_available")
    engines_total = summary_data.get("engines_total")
    engines_running = summary_data.get("engines_running")

    outcome = str(
        action.get("business_outcome") or action.get("outcome")
        or result.get("primary_result") or "UNKNOWN"
    ).upper()
    urgency = str(action.get("urgency") or candidate.get("urgency") or "NORMAL").upper()

    summary = _first_text(message_context.get("summary"), result.get("summary"), limit=300)
    if isinstance(result.get("summary"), dict):
        summary = ""
    if outcome == "SUCCESS" and isinstance(tools_total, int) and isinstance(tools_available, int):
        if isinstance(engines_total, int) and isinstance(engines_running, int):
            summary = (
                f"{script_name or worker or 'Operasyon an'} fini avèk siksè sou {machine or 'machin nan'}; "
                f"{tools_available}/{tools_total} zouti disponib epi "
                f"{engines_running}/{engines_total} engine ap fonksyone."
            )
        else:
            summary = (
                f"{script_name or worker or 'Operasyon an'} fini avèk siksè; "
                f"{tools_available}/{tools_total} zouti disponib."
            )
    elif summary.lower().startswith("action outcome:"):
        summary = ""
    if not summary:
        summary = {
            "PARTIAL": "Operasyon an fini an pati.",
            "FAILED": "Operasyon an echwe.",
            "BLOCKED": "Sistèm nan bloke operasyon an.",
            "SUCCESS": "Operasyon an fini avèk siksè.",
        }.get(outcome, "Rezilta operasyon an disponib.")

    reason = _first_text(message_context.get("reason"), result.get("reason"), action.get("reason"), limit=300)
    if reason == "The action completed successfully.":
        reason = "Worker la fini ekzekisyon an san li pa rapòte erè."
    next_action = _first_text(message_context.get("next_action"), result.get("next_action"), limit=300)

    platform_lines: list[str] = []
    urls: list[dict[str, str]] = []
    for item in _as_list(result.get("platforms")):
        if not isinstance(item, dict):
            continue
        name = _platform_label(item.get("name") or item.get("platform"))
        status = str(item.get("status") or "UNKNOWN").upper()
        if status in {"PUBLISHED", "COMPLETED", "SUCCESS"} or item.get("published") is True:
            platform_lines.append(f"{name}: pibliye oswa fini avèk siksè")
        elif status in {"UNCERTAIN", "UNKNOWN"} or item.get("requires_reconciliation") is True:
            platform_lines.append(f"{name}: rezilta a poko konfime")
        elif status in {"FAILED", "ERROR"}:
            platform_lines.append(f"{name}: operasyon an echwe")
        elif status in {"PENDING", "QUEUED", "RUNNING"}:
            platform_lines.append(f"{name}: an atant")
        url = item.get("url") or item.get("platform_url")
        if isinstance(url, str) and url.startswith(("https://", "http://")):
            urls.append({"platform": name, "url": clean_text(url, 500)})

    for item in _as_list(message_context.get("urls") or result.get("urls")):
        if isinstance(item, dict):
            url = item.get("url")
            if isinstance(url, str) and url.startswith(("https://", "http://")) and not any(x["url"] == url for x in urls):
                urls.append({"platform": _platform_label(item.get("platform")), "url": clean_text(url, 500)})

    tool_lines: list[str] = []
    for row in tools:
        name = _first_text(row.get("tool"), row.get("name"), limit=60)
        available = row.get("available")
        if name and isinstance(available, bool):
            tool_lines.append(f"{name}: {'disponib' if available else 'pa disponib'}")

    runtime_lines: list[str] = []
    for row in runtime_components:
        name = _first_text(row.get("engine"), row.get("name"), limit=80)
        running = row.get("running")
        if name and isinstance(running, bool):
            runtime_lines.append(f"{name}: {'ap fonksyone' if running else 'pa fonksyone'}")

    facts_source = message_context.get("facts") if isinstance(message_context.get("facts"), list) else result.get("facts", [])
    facts = [_localize_fact(x) for x in _as_list(facts_source) if isinstance(x, str) and x.strip()]
    represented = {x.lower() for x in tool_lines + runtime_lines}
    tool_names = {
        _first_text(row.get("tool"), row.get("name"), limit=60).lower()
        for row in tools
    }
    runtime_names = {
        _first_text(row.get("engine"), row.get("name"), limit=80).lower()
        for row in runtime_components
    }
    filtered_facts = []
    for fact in facts:
        lower = fact.lower().strip().rstrip(".")
        if lower in represented:
            continue
        if lower.startswith(("scriptname:", "scriptversion:", "machine:")):
            continue
        if re.match(r"^\d+ of \d+ checked tools are available$", lower):
            continue
        if re.match(r"^\d+ of \d+ runtime engines are running$", lower):
            continue
        if any(
            lower.startswith(name + " is available")
            or lower.startswith(name + " is unavailable")
            or lower.startswith(name + " disponib")
            or lower.startswith(name + " pa disponib")
            for name in tool_names if name
        ):
            continue
        if any(
            lower.startswith(name + " is running")
            or lower.startswith(name + " is not running")
            or lower.startswith(name + " ap fonksyone")
            or lower.startswith(name + " pa fonksyone")
            for name in runtime_names if name
        ):
            continue
        filtered_facts.append(fact)
    facts = filtered_facts

    started_at = _format_timestamp(primary_detail.get("started_at"))
    completed_at = _format_timestamp(primary_detail.get("completed_at"))
    duration = _format_duration(primary_detail.get("duration_ms"))
    command_id = _short_id(primary_detail.get("command_id"))
    execution_id = _short_id(primary_detail.get("execution_id"))
    process_id = primary_detail.get("worker_process_id")
    organization = _first_text(primary_detail.get("organization"), limit=100)
    queue_engine = _first_text(primary_detail.get("queue_engine"), limit=60)
    execution_phase = _first_text(primary_detail.get("execution_phase"), limit=60)
    execution_mode = _first_text(primary_detail.get("execution_mode"), limit=60)
    execution_progress = primary_detail.get("execution_progress")
    attempts = primary_detail.get("attempts")
    timeout_seconds = primary_detail.get("timeout_seconds")

    execution_lines = []
    if worker:
        execution_lines.append(f"Worker: {worker}")
    if machine:
        execution_lines.append(f"Machin: {machine}")
    if execution_status:
        execution_lines.append(f"Estati final: {execution_status}")
    if duration:
        execution_lines.append(f"Dire: {duration}")
    if started_at:
        execution_lines.append(f"Kòmanse: {started_at}")
    if completed_at:
        execution_lines.append(f"Fini: {completed_at}")
    if process_id not in (None, ""):
        execution_lines.append(f"PID worker: {process_id}")
    if command_id:
        execution_lines.append(f"ID kòmand: {command_id}…")
    if execution_id:
        execution_lines.append(f"ID ekzekisyon: {execution_id}…")
    if script_version:
        execution_lines.append(f"Vèsyon script: {script_version}")
    if organization:
        execution_lines.append(f"Òganizasyon: {organization}")
    if queue_engine:
        execution_lines.append(f"Engine ekzekisyon: {queue_engine}")
    if execution_phase:
        execution_lines.append(f"Faz: {execution_phase}")
    if execution_mode:
        execution_lines.append(f"Mòd: {execution_mode}")
    if execution_progress not in (None, ""):
        execution_lines.append(f"Pwogrè: {execution_progress}%")
    if attempts not in (None, ""):
        execution_lines.append(f"Tantativ: {attempts}")
    if timeout_seconds not in (None, ""):
        execution_lines.append(f"Limit tan: {timeout_seconds} segonn")

    return {
        "headline": "Rezilta operasyon KAYA",
        "outcome": outcome,
        "outcome_label": {"SUCCESS":"REYISI", "PARTIAL":"REYISI ANPATI", "FAILED":"ECHÈK", "BLOCKED":"BLOKE"}.get(outcome, outcome),
        "urgency": urgency,
        "subject": ", ".join(subject_names) if subject_names else (worker or "Operasyon an"),
        "worker": worker or "Worker pa idantifye",
        "machine": machine,
        "summary": summary,
        "reason": reason,
        "next_action": next_action,
        "execution_block": "\n".join(f"• {x}" for x in execution_lines),
        "tools_block": "\n".join(f"• {x}" for x in tool_lines),
        "runtime_block": "\n".join(f"• {x}" for x in runtime_lines),
        "platform_details": "\n".join(f"• {x}" for x in platform_lines),
        "facts": "\n".join(f"• {x}" for x in facts[:12]),
        "links": "\n".join(f"• {x['platform']}: {x['url']}" for x in urls[:5]),
        "urls": urls,
        "action_id": clean_text(action.get("action_id") or candidate.get("action_id"), 100),
        "command_id": command_id,
        "execution_id": execution_id,
        "started_at": started_at,
        "completed_at": completed_at,
        "duration": duration,
    }


def derive_health_context(candidate: dict[str, Any]) -> dict[str, Any]:
    """Render a grounded health alert with component, source and lifecycle metadata."""
    alert = _as_dict(candidate.get("alert"))
    message_context = _as_dict(candidate.get("message_context"))
    component = _first_text(
        message_context.get("component"), candidate.get("component"),
        alert.get("component"), limit=100, default="SYSTEM"
    )
    worker = _first_text(message_context.get("worker"), candidate.get("worker"), limit=100)
    severity = str(message_context.get("severity") or alert.get("severity") or candidate.get("outcome") or "WARNING").upper()
    urgency = str(message_context.get("urgency") or alert.get("urgency") or candidate.get("urgency") or "REVIEW").upper()
    problem = _first_text(
        message_context.get("problem"), alert.get("summary"),
        limit=300, default=f"Yon pwoblèm teknik te detekte nan {component}."
    )
    if problem.lower().startswith("a health issue was detected"):
        problem = f"Yon pwoblèm teknik te detekte nan {component}."
    reason = _first_text(message_context.get("reason"), alert.get("reason"), candidate.get("reason_block"), limit=400)
    if "nameerror" in reason.lower() and "execution_id" in reason.lower():
        reason = "Yon erè Python (NameError) parèt paske varyab execution_id la pa t defini."
    next_action = _first_text(
        message_context.get("next_action"), limit=350,
        default="Verifye konpozan ki afekte a epi konfime si pwoblèm nan toujou prezan."
    )
    if next_action.lower().startswith("review the worker"):
        next_action = "Revize dènye rezilta worker la ak log sous la anvan nenpòt nouvo tantativ."
    title = _first_text(message_context.get("title"), limit=150, default="Alèt sante sistèm")
    event = _first_text(alert.get("event"), message_context.get("event"), limit=150)
    source_file = _first_text(message_context.get("source_file"), limit=120)
    source_line = message_context.get("source_line")
    occurrence_count = message_context.get("occurrence_count") or candidate.get("occurrence_count")
    started_at = _format_timestamp(message_context.get("started_at") or candidate.get("started_at"))
    completed_at = _format_timestamp(message_context.get("completed_at") or candidate.get("completed_at"))
    first_seen_at = _format_timestamp(message_context.get("first_seen_at"))
    last_seen_at = _format_timestamp(message_context.get("last_seen_at"))
    duration = _format_duration(message_context.get("duration_ms") or candidate.get("duration_ms"))
    command_id = _short_id(message_context.get("command_id") or candidate.get("command_id"))
    execution_id = _short_id(message_context.get("execution_id") or candidate.get("execution_id"))

    details = []
    if worker:
        details.append(f"Worker: {worker}")
    if event:
        details.append(f"Evènman: {event}")
    if source_file:
        details.append(f"Sous: {source_file}" + (f", liy {source_line}" if source_line else ""))
    if occurrence_count:
        details.append(f"Repete: {occurrence_count} fwa")
    if first_seen_at:
        details.append(f"Premye deteksyon: {first_seen_at}")
    if last_seen_at:
        details.append(f"Dènye deteksyon: {last_seen_at}")
    if started_at:
        details.append(f"Kòmanse: {started_at}")
    if completed_at:
        details.append(f"Fini: {completed_at}")
    if duration:
        details.append(f"Dire: {duration}")
    if command_id:
        details.append(f"ID kòmand: {command_id}…")
    if execution_id:
        details.append(f"ID ekzekisyon: {execution_id}…")

    return {
        "headline": title,
        "component": component,
        "worker": worker,
        "event": event,
        "severity": severity,
        "urgency": urgency,
        "problem": problem,
        "reason": reason,
        "next_action": next_action,
        "health_details_block": "\n".join(f"• {x}" for x in details),
        "matched_terms": ", ".join(clean_text(x, 40) for x in _as_list(message_context.get("matched_terms"))[:5]),
    }

def resolve_template(config: dict[str, Any], candidate_type: str, outcome: str,
                     language: str, urgency: str) -> str | None:
    node = config["templates"].get(candidate_type, {})
    # Candidate-specific status/outcome is the first choice.
    choices = [
        node.get(outcome),
        node.get(urgency),
        node.get("DEFAULT"),
    ]
    for choice in choices:
        if isinstance(choice, dict):
            template = choice.get(language) or choice.get(config.get("default_language", "ht"))
            if isinstance(template, str) and template.strip():
                return template
        elif isinstance(choice, str) and choice.strip():
            return choice
    return None

def render_template(template: str, values: dict[str, Any]) -> str:
    # Optional blocks are assembled only when their source data exists.
    enriched = dict(values)
    enriched["reason_block"] = f"\n*Rezon:* {values.get('reason')}\n" if values.get("reason") else ""
    enriched["next_action_block"] = f"\n*Pwochen etap:* {values.get('next_action')}\n" if values.get("next_action") else ""
    enriched["platform_block"] = f"\n*Estati platfòm yo:*\n{values.get('platform_details')}\n" if values.get("platform_details") else ""
    enriched["execution_block"] = f"\n*Detay ekzekisyon:*\n{values.get('execution_block')}\n" if values.get("execution_block") else ""
    enriched["tools_block"] = f"\n*Verifikasyon zouti:*\n{values.get('tools_block')}\n" if values.get("tools_block") else ""
    enriched["runtime_block"] = f"\n*Eta engine yo:*\n{values.get('runtime_block')}\n" if values.get("runtime_block") else ""
    enriched["health_details_block"] = f"\n*Kontèks alèt la:*\n{values.get('health_details_block')}\n" if values.get("health_details_block") else ""
    enriched["facts_block"] = f"\n*Lòt detay:*\n{values.get('facts')}\n" if values.get("facts") else ""
    enriched["links_block"] = f"\n*Lyen:*\n{values.get('links')}\n" if values.get("links") else ""
    required = set(PLACEHOLDER_RE.findall(template))
    missing = sorted(required - set(enriched))
    if missing:
        raise ValueError("Unknown template placeholders: " + ", ".join(missing))
    message = template.format(**enriched)
    message = redact(message)
    message = re.sub(r"[ \t]+", " ", message)
    message = re.sub(r"\n{3,}", "\n\n", message).strip()
    if not message:
        raise ValueError("Rendered message is empty")
    if len(message) > MAX_MESSAGE_CHARS:
        message = message[:MAX_MESSAGE_CHARS - 1].rstrip() + "…"
    return message

def should_suppress(candidate: dict[str, Any], config: dict[str, Any]) -> tuple[bool, str]:
    policy = config.get("policy", {}) if isinstance(config.get("policy"), dict) else {}

    if candidate.get("notification_required") is False:
        return True, "NOTIFICATION_NOT_REQUIRED"

    urgency = str(candidate.get("urgency") or "").upper()

    # REVIEW is never a delivery urgency.
    if urgency == "REVIEW":
        return True, "URGENCY_REVIEW"

    suppressed = {
        str(x).upper()
        for x in policy.get("suppress_urgency", [])
    }

    if urgency in suppressed:
        return True, "URGENCY_SUPPRESSED"

    return False, ""


def make_message(candidate: dict[str, Any], config: dict[str, Any]) -> dict[str, Any] | None:
    candidate_type = str(candidate.get("candidate_type") or "").upper()
    if candidate_type not in {"ACTION_OUTCOME", "SYSTEM_HEALTH_ALERT"}:
        return None
    suppressed, suppress_reason = should_suppress(candidate, config)
    if suppressed:
        return {"suppressed": True, "suppress_reason": suppress_reason}

    language = str(config.get("default_language", "ht")).lower()
    if candidate_type == "ACTION_OUTCOME":
        values = derive_action_context(candidate)
        outcome = values["outcome"]
        template = resolve_template(config, candidate_type, outcome, language, values["urgency"])
        if not template:
            raise ValueError(f"No template for {candidate_type}/{outcome}/{language}")
        action_id = values.get("action_id") or None
        identity = str(candidate.get("candidate_id") or action_id or "")
    else:
        values = derive_health_context(candidate)
        outcome = values["severity"]
        template = resolve_template(config, candidate_type, outcome, language, values["urgency"])
        if not template:
            raise ValueError(f"No template for {candidate_type}/{outcome}/{language}")
        action_id = str(candidate.get("related_action_id") or "") or None
        identity = str(candidate.get("candidate_id") or candidate.get("incident_case_id") or "")

    message = render_template(template, values)
    candidate_id = str(candidate.get("candidate_id") or stable_id("source", identity or message))
    # Content-aware identity permits a changed candidate to produce a new message revision.
    fingerprint = hashlib.sha256((candidate_type + "\n" + message).encode("utf-8")).hexdigest()
    message_id = stable_id("message", candidate_id + ":" + fingerprint)
    return {
        "schema_version": SCHEMA_VERSION,
        "record_type": "RESPONSE_DELIVERY_CANDIDATE",
        "message_id": message_id,
        "source_candidate_id": candidate_id,
        "content_fingerprint": fingerprint,
        "candidate_type": candidate_type,
        "action_id": action_id,
        "outcome": outcome,
        "urgency": str(values.get("urgency") or candidate.get("urgency") or "NORMAL").upper(),
        "status": "PENDING_DELIVERY",
        "delivery": {"channel": str(config.get("delivery", {}).get("channel", "whatsapp")), "authorized": False, "sent": False, "sent_at": None},
        "content": {"language": language, "text": message},
        "context": {k: v for k, v in values.items() if v not in (None, "", 0, [])},
        "provenance": candidate.get("provenance", {}),
        "created_at": utc_now(),
        "generated_by": {"worker": "response.generator", "version": VERSION}
    }

def acquire_lock(path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    return os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)

def configure_logging(path: Path) -> logging.Logger:
    logger = logging.getLogger("kaya.response.generator")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] [RESPONSE.GENERATOR] %(message)s")
    stream = logging.StreamHandler(sys.stdout)
    stream.setFormatter(fmt)
    logger.addHandler(stream)
    path.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.FileHandler(path, encoding="utf-8")
    file_handler.setFormatter(fmt)
    logger.addHandler(file_handler)
    return logger

def process(paths: dict[str, Path], config: dict[str, Any], logger: logging.Logger) -> tuple[int, int, int, int]:
    rows, input_errors = read_jsonl(paths["input"])
    output_dir = paths["output"]
    output_dir.mkdir(parents=True, exist_ok=True)
    queue_path = output_dir / "final-delivery-queue.jsonl"
    audit_path = output_dir / "response-generator.audit.jsonl"

    queued: set[str] = set()
    if queue_path.is_file():
        with queue_path.open("r", encoding="utf-8-sig") as f:
            for line in f:
                try:
                    item = json.loads(line)
                    if item.get("message_id"):
                        queued.add(str(item["message_id"]))
                except (json.JSONDecodeError, AttributeError):
                    continue

    generated = skipped = suppressed = failed = 0
    for row in rows:
        candidate_id = str(row.get("candidate_id") or "")
        if not candidate_id:
            failed += 1
            append_jsonl(audit_path, {"at": utc_now(), "status": "REJECTED", "reason": "MISSING_CANDIDATE_ID"})
            continue
        try:
            result = make_message(row, config)
            if result is None:
                suppressed += 1
                append_jsonl(audit_path, {"at": utc_now(), "candidate_id": candidate_id, "status": "IGNORED", "reason": "UNSUPPORTED_CANDIDATE_TYPE"})
                continue
            if result.get("suppressed"):
                suppressed += 1
                append_jsonl(audit_path, {"at": utc_now(), "candidate_id": candidate_id, "status": "SUPPRESSED", "reason": result["suppress_reason"]})
                continue

            message_id = result["message_id"]
            if message_id in queued:
                skipped += 1
                continue
            candidate_path = output_dir / f"{message_id}.json"
            if candidate_path.exists():
                existing = read_json(candidate_path)
                if existing.get("source_candidate_id") != candidate_id:
                    raise ValueError("OUTPUT_IDENTITY_CONFLICT")
            else:
                atomic_json(candidate_path, result)

            queue_record = {
                "schema_version": SCHEMA_VERSION,
                "record_type": "DELIVERY_QUEUE_ITEM",
                "message_id": message_id,
                "source_candidate_id": candidate_id,
                "candidate_type": result["candidate_type"],
                "action_id": result.get("action_id"),
                "outcome": result["outcome"],
                "urgency": result["urgency"],
                "status": result["status"],
                "candidate_path": str(candidate_path),
                "created_at": result["created_at"]
            }
            append_jsonl(queue_path, queue_record)
            append_jsonl(audit_path, {"at": utc_now(), "candidate_id": candidate_id, "message_id": message_id, "status": "CREATED"})
            queued.add(message_id)
            generated += 1
        except Exception as exc:
            failed += 1
            append_jsonl(audit_path, {"at": utc_now(), "candidate_id": candidate_id, "status": "FAILED", "error": clean_text(exc, 300)})
            logger.exception("CANDIDATE_FAILED candidate_id=%s", candidate_id)

    for error in input_errors:
        failed += 1
        append_jsonl(audit_path, {"at": utc_now(), "status": "INPUT_ERROR", **error})

    return generated, skipped, suppressed, failed

def main() -> int:
    parser = argparse.ArgumentParser(description="KAYA response generator: notification candidates to delivery-ready messages")
    parser.add_argument("--input", default="")
    parser.add_argument("--templates", default="")
    parser.add_argument("--output-dir", default="")
    parser.add_argument("--context-path", default="")
    parser.add_argument("--log", default="")
    args = parser.parse_args()

    lock_path: Path | None = None
    lock_fd: int | None = None
    try:
        paths = configure_paths(args)
        paths["output"].mkdir(parents=True, exist_ok=True)
        log_path = Path(args.log).expanduser().resolve() if args.log else paths["log"]
        logger = configure_logging(log_path)
        lock_path = paths["output"] / ".response-generator.lock"
        lock_fd = acquire_lock(lock_path)
        os.write(lock_fd, f"pid={os.getpid()}\n".encode("ascii"))
        logger.info("START version=%s input=%s", VERSION, paths["input"])
        config = load_templates(paths["templates"])
        generated, skipped, suppressed, failed = process(paths, config, logger)
        logger.info("DONE generated=%d skipped=%d suppressed=%d failed=%d delivery=NOT_SENT",
                    generated, skipped, suppressed, failed)
        return 1 if failed else 0
    except FileExistsError:
        print("[ERROR][RESPONSE.GENERATOR] Another generator instance owns the lock.", file=sys.stderr)
        return 3
    except Exception as exc:
        print(f"[FATAL][RESPONSE.GENERATOR] {clean_text(exc, 500)}", file=sys.stderr)
        return 1
    finally:
        if lock_fd is not None:
            os.close(lock_fd)
        if lock_path is not None:
            try:
                lock_path.unlink()
            except OSError:
                pass

if __name__ == "__main__":
    raise SystemExit(main())