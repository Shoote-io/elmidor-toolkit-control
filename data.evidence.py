#!/usr/bin/env python3
"""KAYA / ELMIDOR NEXUS — DATA EVIDENCE WORKER

Input-scoped evidence processing with two independent monitors:
(1) unfiltered system-health priority detection over each supplied log tail;
(2) observation-window lifecycle analysis and proof-based action correlation.
Also preserves worker results and produces transparent notification candidates.

Python: 3.10+
No third-party dependencies.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
import subprocess
import contextlib
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable

VERSION = "1.0.0"
SCHEMA = "1.0.0"
DEFAULT_BLOCKED_AFTER_SECONDS = 3600
# Only inspect events from the action's discovery/reference time forward.
# The window is a look-back when no reference timestamp is supplied and a
# forward observation horizon when a source timestamp is supplied.
DEFAULT_WINDOW_SECONDS = 3600
MAX_EVIDENCE_TEXT = 2000
MAX_LOG_LINES = 20
MAX_LOG_BYTES = 8 * 1024 * 1024
MAX_LOG_EVENTS = 1000
MAX_JSONL_RECORDS = 10000
MAX_PENDING_RECORDS = 50000
MAX_WORKER_RESULTS = 500
MAX_IDENTIFIERS_PER_KEY = 100
MAX_STRUCTURED_EVIDENCE = 2000
CLOCK_SKEW_SECONDS = 120
DEFAULT_ALERT_FRESH_SECONDS = 900

# ---------------------------------------------------------------------------
# Time, JSON, identifiers
# ---------------------------------------------------------------------------
def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime | None = None) -> str:
    return (dt or now_utc()).astimezone(timezone.utc).isoformat()


def parse_dt(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except (ValueError, TypeError):
        return None


def canonical_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def stable_id(prefix: str, value: str, length: int = 20) -> str:
    return f"{prefix}-{hashlib.sha256(value.encode('utf-8', errors='replace')).hexdigest()[:length]}"


def write_json_atomic(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            json.dump(value, fh, ensure_ascii=False, indent=2, default=str)
            fh.write("\n")
        os.replace(temp_name, path)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise


def write_jsonl_atomic(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as fh:
            for row in rows:
                fh.write(json.dumps(row, ensure_ascii=False, separators=(",", ":"), default=str) + "\n")
        os.replace(temp_name, path)
    except Exception:
        try:
            os.unlink(temp_name)
        except OSError:
            pass
        raise


def read_jsonl(path: Path) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    records: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8-sig") as fh:
        for line_no, raw in enumerate(fh, 1):
            if line_no > MAX_PENDING_RECORDS:
                errors.append({"line": line_no, "error": "PENDING_RECORD_LIMIT_REACHED", "limit": MAX_PENDING_RECORDS})
                break
            line = raw.strip()
            if not line:
                continue
            try:
                value = json.loads(line)
                if isinstance(value, dict):
                    value["_input_line"] = line_no
                    records.append(value)
                else:
                    errors.append({"line": line_no, "error": "JSONL_RECORD_NOT_OBJECT"})
            except json.JSONDecodeError as exc:
                errors.append({"line": line_no, "error": "INVALID_JSON", "message": str(exc)})
    return records, errors


# ---------------------------------------------------------------------------
# Durable JSONL input cursor — consume each appended input row exactly once.
# ---------------------------------------------------------------------------
INPUT_CURSOR_SCHEMA = "1.0.0"
INPUT_LOCK_STALE_SECONDS = 6 * 60 * 60
INPUT_SIGNATURE_BYTES = 4096


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _input_prefix_signature(path: Path, offset: int) -> dict[str, str]:
    """Detect replacement or edits before the committed byte offset."""
    if offset <= 0:
        return {"head_sha256": _sha256_bytes(b""), "boundary_sha256": _sha256_bytes(b"")}
    with path.open("rb") as fh:
        head = fh.read(min(INPUT_SIGNATURE_BYTES, offset))
        boundary_start = max(0, offset - INPUT_SIGNATURE_BYTES)
        fh.seek(boundary_start)
        boundary = fh.read(offset - boundary_start)
    return {
        "head_sha256": _sha256_bytes(head),
        "boundary_sha256": _sha256_bytes(boundary),
    }


def _load_input_cursor(cursor_path: Path, input_path: Path) -> dict[str, Any] | None:
    if not cursor_path.exists():
        return None
    try:
        value = json.loads(cursor_path.read_text(encoding="utf-8-sig"))
        if not isinstance(value, dict):
            raise ValueError("CURSOR_NOT_OBJECT")
        expected_path = str(input_path.resolve()).lower()
        stored_path = str(value.get("input_path") or "").lower()
        if stored_path != expected_path:
            raise RuntimeError("INPUT_CURSOR_PATH_MISMATCH")
        offset = int(value.get("byte_offset", -1))
        if offset < 0:
            raise RuntimeError("INPUT_CURSOR_OFFSET_INVALID")
        return value
    except RuntimeError:
        raise
    except Exception as exc:
        raise RuntimeError(f"INPUT_CURSOR_INVALID: {type(exc).__name__}: {exc}") from exc


def _read_fresh_input(path: Path, cursor_path: Path) -> tuple[
    list[dict[str, Any]], list[dict[str, Any]], dict[str, Any], dict[str, Any]
]:
    """Read complete JSONL records after the committed offset.

    A new cursor starts at byte zero so the first run processes the records
    already present. If the source is truncated or rewritten before the
    committed offset, restart from byte zero and process the current file.
    The cursor is still committed by main() only after all outputs are durable.
    """
    stat = path.stat()
    cursor = _load_input_cursor(cursor_path, path)

    initialized = cursor is None
    recovered = False
    recovery_reason = None

    if cursor is None:
        offset = 0
        line_number = 0
        previous_offset = 0
    else:
        previous_offset = int(cursor.get("byte_offset", 0))
        line_number = int(cursor.get("line_number", 0))
        offset = previous_offset

        if stat.st_size < offset:
            recovered = True
            recovery_reason = "INPUT_FILE_TRUNCATED"
        else:
            expected_signature = {
                "head_sha256": cursor.get("head_sha256"),
                "boundary_sha256": cursor.get("boundary_sha256"),
            }
            actual_signature = _input_prefix_signature(path, offset)
            if any(expected_signature.get(k) != actual_signature.get(k) for k in actual_signature):
                recovered = True
                recovery_reason = "INPUT_FILE_REPLACED_OR_REWRITTEN"

        if recovered:
            offset = 0
            line_number = 0

    records: list[dict[str, Any]] = []
    errors: list[dict[str, Any]] = []
    consumed = 0
    new_line_number = line_number
    partial_line = False
    batch_material: list[str] = []

    with path.open("rb") as fh:
        fh.seek(offset)
        payload = fh.read()

    chunks = payload.splitlines(keepends=True)
    for chunk_index, raw in enumerate(chunks):
        has_newline = raw.endswith(b"\n") or raw.endswith(b"\r")
        # JSONL rows are committed only after their line terminator arrives.
        # This avoids consuming a partial write while Observer is appending.
        if not has_newline and chunk_index == len(chunks) - 1:
            partial_line = True
            break
        stripped = raw.strip()
        if not stripped:
            consumed += len(raw)
            new_line_number += 1
            continue

        try:
            decoded = stripped.decode("utf-8-sig")
            value = json.loads(decoded)
            if not isinstance(value, dict):
                raise ValueError("JSONL_RECORD_NOT_OBJECT")
        except Exception as exc:
            consumed += len(raw)
            new_line_number += 1
            errors.append({
                "line": new_line_number,
                "byte_offset": offset + consumed - len(raw),
                "error": "INVALID_JSONL_RECORD",
                "message": f"{type(exc).__name__}: {exc}",
            })
            continue

        record_start = offset + consumed
        consumed += len(raw)
        new_line_number += 1
        record_end = offset + consumed
        fingerprint_value = _sha256_bytes(stripped)
        value["_input_line"] = new_line_number
        value["_input_offset_start"] = record_start
        value["_input_offset_end"] = record_end
        value["_input_fingerprint"] = fingerprint_value
        records.append(value)
        batch_material.append(f"{record_start}:{record_end}:{fingerprint_value}")

    new_offset = offset + consumed
    batch_id = stable_id(
        "inputbatch",
        f"{str(path.resolve()).lower()}|{offset}|{new_offset}|{'|'.join(batch_material)}",
    ) if (records or errors) else None

    next_cursor = {
        "schema_version": INPUT_CURSOR_SCHEMA,
        "worker_version": VERSION,
        "input_path": str(path.resolve()),
        "byte_offset": new_offset,
        "line_number": new_line_number,
        "file_size_at_commit": stat.st_size,
        **_input_prefix_signature(path, new_offset),
        "committed_at": iso(),
        "last_batch_id": batch_id,
        "initialized_as": "READ_FROM_START" if initialized else ("RECOVERED_FROM_START" if recovered else cursor.get("initialized_as", "APPEND_ONLY")),
    }
    if recovered:
        next_cursor["last_recovery"] = {
            "reason": recovery_reason,
            "previous_offset": previous_offset,
            "recovered_at": iso(),
        }

    metrics = {
        "initialized": initialized,
        "recovered": recovered,
        "recovery_reason": recovery_reason,
        "previous_offset": previous_offset,
        "read_offset": offset,
        "new_offset": new_offset,
        "bytes_read": consumed,
        "records_read": len(records),
        "parse_errors": len(errors),
        "partial_line": partial_line,
        "batch_id": batch_id,
    }
    return records, errors, next_cursor, metrics


@contextlib.contextmanager
def input_run_lock(lock_path: Path):
    """Single-writer guard for cursor and all run outputs."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    payload = canonical_json({
        "pid": os.getpid(),
        "created_at": iso(),
        "worker": "data.evidence",
    }).encode("utf-8")
    try:
        fd = os.open(str(lock_path), os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        try:
            age = now_utc().timestamp() - lock_path.stat().st_mtime
        except OSError:
            age = 0
        if age > INPUT_LOCK_STALE_SECONDS:
            raise RuntimeError(
                f"INPUT_LOCK_STALE_REQUIRES_MANUAL_REVIEW: {lock_path}; "
                "verify no DATA.EVIDENCE process is running before removing it"
            )
        raise RuntimeError(f"INPUT_ALREADY_CLAIMED: another DATA.EVIDENCE run owns {lock_path}")
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())
        yield
    finally:
        try:
            lock_path.unlink()
        except FileNotFoundError:
            pass


# ---------------------------------------------------------------------------
# Context / paths — never depend on process working directory.
# ---------------------------------------------------------------------------
def walk_dict(value: Any, depth: int = 0) -> Iterable[tuple[str, Any]]:
    if depth > 8:
        return
    if isinstance(value, dict):
        for k, v in value.items():
            yield str(k).lower(), v
            yield from walk_dict(v, depth + 1)
    elif isinstance(value, list):
        for item in value:
            yield from walk_dict(item, depth + 1)


def resolve_root(context_path: Path | None) -> Path:
    env_root = os.environ.get("NEXUS_ROOT") or os.environ.get("KAYA_ROOT")
    if env_root:
        return Path(env_root).expanduser().resolve()
    if context_path:
        try:
            data = json.loads(context_path.read_text(encoding="utf-8-sig"))
            for key, value in walk_dict(data):
                if key in {"runtime_root", "kaya_root", "root_path", "nexus_root"} and isinstance(value, str):
                    candidate = Path(value)
                    if candidate.is_absolute():
                        return candidate.resolve()
        except Exception:
            pass
        for parent in [context_path.parent, *context_path.parents]:
            if parent.name.lower() == "kaya":
                return parent.resolve()
        # Expected context: ROOT/SYSTEM/CORE/state/runtime.context.json
        if len(context_path.parents) >= 4:
            return context_path.parents[3].resolve()
    raise RuntimeError("Cannot resolve KAYA root. Set NEXUS_ROOT or NEXUS_CONTEXT_PATH.")


def resolve_path(value: str | Path, root: Path) -> Path:
    p = Path(value).expanduser()
    return p.resolve() if p.is_absolute() else (root / p).resolve()


def configure_paths(args: argparse.Namespace) -> dict[str, Path]:
    context_text = args.context or os.environ.get("NEXUS_CONTEXT_PATH")
    context = Path(context_text).expanduser() if context_text else None
    root = resolve_root(context)
    input_path = resolve_path(args.input, root) if args.input else root / "NEXUS/DATA/observation-intelligence/message-pending.jsonl"
    response = resolve_path(args.response_root, root) if args.response_root else root / "SYSTEM/RESPONSE"
    logs = resolve_path(args.log_dir, root) if args.log_dir else root / "RUNTIME/LOGS"
    return {
        "root": root,
        "context": context or Path(),
        "input": input_path,
        "input_cursor": response / "state/data.evidence.input.cursor.json",
        "input_lock": response / "state/data.evidence.input.lock",
        "response": response,
        "logs": logs,
        "extractions": response / "extraction/element-extractions.jsonl",
        "evidence": response / "extraction/evidence-table.jsonl",
        "correlations": response / "intelligence/correlation-groups.jsonl",
        "keywords": response / "intelligence/action-keywords.jsonl",
        "actions": response / "outcomes/action-outcomes.jsonl",
        "incidents": response / "outcomes/incident-outcomes.jsonl",
        "worker_results": response / "outcomes/worker-results.jsonl",
        # Generator inbox contains ONLY the current merge's new candidates.
        # The archive retains the complete history across runs.
        "notifications": response / "outcomes/notification-candidates.jsonl",
        "notification_archive": response / "outcomes/notification-candidates.archive.jsonl",
        "action_state": response / "state/action-state.json",
        "state": response / "state/data.evidence.state.json",
        "audit": response / "audit/data-evidence.audit.jsonl",
        "log": logs / "data.evidence.log",
    }


def log(paths: dict[str, Path], message: str, level: str = "INFO") -> None:
    line = f"[{iso()}][{level}][DATA.EVIDENCE] {message}"
    print(line)
    paths["log"].parent.mkdir(parents=True, exist_ok=True)
    with paths["log"].open("a", encoding="utf-8") as fh:
        fh.write(line + "\n")

# ---------------------------------------------------------------------------
# Source discovery and parsing
# ---------------------------------------------------------------------------
SOURCE_FIELDS = ("source_path", "sourcePath", "target_path", "targetPath", "file_path", "filePath", "path", "element_path", "elementPath")
IDENTIFIER_KEYS = {
    "command_id", "commandid", "execution_id", "executionid", "action_id", "actionid",
    "request_id", "requestid", "operation_id", "operationid", "job_id", "jobid",
    "record_id", "recordid", "video_id", "platform_id", "platformid", "correlation_id",
    "sha256", "file_name", "filename",
}


def requested_source_path_from_element(element: dict[str, Any], root: Path) -> Path | None:
    source = element.get("source")
    if isinstance(source, dict):
        for key in SOURCE_FIELDS:
            value = source.get(key)
            if isinstance(value, str) and value.strip():
                return resolve_path(value.strip(), root)
    for key in SOURCE_FIELDS:
        value = element.get(key)
        if isinstance(value, str) and value.strip():
            return resolve_path(value.strip(), root)
    return None


def source_path_from_element(element: dict[str, Any], root: Path) -> Path | None:
    requested = requested_source_path_from_element(element, root)
    if requested is None or requested.exists():
        return requested

    # Queue signals are frequently moved from signals/failed into archive/.
    # Resolve the same immutable filename in known lifecycle folders rather
    # than treating the original observation path as a permanently valid path.
    suffix_name = requested.name.lower()
    if suffix_name.endswith(".queue.json"):
        folders = (
            root / "RUNTIME/STATE/archive",
            root / "RUNTIME/STATE/failed",
            root / "RUNTIME/STATE/signals",
            root / "RUNTIME/BUS/archive",
            root / "RUNTIME/BUS/signals",
            root / "RUNTIME/BUS/processing",
            root / "RUNTIME/BUS/completed",
            root / "RUNTIME/BUS/failed",
        )
    elif suffix_name.endswith(".worker.json"):
        folders = (
            root / "RUNTIME/BUS/archive",
            root / "RUNTIME/BUS/completed",
            root / "RUNTIME/BUS/failed",
            root / "RUNTIME/BUS/processing",
            root / "RUNTIME/BUS/signals",
            root / "RUNTIME/STATE/archive",
        )
    else:
        folders = ()
    for folder in folders:
        candidate = folder / requested.name
        if candidate.is_file():
            return candidate
    return requested


def source_basename(value: Any) -> str:
    """Return a filename from either Windows or POSIX path syntax."""
    text = str(value or "")
    return re.split(r"[\\/]", text)[-1].lower()
    name = source_basename(path)
    try:
        relative = path.resolve().relative_to(root.resolve()).as_posix().lower()
    except ValueError:
        relative = path.as_posix().lower()
    return relative.startswith("system/response/") and path.suffix.lower() == ".log"


def source_kind(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix == ".json":
        return "json"
    if suffix == ".jsonl":
        return "jsonl"
    return "log"


def load_source(path: Path) -> tuple[Any, str, dict[str, Any]]:
    """Load structured sources normally; read logs as a strict 20-line tail only."""
    kind = source_kind(path)
    stat = path.stat()
    meta = {"size_bytes": stat.st_size, "modified_at": iso(datetime.fromtimestamp(stat.st_mtime, timezone.utc))}
    if kind == "json":
        if stat.st_size > 32 * 1024 * 1024:
            raise ValueError("SOURCE_TOO_LARGE_JSON_LIMIT_32MB")
        with path.open("r", encoding="utf-8-sig") as fh:
            return json.load(fh), kind, meta
    if kind == "jsonl":
        rows: list[Any] = []
        invalid = 0
        with path.open("r", encoding="utf-8-sig") as fh:
            for line_no, raw in enumerate(fh, 1):
                if line_no > MAX_JSONL_RECORDS:
                    meta["record_limit_reached"] = True
                    break
                if not raw.strip():
                    continue
                try:
                    rows.append(json.loads(raw))
                except json.JSONDecodeError:
                    invalid += 1
        meta["invalid_jsonl_lines"] = invalid
        meta["max_records"] = MAX_JSONL_RECORDS
        return rows, kind, meta

    # Seek to a bounded tail. This prevents a long-lived log from being
    # materialized and reclassified in full on every processor cycle.
    start = max(0, stat.st_size - MAX_LOG_BYTES)
    with path.open("rb") as fh:
        fh.seek(start)
        payload = fh.read(MAX_LOG_BYTES)
    text = payload.decode("utf-8-sig", errors="replace")
    lines = text.splitlines()
    if start > 0 and lines:
        # The first line may begin in the middle of a UTF-8/log record.
        lines = lines[1:]
    truncated_by_lines = len(lines) > MAX_LOG_LINES
    if truncated_by_lines:
        lines = lines[-MAX_LOG_LINES:]
    meta.update({
        "tail_start_byte": start,
        "tail_bytes_read": len(payload),
        "tail_lines_read": len(lines),
        "truncated": bool(start > 0 or truncated_by_lines),
        "line_number_scope": "BOUNDED_TAIL_LOCAL",
        "max_log_lines": MAX_LOG_LINES,
        "max_log_bytes": MAX_LOG_BYTES,
    })
    return "\n".join(lines), kind, meta


def fingerprint(path: Path) -> str:
    """Cheap bounded fingerprint: metadata + first/last 64 KiB, not whole log."""
    stat = path.stat()
    h = hashlib.sha256()
    h.update(f"{stat.st_size}:{stat.st_mtime_ns}".encode("ascii"))
    sample = 64 * 1024
    with path.open("rb") as fh:
        h.update(fh.read(sample))
        if stat.st_size > sample:
            fh.seek(max(0, stat.st_size - sample))
            h.update(fh.read(sample))
    return h.hexdigest()


def extract_identifiers(value: Any, out: dict[str, list[str]] | None = None, _depth: int = 0) -> dict[str, list[str]]:
    out = out if out is not None else defaultdict(list)
    if _depth > 16:
        return dict(out)
    if isinstance(value, dict):
        for key, child in value.items():
            k = str(key).lower()
            if k in IDENTIFIER_KEYS and isinstance(child, (str, int)) and str(child).strip():
                val = str(child).strip()
                if val not in out[k] and len(out[k]) < MAX_IDENTIFIERS_PER_KEY:
                    out[k].append(val)
            extract_identifiers(child, out, _depth + 1)
    elif isinstance(value, list):
        for item in value:
            extract_identifiers(item, out, _depth + 1)
    elif isinstance(value, str):
        for match in re.finditer(r"\b(?:[0-9a-f]{8}-[0-9a-f-]{27,}|[0-9a-f]{32,64})\b", value, re.I):
            val = match.group(0)
            if val not in out["embedded_id"] and len(out["embedded_id"]) < MAX_IDENTIFIERS_PER_KEY:
                out["embedded_id"].append(val)
        for match in re.finditer(r"\b(command_id|execution_id|record_id|platform_id|correlation_id)\s*[=:]\s*[\"']?([A-Za-z0-9_-]{8,})", value, re.I):
            key, val = match.group(1).lower(), match.group(2).rstrip("\"',;)")
            if val and val not in out[key] and len(out[key]) < MAX_IDENTIFIERS_PER_KEY:
                out[key].append(val)
        for match in re.finditer(r"([A-Za-z0-9_.() -]+\.(?:mp4|mov|mkv|avi|webm|m4v))", value, re.I):
            val = match.group(1).strip().strip("'\"")
            if val and val not in out["file_name"] and len(out["file_name"]) < MAX_IDENTIFIERS_PER_KEY:
                out["file_name"].append(val)
    return dict(out)

LOG_RE = re.compile(
    r"^\[(?P<timestamp>[^\]]+)\]\[(?P<level>TRACE|DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL|EMERGENCY|ALERT|PANIC)\]"
    r"(?:\[(?P<component>[^\]]+)\])?(?:\[(?P<event>[^\]]+)\])?\s*(?P<message>.*)$",
    re.I,
)
LOG_RE_ALT = re.compile(
    r"^\[(?P<timestamp>[^\]]+)\]\[(?P<component>UPDATE|[A-Z0-9_.-]+)\]"
    r"\[(?P<level>TRACE|DEBUG|INFO|WARN|WARNING|ERROR|CRITICAL|FATAL|EMERGENCY|ALERT|PANIC)\]"
    r"(?:\[(?P<event>[^\]]+)\])?\s*(?P<message>.*)$",
    re.I,
)


SECRET_VALUE_RE = re.compile(
    r"(?i)(access[_-]?token|refresh[_-]?token|page[_-]?access[_-]?token|client[_-]?secret|authorization|bearer)\s*([:=]\s*|\s+)([^\s,;\"']+)"
)


def redact_sensitive_text(value: Any) -> str:
    text_value = str(value or "")
    return SECRET_VALUE_RE.sub(lambda m: m.group(1) + m.group(2) + "[REDACTED]", text_value)


def sanitize_structured_value(value: Any, depth: int = 0) -> Any:
    """Redact sensitive structured fields before persisting source payloads."""
    if depth > 32:
        return "[MAX_DEPTH_REACHED]"
    if isinstance(value, dict):
        safe: dict[str, Any] = {}
        secret_key = re.compile(r"(?i)(access[_-]?token|refresh[_-]?token|client[_-]?secret|password|authorization|api[_-]?key|private[_-]?key|cookie)")
        for key, child in value.items():
            key_text = str(key)
            safe[key_text] = "[REDACTED]" if secret_key.search(key_text) else sanitize_structured_value(child, depth + 1)
        return safe
    if isinstance(value, list):
        return [sanitize_structured_value(child, depth + 1) for child in value[:1000]]
    if isinstance(value, str):
        return redact_sensitive_text(value)[:MAX_EVIDENCE_TEXT * 4]
    return value


def parse_log_line(line: str, line_no: int, source_path: str) -> dict[str, Any] | None:
    m = LOG_RE.match(line.strip()) or LOG_RE_ALT.match(line.strip())
    if not m:
        # Do not infer ERROR just because arbitrary prose contains the word "error".
        # Still preserve recognized severity tokens in unstructured lines.
        return None
    raw_level = (m.group("level") or "INFO").upper()
    severity = "WARNING" if raw_level == "WARN" else raw_level
    ts = m.group("timestamp")
    parsed = parse_dt(ts)
    component = m.group("component") or "UNKNOWN"
    event = m.group("event") or "MESSAGE"
    message = redact_sensitive_text(m.group("message") or "")
    safe_line = redact_sensitive_text(line)
    return {
        "evidence_id": stable_id("ev", f"{source_path}|{line_no}|{line}"),
        "evidence_type": "LOG_EVENT",
        "source_path": source_path,
        "line": line_no,
        "timestamp": iso(parsed) if parsed else ts,
        "timestamp_verified": bool(parsed),
        "severity": severity,
        "component": component,
        "event": event,
        "message": message[:MAX_EVIDENCE_TEXT],
        "original_text": safe_line[:MAX_EVIDENCE_TEXT],
        "identifiers": extract_identifiers(message),
        "notification_policy": "REQUIRED" if severity in {"ERROR", "CRITICAL", "WARNING"} else ("REVIEW" if severity == "INFO" else "SUPPRESS"),
    }


# ---------------------------------------------------------------------------
# Independent system-health monitor. It scans every line in the bounded tail;
# it does not use lifecycle timestamps, action IDs, or lifecycle filters.
# ---------------------------------------------------------------------------
HEALTH_TERMS: dict[str, str] = {
    "EMERGENCY": "CRITICAL", "FATAL": "CRITICAL", "PANIC": "CRITICAL",
    "CRITICAL": "CRITICAL", "ALERT": "CRITICAL",
    "ERROR": "ERROR", "EXCEPTION": "ERROR", "TRACEBACK": "ERROR",
    "FAILURE": "ERROR", "FAILED": "ERROR", "TIMEOUT": "ERROR",
    "DEADLOCK": "ERROR", "BLOCKED": "ERROR", "UNAVAILABLE": "ERROR",
    "WARNING": "WARNING", "WARN": "WARNING",
}
# Underscores are word characters here: TIMEOUT_SECONDS and PARTIAL_FAILURE
# must not be mistaken for standalone health terms.
HEALTH_TERM_RE = re.compile(
    r"(?<![A-Z0-9_])(" + "|".join(sorted(HEALTH_TERMS, key=len, reverse=True)) + r")(?![A-Z0-9_])",
    re.I,
)


def detect_health_signal(line: str, line_no: int, source_path: str, element_id: str) -> dict[str, Any] | None:
    """Detect real health signals without reclassifying INFO/DEBUG payloads.

    An explicit log-level header is authoritative. INFO/DEBUG/TRACE records are
    not promoted because a nested JSON field contains words such as TIMEOUT,
    FAILED, ERROR, or PARTIAL_FAILURE. For records without a recognized header,
    standalone priority terms may still produce a health signal.
    """
    parsed = LOG_RE.match(line.strip()) or LOG_RE_ALT.match(line.strip())
    declared_raw = (parsed.group("level") if parsed else "").upper() or None
    severity_map = {
        "WARN": "WARNING", "WARNING": "WARNING",
        "ERROR": "ERROR", "CRITICAL": "CRITICAL", "FATAL": "CRITICAL",
        "EMERGENCY": "CRITICAL", "ALERT": "CRITICAL", "PANIC": "CRITICAL",
    }
    declared_severity = severity_map.get(declared_raw) if declared_raw else None

    # Explicit non-priority levels are a hard boundary: body/payload words do
    # not override the producer's declared INFO/DEBUG/TRACE classification.
    if declared_raw in {"INFO", "DEBUG", "TRACE"}:
        return None

    matches = list(HEALTH_TERM_RE.finditer(line))
    terms = [m.group(1).upper() for m in matches]
    derived_severity = None
    if terms:
        rank = {"WARNING": 1, "ERROR": 2, "CRITICAL": 3}
        derived_severity = max((HEALTH_TERMS[t] for t in terms), key=lambda x: rank[x])

    # Explicit priority header wins over words in the message body. This keeps
    # WARN as WARNING even when its text says "upload failed" or "Error=".
    severity = declared_severity or derived_severity
    if severity is None:
        return None
    if declared_raw and declared_severity:
        terms = list(dict.fromkeys(([declared_raw] if declared_raw in HEALTH_TERMS else []) + terms))

    timestamp_text = parsed.group("timestamp") if parsed else None
    parsed_time = parse_dt(timestamp_text) if timestamp_text else None
    component = parsed.group("component") if parsed else None
    event = parsed.group("event") if parsed else None
    message = parsed.group("message") if parsed else line
    safe_line = redact_sensitive_text(line)
    return {
        "schema_version": SCHEMA, "record_type": "SYSTEM_HEALTH_SIGNAL",
        "evidence_id": stable_id("health", f"{source_path}|{line_no}|{line}"),
        "evidence_type": "HEALTH_SIGNAL", "monitor": "SYSTEM_HEALTH",
        "element_id": element_id, "source_path": source_path, "line": line_no,
        "timestamp": iso(parsed_time) if parsed_time else timestamp_text,
        "timestamp_verified": bool(parsed_time), "severity": severity,
        "declared_severity": declared_severity or declared_raw,
        "derived_severity": derived_severity, "effective_severity": severity,
        "matched_terms": list(dict.fromkeys(terms)), "component": component or "UNKNOWN",
        "event": event or "PRIORITY_TERM_DETECTED",
        "message": redact_sensitive_text(message)[:MAX_EVIDENCE_TEXT],
        "original_text": safe_line[:MAX_EVIDENCE_TEXT],
        "notification_policy": "REQUIRED", "notification_required": True,
        "detection_rule": "HEADER_AUTHORITATIVE_ELSE_STANDALONE_PRIORITY_TERMS_LAST_20_LINES",
    }


def select_lifecycle_lines(lines: list[tuple[int, str]], anchor: datetime, seconds: int) -> tuple[list[tuple[int, str]], dict[str, Any]]:
    """Select lifecycle lines relative to the pending element observation time."""
    lower = anchor - timedelta(seconds=max(0, seconds))
    upper = anchor + timedelta(seconds=CLOCK_SKEW_SECONDS)
    selected: list[tuple[int, str]] = []
    stats = Counter()
    for line_no, line in lines:
        match = re.search(r"\[(?P<ts>\d{4}-\d{2}-\d{2}[^\]]+)\]", line)
        event_time = parse_dt(match.group("ts")) if match else None
        if not event_time:
            stats["unverified_time_excluded"] += 1
        elif event_time < lower:
            stats["before_observation_window_excluded"] += 1
        elif event_time > upper:
            stats["after_observation_window_excluded"] += 1
        else:
            selected.append((line_no, line))
            stats["within_observation_window"] += 1
    metadata = dict(stats)
    metadata.update({
        "policy": "OBSERVATION_TIME_WINDOW",
        "anchor": iso(anchor), "window_start": iso(lower), "window_end": iso(upper),
        "window_seconds": seconds, "timestamp_filter_applied": True,
    })
    return selected, metadata


# ---------------------------------------------------------------------------
# Structured result and evidence extraction
# ---------------------------------------------------------------------------
BUSINESS_STATUS_FIELDS = {"status", "outcome", "upload_state", "publish_status", "operation_status", "platform_status"}
NON_RESULT_MESSAGES = {"message", "notes", "description", "reason"}


def collect_structured_evidence(value: Any, source_path: str, path: str = "$", out: list[dict[str, Any]] | None = None, _depth: int = 0) -> list[dict[str, Any]]:
    out = out if out is not None else []
    if _depth > 32 or len(out) >= MAX_STRUCTURED_EVIDENCE:
        return out
    if isinstance(value, dict):
        for key, child in value.items():
            if len(out) >= MAX_STRUCTURED_EVIDENCE:
                break
            child_path = f"{path}.{key}"
            key_l = str(key).lower()
            if key_l in BUSINESS_STATUS_FIELDS and not isinstance(child, (dict, list)) and child is not None and len(out) < MAX_STRUCTURED_EVIDENCE:
                out.append({
                    "evidence_id": stable_id("ev", f"{source_path}|{child_path}|{child}"),
                    "evidence_type": "STRUCTURED_STATUS",
                    "source_path": source_path,
                    "json_path": child_path,
                    "field": str(key),
                    "value": child,
                    "timestamp": None,
                    "severity": "INFO",
                    "notification_policy": "SUPPRESS",
                })
            elif key_l in {"error", "error_code", "error_message", "failure_reason"} and child not in (None, "", False) and len(out) < MAX_STRUCTURED_EVIDENCE:
                out.append({
                    "evidence_id": stable_id("ev", f"{source_path}|{child_path}|{child}"),
                    "evidence_type": "STRUCTURED_ERROR",
                    "source_path": source_path,
                    "json_path": child_path,
                    "field": str(key),
                    "value": child if isinstance(child, (str, int, float, bool)) else canonical_json(child),
                    "severity": "ERROR",
                    "notification_policy": "REQUIRED",
                })
            collect_structured_evidence(child, source_path, child_path, out, _depth + 1)
    elif isinstance(value, list):
        for i, child in enumerate(value):
            collect_structured_evidence(child, source_path, f"{path}[{i}]", out, _depth + 1)
    return out


def _normalize_platform_status(value: Any, message: Any, raw: Any) -> str:
    """Normalize platform status without converting uncertain uploads to failures."""
    status = str(value or "unknown").strip().lower().replace("-", "_").replace(" ", "_")
    message_text = str(message or "").lower()
    raw_text = canonical_json(raw).lower() if raw is not None else ""
    uncertainty_markers = (
        "result_uncertain", "upload_uncertain", "uncertain", "reconcile before retry",
        "reconciliation_required", "unknown_upload_result",
    )
    if any(marker in message_text or marker in raw_text for marker in uncertainty_markers):
        return "uncertain"
    aliases = {
        "success": "published", "successful": "published", "uploaded": "published",
        "complete": "completed", "completed": "completed", "error": "failed",
        "failure": "failed", "pending_upload": "pending",
    }
    return aliases.get(status, status)


def _platform_result(value: dict[str, Any], source_path: str, path: str) -> dict[str, Any] | None:
    """Extract one compact platform outcome from a worker payload.

    File identity and provenance belong to WORKER_RESULT, not every platform
    row. This keeps the normalized result useful without repeating the same
    file/path/source metadata for Facebook, YouTube, etc.
    """
    platform = value.get("platform") or value.get("platform_name")
    upload = value.get("upload") if isinstance(value.get("upload"), dict) else {}
    status = value.get("status") or value.get("outcome") or upload.get("upload_state")
    has_payload = bool(platform and (status or upload.get("platform_url") or upload.get("platform_id")))
    if not has_payload:
        return None

    message = value.get("message") or value.get("error_message") or value.get("error")
    normalized = _normalize_platform_status(status, message, value)
    return {
        "name": str(platform).strip().lower(),
        "status": normalized,
        # Internal normalization fields. _aggregate_platform_results moves these
        # to WORKER_RESULT.subject so they are never duplicated per platform.
        "file_name": value.get("file_name") or value.get("filename"),
        "file_path": value.get("file_path") or value.get("path"),
        "record_id": value.get("record_id") or value.get("recordId"),
        "declared_status": status,
        "message": redact_sensitive_text(message)[:MAX_EVIDENCE_TEXT] if message is not None else None,
        "platform_id": value.get("platform_id") or upload.get("platform_id"),
        "url": value.get("platform_url") or upload.get("platform_url"),
        "published": value.get("published") if "published" in value else upload.get("published"),
        "http_status": value.get("http_status") if "http_status" in value else upload.get("http_status"),
        "uploaded_at": value.get("uploaded_at") or upload.get("uploaded_at"),
        "metadata_path": value.get("metadata_path"),
        "error_code": value.get("error_code") or (message.split(":", 1)[0] if isinstance(message, str) and "_UNCERTAIN" in message else None),
        "requires_reconciliation": normalized == "uncertain",
        "source_json_path": path,
    }



def _worker_identifiers(value: dict[str, Any] | None) -> dict[str, list[str]]:
    """Keep correlation identifiers only; platform/file details have dedicated homes."""
    source = value or {}
    allowed = {
        "command_id", "execution_id", "action_id", "element_id",
        "request_id", "operation_id", "job_id", "correlation_id",
        "record_id", "sha256",
    }
    result: dict[str, list[str]] = {}
    for key in allowed:
        values = source.get(key, [])
        if isinstance(values, (str, int)):
            values = [values]
        if isinstance(values, list):
            clean = sorted({str(v) for v in values if v not in (None, "")})
            if clean:
                result[key] = clean
    return result


def _aggregate_platform_results(platform_rows: list[dict[str, Any]], source_path: str,
                                source_paths: list[str], source_json_paths: list[str],
                                execution_id: Any = None, command_id: Any = None,
                                action_id: Any = None, element_id: Any = None,
                                worker: Any = None, identifiers: dict[str, list[str]] | None = None) -> dict[str, Any]:
    """Build one normalized WORKER_RESULT for one worker execution.

    The result has a single owner for each piece of information:
      * subject      -> file identity
      * platforms    -> platform-specific outcome
      * summary      -> aggregate counts/status
      * facts        -> generator-ready semantic facts
      * identifiers  -> correlation identity
      * provenance   -> audit/source references

    No raw payload is copied into the normalized result and no file/source field
    is repeated inside every platform row.
    """
    by_platform: dict[str, dict[str, Any]] = {}
    platform_source_paths: dict[str, set[str]] = defaultdict(set)
    for row in platform_rows:
        name = str(row.get("name") or row.get("platform") or "unknown").strip().lower()
        current = by_platform.get(name)
        if current is None:
            by_platform[name] = {k: v for k, v in row.items() if k not in {"source_json_path", "file_name", "file_path", "record_id"}}
        else:
            merged = dict(current)
            for key, value in row.items():
                if key in {"source_json_path", "file_name", "file_path", "record_id"}:
                    continue
                if value not in (None, "", [], {}):
                    merged[key] = value
            by_platform[name] = merged
        source_ref = row.get("source_json_path")
        if source_ref:
            platform_source_paths[name].add(str(source_ref))

    platforms = [by_platform[name] for name in sorted(by_platform)]
    counts = Counter(str(row.get("status") or "unknown").lower() for row in platforms)
    published = counts.get("published", 0) + counts.get("completed", 0)
    failed = counts.get("failed", 0)
    uncertain = counts.get("uncertain", 0)
    pending = counts.get("pending", 0) + counts.get("in_progress", 0) + counts.get("running", 0)

    if published and (failed or uncertain or pending):
        overall_status = "partial"
    elif published and not (failed or uncertain or pending):
        overall_status = "published" if len(platforms) == 1 else "completed"
    elif uncertain:
        overall_status = "uncertain"
    elif failed:
        overall_status = "failed"
    elif pending:
        overall_status = "in_progress"
    else:
        overall_status = "unknown"

    first_subject = next((r for r in platforms if r.get("platform_id") or r.get("url") or r.get("message")), platforms[0] if platforms else {})
    record_id = next((r.get("record_id") for r in platform_rows if r.get("record_id")), None)
    file_path = next((r.get("file_path") for r in platform_rows if r.get("file_path")), None)
    file_name = next((r.get("file_name") for r in platform_rows if r.get("file_name")), None)

    ids = _worker_identifiers(identifiers)
    if execution_id:
        ids.setdefault("execution_id", [str(execution_id)])
    if command_id:
        ids.setdefault("command_id", [str(command_id)])
    if action_id:
        ids.setdefault("action_id", [str(action_id)])
    if element_id:
        ids.setdefault("element_id", [str(element_id)])
    if record_id:
        ids.setdefault("record_id", [str(record_id)])
    ids = {str(k): sorted({str(v) for v in values if v not in (None, "")}) for k, values in ids.items() if values}

    identity = "|".join(str(x or "") for x in (
        worker, execution_id, command_id, action_id, record_id, file_path, file_name,
        ",".join(sorted(by_platform)),
    ))

    facts: list[str] = []
    for row in platforms:
        name = str(row.get("name") or "Platform").replace("_", " ").title()
        name = {"Youtube": "YouTube", "Facebook": "Facebook", "Tiktok": "TikTok"}.get(name, name)
        status = str(row.get("status") or "unknown").lower()
        if status in {"published", "completed"} or row.get("published") is True:
            facts.append(f"{name} publication succeeded.")
        elif status == "uncertain":
            facts.append(f"{name} publication result is uncertain.")
            if row.get("requires_reconciliation"):
                facts.append(f"{name} requires reconciliation before retry.")
        elif status in {"failed", "error"}:
            facts.append(f"{name} publication failed.")
        elif status in {"pending", "in_progress", "running"}:
            facts.append(f"{name} publication is still in progress.")

    keywords = sorted({
        str(token).lower().replace("-", "_")
        for token in (
            overall_status,
            *[str(r.get("status") or "") for r in platforms],
            *[str(r.get("error_code") or "") for r in platforms],
        ) if str(token).strip()
    })

    result = {
        "schema_version": SCHEMA,
        "record_type": "WORKER_RESULT",
        "result_id": stable_id("result", identity),
        "worker": worker or "video.publish",
        "status": overall_status,
        "subject": {
            "file_name": file_name,
            "file_path": file_path,
            "record_id": record_id,
        },
        "platforms": platforms,
        "summary": {
            "platform_count": len(platforms),
            "published": published,
            "failed": failed,
            "uncertain": uncertain,
            "pending": pending,
        },
        "facts": list(dict.fromkeys(facts)),
        "keywords": keywords,
        "identifiers": ids,
        "provenance": {
            "source_paths": sorted({str(p) for p in (source_paths or [source_path]) if p}),
            "source_json_paths": sorted({str(p) for p in source_json_paths if p}),
            "platform_source_json_paths": {k: sorted(v) for k, v in sorted(platform_source_paths.items())},
            "duplicate_source_count": max(0, len(set(source_json_paths)) - len(platforms)),
        },
        "available_to_generator": True,
    }
    return result


def _generic_result_facts(payload: dict[str, Any]) -> list[str]:
    """Build deterministic facts from scalar fields at every useful result depth.

    Worker payloads are not all flat: media.processing returns media metadata,
    source/import paths and a nested output object. Keep the established concise
    machine/tool facts, then project nested scalar values into readable facts.
    The original sanitized payload is retained separately as raw_result.
    """
    facts: list[str] = []

    for row in payload.get("tools", []) if isinstance(payload.get("tools"), list) else []:
        if not isinstance(row, dict):
            continue
        name = str(row.get("tool") or row.get("name") or "tool").strip()
        available = row.get("available")
        if isinstance(available, bool):
            facts.append(f"{name} is {'available' if available else 'unavailable'}.")

    for row in payload.get("runtime", []) if isinstance(payload.get("runtime"), list) else []:
        if not isinstance(row, dict):
            continue
        name = str(row.get("engine") or row.get("name") or "runtime component").strip()
        running = row.get("running")
        if isinstance(running, bool):
            facts.append(f"{name} is {'running' if running else 'not running'}.")

    summary = payload.get("summary")
    if isinstance(summary, dict):
        tools_total = summary.get("tools_total")
        tools_available = summary.get("tools_available")
        engines_total = summary.get("engines_total")
        engines_running = summary.get("engines_running")
        if isinstance(tools_total, int) and isinstance(tools_available, int):
            facts.append(f"{tools_available} of {tools_total} checked tools are available.")
        if isinstance(engines_total, int) and isinstance(engines_running, int):
            facts.append(f"{engines_running} of {engines_total} runtime engines are running.")
    elif isinstance(summary, str) and summary.strip():
        facts.append(f"Summary: {summary.strip()}")

    # Flatten nested scalar metadata without serializing whole dicts/lists.
    # Skip hashes and timestamps in prose; those remain available in raw_result.
    skip_keys = {"timestamp", "sha256", "md5", "checksum", "tools", "runtime", "summary"}
    def walk(value: Any, path: tuple[str, ...] = (), depth: int = 0) -> None:
        if depth > 8 or len(facts) >= 160:
            return
        if isinstance(value, dict):
            for key, child in value.items():
                key_text = str(key)
                if key_text.lower() in skip_keys or child is None:
                    continue
                walk(child, path + (key_text,), depth + 1)
        elif isinstance(value, list):
            for child in value:
                if isinstance(child, (dict, list)):
                    walk(child, path, depth + 1)
                elif child is not None and isinstance(child, (str, int, float, bool)):
                    label = " ".join(x.replace("_", " ") for x in path).strip() or "value"
                    fact = f"{label}: {child}."
                    if fact not in facts:
                        facts.append(fact)
        elif isinstance(value, (str, int, float, bool)):
            label = " ".join(x.replace("_", " ") for x in path).strip() or "value"
            fact = f"{label}: {value}."
            if fact not in facts:
                facts.append(fact)

    walk(payload)
    return list(dict.fromkeys(facts))


def extract_generic_worker_results(value: Any, source_path: str, path: str = "$",
                                   max_depth: int = 32) -> list[dict[str, Any]]:
    """Extract command-level worker results from queue/archive envelopes.

    Supported canonical shape:
      {command_id, execution_id, updates: {status, telemetry, result: {...}}}

    This deliberately requires a worker identity plus a command/execution ID;
    arbitrary JSON objects containing a `result` property are not treated as
    worker output.
    """
    results: list[dict[str, Any]] = []

    def walk(node: Any, node_path: str, depth: int) -> None:
        if depth > max_depth or len(results) >= MAX_WORKER_RESULTS:
            return
        if isinstance(node, dict):
            updates = node.get("updates")
            if isinstance(updates, dict) and isinstance(updates.get("result"), dict):
                telemetry = updates.get("telemetry") if isinstance(updates.get("telemetry"), dict) else {}
                execution = updates.get("execution") if isinstance(updates.get("execution"), dict) else {}
                worker = (
                    telemetry.get("worker_id")
                    or updates.get("worker")
                    or node.get("worker")
                )
                command_id = node.get("command_id") or updates.get("command_id")
                execution_id = node.get("execution_id") or updates.get("execution_id")
                node_state = node.get("state") if isinstance(node.get("state"), dict) else {}
                status = (
                    updates.get("status")
                    or execution.get("state")
                    or node.get("status")
                    or node_state.get("current")
                )
                if worker and (command_id or execution_id) and status:
                    payload = updates["result"]
                    normalized_status = str(status).strip().lower().replace("-", "_").replace(" ", "_")
                    status_aliases = {
                        "success": "completed", "successful": "completed",
                        "complete": "completed", "failure": "failed", "error": "failed",
                    }
                    normalized_status = status_aliases.get(normalized_status, normalized_status)
                    identity = "|".join(str(x or "") for x in (
                        worker, command_id, execution_id,
                    ))
                    safe_payload = sanitize_structured_value(payload)
                    facts = _generic_result_facts(payload)
                    notes = updates.get("notes") if isinstance(updates.get("notes"), list) else []
                    note_message = next((
                        str(item.get("message")) for item in reversed(notes)
                        if isinstance(item, dict) and item.get("message")
                    ), None)
                    message = updates.get("message") or node.get("message") or note_message
                    result_summary = payload.get("summary") if isinstance(payload.get("summary"), (dict, list, str, int, float, bool)) else {}
                    execution_context = extract_queue_execution_context(node)
                    identifiers = extract_identifiers(node)
                    results.append({
                        "schema_version": SCHEMA,
                        "record_type": "WORKER_RESULT",
                        "worker": str(worker),
                        "status": normalized_status,
                        "declared_status": str(status),
                        "message": redact_sensitive_text(message) if message is not None else None,
                        "result_id": stable_id("result", identity),
                        "execution_id": execution_id,
                        "command_id": command_id,
                        "runtime_id": execution_context.get("runtime_id"),
                        "runtime_session_id": execution_context.get("runtime_session_id"),
                        "machine_id": execution_context.get("machine_id"),
                        "worker_process_id": execution_context.get("worker_process_id"),
                        "worker_alive": execution_context.get("worker_alive"),
                        "started_at": execution_context.get("started_at"),
                        "completed_at": execution_context.get("completed_at"),
                        "duration_ms": execution_context.get("duration_ms"),
                        "execution_context": execution_context,
                        "machine": safe_payload.get("machine") if isinstance(safe_payload, dict) else None,
                        "script_name": safe_payload.get("ScriptName") if isinstance(safe_payload, dict) else None,
                        "script_version": safe_payload.get("ScriptVersion") if isinstance(safe_payload, dict) else None,
                        "summary": result_summary,
                        "tools": safe_payload.get("tools", []) if isinstance(safe_payload, dict) else [],
                        "runtime_components": safe_payload.get("runtime", []) if isinstance(safe_payload, dict) else [],
                        "facts": facts,
                        "raw_result": safe_payload,
                        "source_paths": [source_path],
                        "source_json_paths": [node_path + ".updates.result"],
                        "identifiers": identifiers,
                        "available_to_generator": True,
                    })
                    # Do not descend into this envelope: its nested result is
                    # already represented as one command-level worker result.
                    return

            for key, child in node.items():
                walk(child, f"{node_path}.{key}", depth + 1)
        elif isinstance(node, list):
            for index, child in enumerate(node):
                walk(child, f"{node_path}[{index}]", depth + 1)

    walk(value, path, 0)
    return results


def extract_worker_results(value: Any, source_path: str, path: str = "$",
                           out: list[dict[str, Any]] | None = None, _depth: int = 0) -> list[dict[str, Any]]:
    """Extract one WORKER_RESULT per worker execution, not one per platform.

    Platform rows are grouped only when they are siblings in the same `videos[]`
    collection and share operation/file identity. Other worker result shapes keep
    their existing one-result-per-platform behavior for compatibility.
    """
    out = out if out is not None else []
    if _depth > 32 or len(out) >= MAX_WORKER_RESULTS:
        return out

    candidates: list[tuple[dict[str, Any], str, str, Any]] = []

    def walk(node: Any, node_path: str, ancestors: list[dict[str, Any]], depth: int) -> None:
        if depth > 32 or len(candidates) >= MAX_WORKER_RESULTS:
            return
        if isinstance(node, dict):
            row = _platform_result(node, source_path, node_path)
            if row:
                parent = ancestors[-1] if ancestors else {}
                candidates.append((row, node_path, node_path.rsplit("[", 1)[0] if re.search(r"\[\d+\]$", node_path) else "", parent))
            nested = node.get("value")
            if isinstance(nested, str) and nested.lstrip().startswith("{"):
                try:
                    walk(json.loads(nested), node_path + ".value(parsed)", ancestors + [node], depth + 1)
                except json.JSONDecodeError:
                    pass
            for key, child in node.items():
                if key == "value" and isinstance(child, str):
                    continue
                walk(child, f"{node_path}.{key}", ancestors + [node], depth + 1)
        elif isinstance(node, list):
            for index, child in enumerate(node):
                walk(child, f"{node_path}[{index}]", ancestors, depth + 1)

    walk(value, path, [], _depth)
    if not candidates:
        return out

    # The `videos[]` array is the declared multi-platform result collection used
    # by video.publish. Group only sibling rows with matching record/file identity.
    groups: dict[tuple[str, str, str, str], list[tuple[dict[str, Any], str, str, Any]]] = defaultdict(list)
    singles: list[tuple[dict[str, Any], str, str, Any]] = []
    for item in candidates:
        row, node_path, parent_array_path, parent = item
        is_video_collection = bool(parent_array_path and parent_array_path.rsplit(".", 1)[-1].lower() == "videos")
        if is_video_collection:
            identity = (
                parent_array_path,
                str(row.get("record_id") or ""),
                str(row.get("file_path") or row.get("file_name") or ""),
                str(row.get("name") or row.get("platform") or ""),
            )
            # Grouping key omits platform; platform is represented inside group.
            group_key = (identity[0], identity[1], identity[2], "video.publish")
            groups[group_key].append(item)
        else:
            singles.append(item)

    # Also coalesce duplicate video[] branches (e.g. $.videos and
    # $.updates.result.videos) when they describe the same execution/file.
    video_groups: dict[tuple[str, str, str], list[tuple[dict[str, Any], str, str, Any]]] = defaultdict(list)
    for key, items in groups.items():
        _, record_id, file_identity, worker_name = key
        execution = extract_identifiers(value)
        execution_id = next(iter(execution.get("execution_id", [])), "")
        command_id = next(iter(execution.get("command_id", [])), "")
        video_groups[(str(execution_id), str(command_id), f"{record_id}|{file_identity}")].extend(items)

    identifiers = extract_identifiers(value)
    execution_id = next(iter(identifiers.get("execution_id", [])), None)
    command_id = next(iter(identifiers.get("command_id", [])), None)
    action_id = next(iter(identifiers.get("action_id", [])), None)
    for group_items in video_groups.values():
        platform_rows = [x[0] for x in group_items]
        paths = [x[1] for x in group_items]
        # Deduplicate platform rows before aggregation; duplicate branches remain
        # represented in source_json_paths and are counted later by provenance.
        unique_rows: dict[str, dict[str, Any]] = {}
        for row in platform_rows:
            unique_rows[str(row.get("name") or row.get("platform"))] = row
        result = _aggregate_platform_results(
            list(unique_rows.values()), source_path, [source_path], paths,
            execution_id, command_id, action_id, None, "video.publish", identifiers=identifiers,
        )
        out.append(result)

    for row, node_path, _, _ in singles:
        platform = row.get("name") or row.get("platform")
        record = row.get("record_id")
        single_identifiers = dict(identifiers)
        if record:
            single_identifiers.setdefault("record_id", [str(record)])
        result = _aggregate_platform_results(
            [row], source_path, [source_path], [node_path],
            execution_id, command_id, action_id, None, None, identifiers=single_identifiers,
        )
        out.append(result)
    return out


def extract_terms(text: str) -> Counter[str]:
    aliases = {"warn": "warning", "exception": "error", "upload_confirmed": "upload_confirmed"}
    vocabulary = {
        "error", "warning", "debug", "critical", "failed", "failure", "success", "successful",
        "completed", "complete", "partial_failure", "published", "upload_start", "upload_confirmed",
        "upload_failed", "video_retained_for_retry", "blocked", "running", "processing", "in_progress",
        "reconcile", "uncertain", "retrying", "signal_sync_fail", "worker_start", "command_route",
    }
    found: Counter[str] = Counter()
    for word in re.findall(r"[A-Za-z][A-Za-z0-9_:-]*", text.lower()):
        normalized = aliases.get(word, word)
        if normalized in vocabulary:
            found[normalized] += 1
    return found


def collect_expected_platforms(value: Any, output: set[str] | None = None, _depth: int = 0) -> list[str]:
    output = output if output is not None else set()
    if _depth > 32:
        return sorted(output)
    if isinstance(value, dict):
        for key, child in value.items():
            if str(key).lower() in {"platforms", "required_platforms", "target_platforms"} and isinstance(child, list):
                for item in child:
                    if isinstance(item, str) and item.strip():
                        output.add(item.strip().lower())
            collect_expected_platforms(child, output, _depth + 1)
    elif isinstance(value, list):
        for child in value:
            collect_expected_platforms(child, output, _depth + 1)
    return sorted(output)


def collect_final_action_statuses(value: Any, output: list[str] | None = None, _depth: int = 0) -> list[str]:
    """Capture only action-level final status objects, not per-platform rows."""
    output = output if output is not None else []
    if _depth > 32:
        return sorted(set(output))
    if isinstance(value, dict):
        keys = {str(k).lower() for k in value}
        status = value.get("status") or value.get("outcome")
        has_action_identity = bool(keys & {"command_id", "execution_id", "action_id", "worker"})
        has_action_scope = bool(keys & {"platforms", "required_platforms", "videos", "result"})
        if has_action_identity and has_action_scope and isinstance(status, str):
            token = status.strip().lower().replace("-", "_").replace(" ", "_")
            if token in {"success", "successful", "completed", "failed", "failure", "partial_failure", "partial"}:
                output.append(token)
        for child in value.values():
            collect_final_action_statuses(child, output, _depth + 1)
    elif isinstance(value, list):
        for child in value:
            collect_final_action_statuses(child, output, _depth + 1)
    return sorted(set(output))


def make_element_id(element: dict[str, Any], source_path: Path | None) -> str:
    supplied = element.get("element_id") or element.get("id")
    if supplied and str(supplied).strip():
        return str(supplied).strip()
    seed = "|".join([
        str(source_path or ""),
        str(element.get("_input_line", "")),
        canonical_json({k: v for k, v in element.items() if not str(k).startswith("_")}),
    ])
    return stable_id("element", seed)


def extract_queue_execution_context(value: Any) -> dict[str, Any]:
    """Extract lifecycle metadata from a queue state-signal envelope."""
    if not isinstance(value, dict):
        return {}

    updates = value.get("updates") if isinstance(value.get("updates"), dict) else {}
    telemetry = updates.get("telemetry") if isinstance(updates.get("telemetry"), dict) else {}
    execution = updates.get("execution") if isinstance(updates.get("execution"), dict) else {}

    def first_value(*items: Any) -> Any:
        return next((item for item in items if item not in (None, "", [], {})), None)

    context = {
        "worker": first_value(telemetry.get("worker_id"), updates.get("worker"), value.get("worker")),
        "status": first_value(updates.get("status"), execution.get("state"), value.get("status")),
        "started_at": first_value(updates.get("started_at"), telemetry.get("started_at"), value.get("started_at")),
        "completed_at": first_value(updates.get("completed_at"), telemetry.get("completed_at"), value.get("completed_at")),
        "failure_reason": first_value(updates.get("failure_reason"), value.get("failure_reason")),
        "error_message": first_value(updates.get("error_message"), value.get("error_message"), updates.get("message"), value.get("message")),
        "execution_id": first_value(updates.get("execution_id"), value.get("execution_id")),
        "command_id": first_value(value.get("command_id"), updates.get("command_id")),
        "runtime_id": first_value(telemetry.get("runtime_id"), updates.get("runtime_id"), value.get("runtime_id")),
        "runtime_session_id": first_value(telemetry.get("runtime_session_id"), updates.get("runtime_session_id"), value.get("runtime_session_id")),
        "machine_id": first_value(telemetry.get("machine_id"), updates.get("machine_id"), value.get("machine_id")),
        "duration_ms": first_value(telemetry.get("duration_ms"), updates.get("duration_ms")),
        "worker_process_id": first_value(telemetry.get("worker_process_id"), updates.get("worker_process_id")),
        "worker_alive": first_value(telemetry.get("worker_alive"), updates.get("worker_alive")),
        "heartbeat_at": first_value(telemetry.get("heartbeat_at"), updates.get("heartbeat_at")),
        "organization": first_value(updates.get("organization"), value.get("organization")),
        "engine": first_value(updates.get("engine"), value.get("engine")),
        "execution_phase": first_value(execution.get("phase")),
        "execution_mode": first_value(execution.get("mode")),
        "execution_progress": first_value(execution.get("progress")),
        "attempts": first_value(execution.get("attempts")),
        "timeout_seconds": first_value(execution.get("timeout_seconds")),
    }
    return {key: item for key, item in context.items() if item is not None}


def extract_element(element: dict[str, Any], root: Path, window_seconds: int) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    requested_path = requested_source_path_from_element(element, root)
    path = source_path_from_element(element, root)
    observation = element.get("observation") if isinstance(element.get("observation"), dict) else {}
    source_event = observation.get("event") if isinstance(observation.get("event"), dict) else {}
    source_behavior = observation.get("behavior") if isinstance(observation.get("behavior"), dict) else {}
    appended_evidence = observation.get("evidence") if isinstance(observation.get("evidence"), dict) else {}
    appended_lines_value = appended_evidence.get("lines")
    if isinstance(appended_lines_value, str):
        appended_lines = [appended_lines_value]
    elif isinstance(appended_lines_value, list):
        appended_lines = [str(x) for x in appended_lines_value if x is not None]
    else:
        appended_lines = []
    is_appended_log_batch = (
        str(source_event.get("type") or element.get("event_type") or "").upper() == "LOG_APPEND_BATCH"
        and bool(appended_lines)
    )
    source_text = str(path or requested_path) if (path or requested_path) else None
    source_resolution = (
        "APPENDED_LOG_EVIDENCE" if is_appended_log_batch and (not path or not path.exists())
        else "DIRECT" if requested_path and path == requested_path and path.exists()
        else "LIFECYCLE_FALLBACK" if requested_path and path and path.exists() and path != requested_path
        else "NOT_FOUND" if requested_path
        else "SOURCE_PATH_MISSING"
    )
    element_id = make_element_id(element, path)
    result: dict[str, Any] = {
        "schema_version": SCHEMA, "record_type": "ELEMENT_EXTRACTION", "worker_version": VERSION,
        "element_id": element_id, "input_line": element.get("_input_line"), "source_path": source_text,
        "requested_source_path": str(requested_path) if requested_path else None,
        "source_resolution": source_resolution,
        "source_observation_id": element.get("source_observation") or element.get("observation_id"),
        "source_event_type": source_event.get("type") or element.get("event_type"),
        "source_change_type": source_event.get("change_type") or element.get("change_type"),
        "source_category": source_event.get("category") or element.get("category"),
        "source_reason": observation.get("reason") or element.get("classification_reason"),
        "source_behavior": source_behavior,
        "status": "SOURCE_PATH_MISSING" if not path else "SOURCE_NOT_FOUND", "identifiers": {},
        "source": {}, "explicit_results": [], "log_events": [], "terms": [],
        "expected_platforms": [], "final_action_statuses": [], "error": None,
        "extracted_at": iso(),
    }
    evidence: list[dict[str, Any]] = []
    worker_results: list[dict[str, Any]] = []
    if not path and not is_appended_log_batch:
        return result, evidence, worker_results, []
    if path and not path.exists() and not is_appended_log_batch:
        result["error"] = {"type": "FileNotFoundError", "message": str(path)}
        return result, evidence, worker_results, []
    try:
        if is_appended_log_batch:
            raw = "\n".join(appended_lines)
            kind = "log"
            meta = {
                "source_mode": "APPENDED_LOG_BATCH",
                "line_count": len(appended_lines),
                "line_start": appended_evidence.get("start_line"),
                "line_end": appended_evidence.get("end_line"),
                "generation": appended_evidence.get("generation"),
                "critical_line_count": appended_evidence.get("critical_line_count"),
                "source_file_exists": bool(path and path.exists()),
            }
        else:
            raw, kind, meta = load_source(path)
        source_meta = element.get("source") if isinstance(element.get("source"), dict) else {}
        source_ts_value = (
            element.get("observed_at")
            or element.get("source_timestamp")
            or element.get("timestamp")
            or element.get("updated_at")
            or element.get("created_at")
            or source_meta.get("observed_at")
            or source_meta.get("timestamp")
        )
        source_ts = parse_dt(source_ts_value)
        filter_meta: dict[str, Any] = {"requested": False, "applied": False}
        if kind == "log":
            # STRICT LOG CONTRACT: load_source() has already bounded this source
            # to its last MAX_LOG_LINES lines. Every parseable event in that tail
            # is evidence. Do not discard lines by timestamp window, freshness,
            # or action-ID correlation: those filters hid independent ERRORs.
            if is_appended_log_batch:
                try:
                    start_line = max(1, int(appended_evidence.get("start_line") or 1))
                except (TypeError, ValueError):
                    start_line = 1
                tail_lines = [
                    (start_line + index, line)
                    for index, line in enumerate(raw.splitlines())
                ]
            else:
                tail_lines = list(enumerate(raw.splitlines(), 1))
            candidate_events = []
            health_events = []
            bounded_tail = tail_lines[:MAX_LOG_EVENTS]

            # MONITOR A — health: inspect every line in the bounded tail and
            # retain all matches as evidence. Notification freshness is applied
            # later, when incidents are built, not during extraction.
            for line_no, line in bounded_tail:
                health_signal = detect_health_signal(line, line_no, source_text, element_id)
                if health_signal:
                    health_events.append(health_signal)

            # MONITOR B — lifecycle: apply the observation-time window only to
            # lifecycle interpretation. Historical/future lines outside this
            # window remain available to Health Monitor but cannot rewrite the
            # current action state.
            if source_ts:
                lifecycle_lines, lifecycle_filter_meta = select_lifecycle_lines(
                    bounded_tail, source_ts, window_seconds
                )
            else:
                lifecycle_lines = bounded_tail
                lifecycle_filter_meta = {
                    "policy": "NO_OBSERVATION_ANCHOR_ALL_BOUNDED_TAIL_LINES",
                    "timestamp_filter_applied": False,
                    "unanchored_lifecycle": True,
                    "selected_line_count": len(lifecycle_lines),
                }

            for line_no, line in lifecycle_lines:
                ev = parse_log_line(line, line_no, source_text)
                if ev:
                    ev["element_id"] = element_id
                    candidate_events.append(ev)
            events = candidate_events
            evidence.extend(health_events)
            result["health_events"] = health_events
            result["health_scan"] = {
                "monitor": "SYSTEM_HEALTH", "policy": "UNFILTERED_LAST_20_LINES",
                "lines_scanned": len(tail_lines[:MAX_LOG_EVENTS]),
                "priority_matches": len(health_events),
                "matched_terms": sorted({term for row in health_events for term in row.get("matched_terms", [])}),
                "timestamp_filter_applied": False, "freshness_filter_applied": False,
                "action_id_filter_applied": False,
            }
            filter_meta = {
                "policy": "LAST_20_LINES_ONLY",
                "timestamp_filter_applied": False,
                "freshness_filter_applied": False,
                "action_correlation_filter_applied": False,
                "tail_line_count": len(tail_lines),
                "candidate_log_event_count": len(candidate_events),
                "selected_event_count": len(events),
                "independent_health_monitor": True,
                "health_lines_scanned": len(tail_lines[:MAX_LOG_EVENTS]),
                "health_priority_matches": len(health_events),
            }
            selected_text = [e.get("original_text", "") for e in events]
            evidence.extend(events)
            result["log_events"] = events
            result["candidate_log_event_count"] = len(candidate_events)
            result["terms"] = [{"term": k, "occurrences": v} for k, v in extract_terms("\n".join(selected_text)).most_common()]
            # Preserve identifiers from every parsed event in the bounded tail.
            ids: dict[str, list[str]] = defaultdict(list)
            for ev in events:
                for key, values in ev.get("identifiers", {}).items():
                    for value in values:
                        if value not in ids[key]:
                            ids[key].append(value)
            result["identifiers"] = dict(ids)
            result["event_limit_reached"] = len(tail_lines) > MAX_LOG_EVENTS
        else:
            result["identifiers"] = extract_identifiers(raw)
            result["expected_platforms"] = collect_expected_platforms(raw)
            result["final_action_statuses"] = collect_final_action_statuses(raw)
            structured_evidence = collect_structured_evidence(raw, source_text)
            execution_context = extract_queue_execution_context(raw)
            if execution_context:
                result["execution_context"] = execution_context
            # Attribute timestamp-less structured evidence to the pending element's
            # observation timestamp when available. Never invent a fresh timestamp.
            evidence_timestamp = (
                source_ts
                or parse_dt(execution_context.get("completed_at"))
                or parse_dt(find_timestamp(raw))
            )
            for ev in structured_evidence:
                ev["element_id"] = element_id
                if not ev.get("timestamp") and evidence_timestamp:
                    ev["timestamp"] = iso(evidence_timestamp)
                    ev["timestamp_verified"] = True
                if execution_context:
                    # Every structured evidence row inherits its surrounding
                    # execution envelope. Status evidence is just as useful as
                    # error evidence for worker identity and lifecycle context.
                    # Preserve the original evidence field/value; context only
                    # enriches it and must never replace its factual meaning.
                    ev["context"] = dict(execution_context)
                    for context_key, context_value in execution_context.items():
                        ev.setdefault(context_key, context_value)
                    if ev.get("evidence_type") == "STRUCTURED_ERROR":
                        if execution_context.get("error_message"):
                            ev["message"] = redact_sensitive_text(execution_context["error_message"])[:MAX_EVIDENCE_TEXT]
                        ev["component"] = execution_context.get("worker") or "QUEUE"
                        ev["event"] = "WORKER_EXECUTION_ERROR"
            evidence.extend(structured_evidence)
            extracted_worker_results = extract_worker_results(raw, source_text)
            generic_worker_results = extract_generic_worker_results(raw, source_text)
       # Preserve both result families.
            extracted_worker_results.extend(generic_worker_results)
            source_identifiers = extract_identifiers(raw)
            source_identifiers.setdefault("element_id", [element_id])
            for worker_result in extracted_worker_results:
                merged_ids = _worker_identifiers(worker_result.get("identifiers") or {})
                filtered_source_identifiers = _worker_identifiers(source_identifiers)
                filtered_source_identifiers["element_id"] = [element_id]
                for key, values in filtered_source_identifiers.items():
                    merged_ids[key] = sorted({str(v) for v in list(merged_ids.get(key, [])) + list(values) if v not in (None, "")})
                worker_result["identifiers"] = merged_ids
                worker_result.setdefault("provenance", {})["source_paths"] = [source_text]
                worker_result["provenance"]["source_json_paths"] = sorted(set(worker_result.get("provenance", {}).get("source_json_paths", [])))
                worker_result["provenance"]["source_paths"] = sorted(set(worker_result["provenance"].get("source_paths", [])))
            worker_results.extend(extracted_worker_results)
            result["terms"] = [{"term": k, "occurrences": v} for k, v in extract_terms(canonical_json(raw)).most_common()]
            result["explicit_results"] = [e for e in evidence if e["evidence_type"] in {"STRUCTURED_STATUS", "STRUCTURED_ERROR"}]
        result["status"] = "EXTRACTED"
        result["observation_timestamp"] = iso(source_ts) if source_ts else None
        result["source"] = {
            "path": source_text, "format": kind,
            "fingerprint": fingerprint(path) if path and path.exists() else None,
            **meta, "timestamp_filter": filter_meta,
        }
        for ev in evidence:
            ev["element_id"] = element_id
        for wr in worker_results:
            wr["element_id"] = element_id
        return result, evidence, worker_results, []
    except PermissionError as exc:
        result["status"] = "SOURCE_ACCESS_DENIED"
        result["error"] = {"type": type(exc).__name__, "message": str(exc)}
    except json.JSONDecodeError as exc:
        result["status"] = "SOURCE_PARSE_ERROR"
        result["error"] = {"type": type(exc).__name__, "message": str(exc)}
    except Exception as exc:
        result["status"] = "EXTRACTION_ERROR"
        result["error"] = {"type": type(exc).__name__, "message": str(exc)}
    return result, evidence, worker_results, []

# ---------------------------------------------------------------------------
# Correlation — strong identifiers only. No generic keyword grouping.
# ---------------------------------------------------------------------------
def expand_log_correlation_units(extractions: list[dict[str, Any]], evidence: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Create one lifecycle unit per log event, then correlate by exact IDs.

    A log source may contain many actions. Event-level units prevent unrelated
    actions in one file from being merged. The later union step can still join
    events that share at least one exact, strong action identifier.
    """
    evidence_by_id = {row.get("evidence_id"): row for row in evidence}
    units: list[dict[str, Any]] = []
    for extraction in extractions:
        if extraction.get("status") != "EXTRACTED" or extraction.get("source", {}).get("format") != "log":
            if extraction.get("status") == "EXTRACTED":
                units.append(extraction)
            continue
        for event in extraction.get("log_events", []):
            ids = event.get("identifiers") or {}
            strong = set()
            for key, values in ids.items():
                if key not in {"command_id", "execution_id", "action_id", "request_id", "operation_id", "job_id", "correlation_id"}:
                    continue
                for value in values:
                    val = str(value).strip()
                    if val:
                        strong.add(key + ":" + val.lower())
            # Events without a strong action identity remain health/evidence
            # records; they cannot be asserted as part of a particular action.
            if not strong:
                continue
            synthetic_id = stable_id("element", extraction["element_id"] + "|" + str(event.get("evidence_id")))
            event["element_id"] = synthetic_id
            evidence_row = evidence_by_id.get(event.get("evidence_id"))
            if evidence_row is not None:
                evidence_row["element_id"] = synthetic_id
            identifiers = {k: list(v) for k, v in ids.items()}
            units.append({
                **{k: v for k, v in extraction.items() if k not in {"element_id", "identifiers", "log_events", "terms"}},
                "element_id": synthetic_id, "parent_element_id": extraction["element_id"],
                "identifiers": identifiers, "log_events": [event],
                "terms": [{"term": k, "occurrences": v} for k, v in extract_terms(event.get("original_text", "")).most_common()],
                "correlation_unit": "EVENT:" + str(event.get("evidence_id")),
            })
    return units


class UnionFind:
    def __init__(self, values: list[str]):
        self.parent = {v: v for v in values}
    def find(self, value: str) -> str:
        if self.parent[value] != value:
            self.parent[value] = self.find(self.parent[value])
        return self.parent[value]
    def union(self, a: str, b: str) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self.parent[rb] = ra


def correlation_tokens(extraction: dict[str, Any]) -> set[str]:
    """Only exact action identifiers can prove two reports are one action."""
    tokens: set[str] = set()
    strong_keys = {"command_id", "commandid", "execution_id", "executionid", "action_id", "actionid",
                   "request_id", "requestid", "operation_id", "operationid", "job_id", "jobid", "correlation_id"}
    for key, values in extraction.get("identifiers", {}).items():
        if key not in strong_keys:
            continue
        for value in values:
            value = str(value).strip()
            if value:
                tokens.add(f"{key}:{value.lower()}")
    return tokens



def correlate(extractions: list[dict[str, Any]]) -> tuple[list[list[dict[str, Any]]], list[dict[str, Any]]]:
    ids = [x["element_id"] for x in extractions]
    uf = UnionFind(ids)
    token_members: dict[str, list[str]] = defaultdict(list)
    for x in extractions:
        for token in correlation_tokens(x):
            token_members[token].append(x["element_id"])
    edges: list[dict[str, Any]] = []
    for token, members in token_members.items():
        unique = list(dict.fromkeys(members))
        if len(unique) < 2:
            continue
        for other in unique[1:]:
            uf.union(unique[0], other)
            edges.append({"identifier": token, "element_ids": [unique[0], other], "basis": "EXACT_SHARED_IDENTIFIER", "confidence": "HIGH"})
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for x in extractions:
        grouped[uf.find(x["element_id"])].append(x)
    return list(grouped.values()), edges


def build_correlation_record(group: list[dict[str, Any]], index: int, edges: list[dict[str, Any]]) -> dict[str, Any]:
    ids = {x["element_id"] for x in group}
    observed: dict[str, set[str]] = defaultdict(set)
    appearances: dict[str, set[str]] = defaultdict(set)
    for x in group:
        for key, vals in x.get("identifiers", {}).items():
            for val in vals:
                token = f"{key}:{val}"
                observed[key].add(str(val))
                appearances[token].add(x["element_id"])
    shared = defaultdict(list)
    for token, members in appearances.items():
        if len(members) >= 2:
            key, val = token.split(":", 1)
            shared[key].append(val)
    relevant_edges = [e for e in edges if set(e["element_ids"]).issubset(ids)]
    group_seed = "|".join(sorted(ids))
    return {
        "schema_version": SCHEMA, "record_type": "CORRELATION_GROUP",
        "group_id": stable_id("group", group_seed), "element_count": len(group),
        "element_ids": sorted(ids),
        "parent_element_ids": sorted({x.get("parent_element_id", x["element_id"]) for x in group}),
        "shared_identifiers": dict(shared),
        "observed_identifiers": {k: sorted(v) for k, v in observed.items()},
        "correlation_evidence": relevant_edges,
        "correlation_basis": "EXACT_SHARED_IDENTIFIERS" if relevant_edges else "ISOLATED_ELEMENT",
        "confidence": "HIGH" if relevant_edges else "NONE", "generated_at": iso(),
    }

# ---------------------------------------------------------------------------
# Lifecycle / outcome classification
# ---------------------------------------------------------------------------
START_EVENTS = {"UPLOAD_START", "WORKER_START", "PROCESS_START", "EXECUTION_START", "COMMAND_START", "SIGNAL_WAITING_FOR_TERMINAL_STATE", "RUNNING", "INGESTED"}
TERMINAL_EVENTS = {"COMPLETED", "UPLOAD_CONFIRMED", "UPLOAD_FAILED", "OPERATION_COMPLETED", "EXECUTION_COMPLETED", "FAILED", "SUCCESS", "PUBLISHED", "PARTIAL_FAILURE"}


def event_is_start(ev: dict[str, Any]) -> bool:
    return str(ev.get("event", "")).upper() in START_EVENTS or str(ev.get("message", "")).lower().strip().endswith("=> running")


def event_is_terminal(ev: dict[str, Any]) -> bool:
    event = str(ev.get("event", "")).upper()
    msg = str(ev.get("message", "")).lower()
    # Per-platform confirmation/failure is terminal for that platform only.
    if event in {"UPLOAD_CONFIRMED", "UPLOAD_FAILED", "PUBLISHED"}:
        return False
    return event in {"COMPLETED", "OPERATION_COMPLETED", "EXECUTION_COMPLETED", "FAILED", "SUCCESS", "PARTIAL_FAILURE"} or any(x in msg for x in ("=> completed", "=> partial_failure", "=> failed", "=> success"))


def event_platform(ev: dict[str, Any]) -> str | None:
    text = " ".join(str(ev.get(k) or "") for k in ("message", "original_text"))
    match = re.search(r"\bplatform\s*=\s*([a-z0-9_-]+)", text, re.I)
    return match.group(1).lower() if match else None


def value_tokens(extractions: list[dict[str, Any]], evidence: list[dict[str, Any]]) -> set[str]:
    tokens: set[str] = set()
    for x in extractions:
        for row in x.get("explicit_results", []):
            tokens.add(str(row.get("value", "")).strip().lower().replace("-", "_").replace(" ", "_"))
            tokens.add(str(row.get("field", "")).strip().lower())
    for ev in evidence:
        if ev.get("evidence_type") == "STRUCTURED_STATUS":
            tokens.add(str(ev.get("value", "")).strip().lower().replace("-", "_").replace(" ", "_"))
        if ev.get("event"):
            tokens.add(str(ev["event"]).lower())
        if ev.get("message"):
            msg = str(ev["message"]).lower()
            for token in ("partial_failure", "upload_failed", "upload_confirmed", "published", "failed", "completed", "running", "success"):
                if token in msg:
                    tokens.add(token)
    return tokens


def _worker_platforms(result: dict[str, Any]) -> list[dict[str, Any]]:
    """Return normalized platform rows for either current or legacy results."""
    rows = result.get("platforms")
    if isinstance(rows, list):
        return [x for x in rows if isinstance(x, dict)]
    rows = result.get("platform_results")
    if isinstance(rows, list):
        return [x for x in rows if isinstance(x, dict)]
    return []


def _worker_subject(result: dict[str, Any]) -> dict[str, Any]:
    subject = result.get("subject")
    if isinstance(subject, dict):
        return subject
    return {
        "file_name": result.get("file_name"),
        "file_path": result.get("file_path"),
        "record_id": result.get("record_id"),
    }


def _worker_identifier(result: dict[str, Any], key: str) -> str | None:
    identifiers = result.get("identifiers")
    if isinstance(identifiers, dict):
        values = identifiers.get(key)
        if isinstance(values, list) and values:
            return str(values[0])
        if isinstance(values, (str, int)) and str(values).strip():
            return str(values)
    legacy = result.get(key)
    return str(legacy) if legacy not in (None, "") else None


def _normalize_outcome_token(value: Any) -> str:
    return str(value or "").strip().lower().replace("-", "_").replace(" ", "_")


def _evidence_context(ev: dict[str, Any]) -> dict[str, Any]:
    context = ev.get("context")
    return context if isinstance(context, dict) else {}


def _evidence_value(ev: dict[str, Any]) -> str:
    value = ev.get("value")
    if value not in (None, "", False):
        return _normalize_outcome_token(value)
    field = _normalize_outcome_token(ev.get("field"))
    if field in {"status", "outcome", "upload_state", "publish_status", "operation_status", "platform_status"}:
        return _normalize_outcome_token(ev.get("message"))
    return ""


def evidence_for_group(group: list[dict[str, Any]], evidence: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return authoritative evidence belonging to the supplied correlation group."""
    ids = {str(x.get("element_id")) for x in group if x.get("element_id")}
    if not ids:
        return []
    return [ev for ev in evidence if str(ev.get("element_id") or "") in ids]


def classify_business_outcome(
    tokens: set[str],
    evidence: list[dict[str, Any]] | None = None,
    worker_results: list[dict[str, Any]] | None = None,
) -> str:
    """Classify business outcome from evidence first, with worker results as enrichment."""
    evidence = evidence or []
    worker_results = worker_results or []
    statuses: set[str] = set()
    for ev in evidence:
        event = _normalize_outcome_token(ev.get("event"))
        field = _normalize_outcome_token(ev.get("field"))
        value = _evidence_value(ev)
        if ev.get("evidence_type") == "STRUCTURED_STATUS":
            statuses.add(value)
        if field in {"status", "outcome", "upload_state", "publish_status", "operation_status", "platform_status"}:
            statuses.add(value)
        if event in {"failed", "success", "completed", "partial_failure", "published", "upload_failed", "upload_confirmed"}:
            statuses.add(event)
        if ev.get("evidence_type") == "STRUCTURED_ERROR":
            statuses.add("failed")
        message = str(ev.get("message") or "").lower()
        for token in ("partial_failure", "upload_failed", "upload_confirmed", "published", "failed", "completed", "running", "success"):
            if re.search(rf"(?<![a-z0-9_]){re.escape(token)}(?![a-z0-9_])", message):
                statuses.add(token)
    for result in worker_results:
        statuses.add(_normalize_outcome_token(result.get("status")))
        for platform_result in _worker_platforms(result):
            statuses.add(_normalize_outcome_token(platform_result.get("status")))
    statuses |= {_normalize_outcome_token(x) for x in tokens if x}
    if "partial_failure" in statuses or "partial" in statuses:
        return "PARTIAL"
    has_success = bool(statuses & {"published", "success", "successful", "uploaded", "completed", "complete", "upload_confirmed"})
    has_failure = bool(statuses & {"failed", "failure", "error", "upload_failed", "exception"})
    has_uncertain = "uncertain" in statuses
    if has_success and (has_failure or has_uncertain):
        return "PARTIAL"
    if has_uncertain:
        return "PARTIAL"
    if has_failure:
        return "FAILED"
    if has_success:
        return "SUCCESS"
    return "UNKNOWN"



def group_events(group: list[dict[str, Any]]) -> list[dict[str, Any]]:
    group_tokens = set().union(*(correlation_tokens(x) for x in group))
    output: list[dict[str, Any]] = []
    strong_keys = {"command_id", "commandid", "execution_id", "executionid", "action_id", "actionid",
                   "request_id", "requestid", "operation_id", "operationid", "job_id", "jobid", "correlation_id"}
    for unit in group:
        for ev in unit.get("log_events", []):
            event_tokens: set[str] = set()
            for key, values in (ev.get("identifiers") or {}).items():
                if key not in strong_keys:
                    continue
                for value in values:
                    value = str(value).strip()
                    if value:
                        event_tokens.add(f"{key}:{value.lower()}")
            if event_tokens.intersection(group_tokens):
                output.append(ev)
    return output



def group_worker_results(group: list[dict[str, Any]], all_results: list[dict[str, Any]]) -> list[dict[str, Any]]:
    ids = {str(x["element_id"]) for x in group}
    matched: list[dict[str, Any]] = []
    for result in all_results:
        result_ids = {str(x) for x in result.get("identifiers", {}).get("element_id", [])}
        if result_ids & ids or str(result.get("element_id") or "") in ids:
            matched.append(result)
    return matched


def make_action_id(group: list[dict[str, Any]]) -> str:
    # Prefer a stable command-level identity. Do not include late-arriving
    # record_id/platform_id values: those would change the action_id mid-run.
    priority = ("command_id", "commandid", "execution_id", "executionid", "action_id", "actionid", "request_id", "requestid", "operation_id", "operationid", "job_id", "jobid", "correlation_id")
    selected: list[str] = []
    for key in priority:
        values = sorted({str(v) for x in group for k, vals in x.get("identifiers", {}).items() if k == key for v in vals})
        if values:
            selected = [f"{key}:{v}" for v in values]
            break
    if selected:
        seed = "|".join(selected)
    else:
        shared_tokens = sorted(set().union(*(correlation_tokens(x) for x in group)))
        seed = "|".join(shared_tokens) if shared_tokens else "|".join(sorted(x["element_id"] for x in group))
    return stable_id("action", seed)


def group_has_action_evidence(
    group: list[dict[str, Any]],
    evidence: list[dict[str, Any]],
    worker_results: list[dict[str, Any]] | None = None,
) -> bool:
    """Determine whether the group contains authoritative action evidence."""
    worker_results = worker_results or []
    relevant_evidence = evidence_for_group(group, evidence)
    if relevant_evidence:
        for ev in relevant_evidence:
            event = str(ev.get("event") or "").upper()
            field = str(ev.get("field") or "").lower()
            value = _normalize_outcome_token(ev.get("value"))
            if ev.get("evidence_type") in {"LOG_EVENT", "HEALTH_SIGNAL", "STRUCTURED_STATUS", "STRUCTURED_ERROR"}:
                if event_is_start(ev) or event_is_terminal(ev):
                    return True
                if event in {"UPLOAD_CONFIRMED", "UPLOAD_FAILED", "PUBLISHED", "WORKER_EXECUTION_ERROR"}:
                    return True
                if field in {"status", "outcome", "upload_state", "publish_status", "operation_status", "platform_status", "failure_reason", "error", "error_code", "error_message"} and value:
                    return True
    for x in group:
        if x.get("explicit_results"):
            return True
        for ev in x.get("log_events", []):
            if event_is_start(ev) or event_is_terminal(ev):
                return True
            if str(ev.get("event", "")).upper() in {"UPLOAD_CONFIRMED", "UPLOAD_FAILED", "PUBLISHED"}:
                return True
    element_ids = {str(x.get("element_id")) for x in group if x.get("element_id")}
    if any(
        element_ids.intersection({str(v) for v in r.get("identifiers", {}).get("element_id", [])})
        or str(r.get("element_id") or "") in element_ids
        for r in worker_results
    ):
        return True
    return False



def build_action_state(group: list[dict[str, Any]], previous: dict[str, Any], results: list[dict[str, Any]], now: datetime, blocked_after: int, action_id_override: str | None = None, evidence: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    action_id = action_id_override or make_action_id(group)
    evidence = evidence or []
    events = group_events(group)
    evidence_for_action = evidence_for_group(group, evidence)
    results_for_group = group_worker_results(group, results)
    timestamps = [parse_dt(e.get("timestamp")) for e in events] + [parse_dt(e.get("timestamp")) for e in evidence_for_action]
    timestamps = [t for t in timestamps if t]
    start_events = [e for e in events if event_is_start(e)]
    terminal_events = [e for e in events if event_is_terminal(e)]
    evidence_start = []
    evidence_terminal = []
    for ev in evidence_for_action:
        event = str(ev.get("event") or "").upper()
        field = str(ev.get("field") or "").lower()
        value = _normalize_outcome_token(ev.get("value"))
        if event_is_start(ev) or value in {"running", "processing", "in_progress", "queued", "ingested"}:
            evidence_start.append(ev)
        if event_is_terminal(ev) or value in {"failed", "failure", "success", "successful", "completed", "complete", "partial_failure", "partial", "cancelled", "canceled"} or (field in {"failure_reason", "error", "error_code", "error_message"} and ev.get("severity") in {"ERROR", "CRITICAL"}):
            evidence_terminal.append(ev)

    # First-seen is the worker's durable discovery time, not an old timestamp
    # found in a log. It remains stable across subsequent polling cycles.
    first_seen = parse_dt(previous.get("first_seen_at")) or now
    started = parse_dt(previous.get("started_at")) or min(
        (parse_dt(e.get("timestamp")) for e in (start_events + evidence_start) if parse_dt(e.get("timestamp"))),
        default=None,
    )
    last_event = max(timestamps) if timestamps else parse_dt(previous.get("last_event_at"))
    previous_activity = parse_dt(previous.get("last_activity_at"))
    last_activity = max(
        [x for x in (previous_activity, last_event, started) if x is not None],
        default=first_seen,
    )

    expected_platforms = {
        str(p).lower()
        for item in group
        for p in item.get("expected_platforms", [])
        if str(p).strip()
    }
    platform_starts = {event_platform(e) for e in start_events if event_platform(e)}

    platform_terminal_events = [
        e for e in events
        if str(e.get("event", "")).upper() in {"UPLOAD_CONFIRMED", "UPLOAD_FAILED", "PUBLISHED"}
        and event_platform(e)
    ]
    terminal_platforms = {event_platform(e) for e in platform_terminal_events if event_platform(e)}
    terminal_statuses = {"published", "success", "successful", "uploaded", "failed", "failure", "error", "cancelled", "canceled"}
    for result in results_for_group:
        for row in _worker_platforms(result):
            platform = str(row.get("name") or row.get("platform") or "").lower()
            status = str(row.get("status") or "").lower().replace("-", "_")
            if platform and (status in terminal_statuses or row.get("published") is True):
                terminal_platforms.add(platform)

    explicit_final_statuses = {
        str(status).lower().replace("-", "_")
        for item in group
        for status in item.get("final_action_statuses", [])
    }
    log_final_statuses: set[str] = set()
    for event in terminal_events:
        message = str(event.get("message") or "").lower()
        for token in ("partial_failure", "failed", "failure", "published", "success", "completed"):
            if re.search(rf"\b{re.escape(token)}\b", message):
                log_final_statuses.add(token)
    final_statuses = explicit_final_statuses | log_final_statuses
    has_explicit_global_final = bool(final_statuses & {"success", "successful", "completed", "failed", "failure", "partial_failure", "partial"})
    all_expected_platforms_terminal = bool(expected_platforms) and expected_platforms.issubset(terminal_platforms)
    partial_platform_progress = bool(expected_platforms and terminal_platforms and not all_expected_platforms_terminal)
    structured_start = any(
        str(result.get("status") or "").lower() in {"running", "processing", "in_progress", "queued", "ingested"}
        for result in results_for_group
    )
    structured_start = structured_start or any(
        str(row.get("value") or "").lower() in {"running", "processing", "in_progress", "queued", "ingested"}
        for item in group for row in item.get("explicit_results", [])
    )

    # Platform results are not a final action verdict while a required
    # platform is still outstanding. This prevents Facebook success alone
    # from closing a Facebook+YouTube publication action.
    business_tokens: set[str] = set()
    for item in group:
        for row in item.get("explicit_results", []):
            value = str(row.get("value", "")).strip().lower().replace("-", "_").replace(" ", "_")
            if value:
                business_tokens.add(value)
    for status in final_statuses:
        business_tokens.add(status)
    for ev in evidence_for_action:
        value = _evidence_value(ev)
        if value:
            business_tokens.add(value)
        event = _normalize_outcome_token(ev.get("event"))
        if event:
            business_tokens.add(event)
    evidence_global_final = bool(evidence_terminal)
    if has_explicit_global_final or all_expected_platforms_terminal or evidence_global_final:
        business = classify_business_outcome(business_tokens, evidence_for_action, results_for_group)
        if business == "UNKNOWN" and all_expected_platforms_terminal:
            successes = any(
                str(row.get("status") or "").lower() in {"published", "success", "successful", "uploaded"} or row.get("published") is True
                for result in results_for_group for row in _worker_platforms(result)
            )
            failures = any(
                str(row.get("status") or "").lower() in {"failed", "failure", "error"}
                for result in results_for_group for row in _worker_platforms(result)
            )
            business = "PARTIAL" if successes and failures else ("FAILED" if failures else ("SUCCESS" if successes else "UNKNOWN"))
    else:
        business = "UNKNOWN"

    # Only action-level terminal evidence or completion of every required
    # platform closes the action. Per-platform success/failure alone does not.
    lifecycle_terminal = bool(terminal_events) or bool(evidence_terminal) or has_explicit_global_final or all_expected_platforms_terminal
    # The inactivity window starts from the latest real event, not from the
    # first time the action entered this worker. Repeated reads of the same
    # evidence do not refresh last_activity_at.
    deadline = last_activity + timedelta(seconds=blocked_after)
    if lifecycle_terminal:
        lifecycle = "COMPLETED"
        outcome = business if business != "UNKNOWN" else ("COMPLETED" if terminal_events else "UNKNOWN")
        reason = "TERMINAL_EVIDENCE_FOUND" if terminal_events or evidence_terminal or has_explicit_global_final or all_expected_platforms_terminal else "NO_TERMINAL_EVIDENCE"
        monitoring = "CLOSED"
    else:
        has_started = bool(
            start_events or evidence_start or structured_start
            or previous.get("started_at") or previous.get("lifecycle") == "RUNNING"
        )
        # A newly discovered action is first reported as IN_PROGRESS. Timeout
        # is evaluated only on a later observation of an already tracked action.
        inactivity = (now - last_activity).total_seconds()
        if has_started and previous and inactivity >= blocked_after:
            lifecycle, outcome, reason, monitoring = "BLOCKED", "BLOCKED", "TERMINAL_EVIDENCE_TIMEOUT", "TIMED_OUT"
        elif has_started:
            lifecycle, outcome, reason, monitoring = "RUNNING", "IN_PROGRESS", "START_EVIDENCE_FOUND_WAITING_FOR_TERMINAL", "MONITORING"
        else:
            lifecycle, outcome, reason, monitoring = "UNKNOWN", "UNKNOWN", "NO_START_OR_TERMINAL_EVIDENCE", "OBSERVING"

    prior_outcome = previous.get("outcome")
    late_reconciled = prior_outcome == "BLOCKED" and outcome not in {"BLOCKED", "IN_PROGRESS", "UNKNOWN"}

    observation_anchors = [parse_dt(x.get("observation_timestamp")) for x in group]
    observation_anchors = [x for x in observation_anchors if x]
    state_as_of = max(observation_anchors) if observation_anchors else (max(timestamps) if timestamps else now)
    timeline_sources = events + [e for e in evidence_for_action if e.get("evidence_type") != "LOG_EVENT"]
    ordered_events = sorted(timeline_sources, key=lambda e: parse_dt(e.get("timestamp")) or datetime.min.replace(tzinfo=timezone.utc))
    timeline = []
    for event in ordered_events:
        event_time = parse_dt(event.get("timestamp"))
        relation = "UNVERIFIED_TIME" if not event_time else ("AFTER_OBSERVATION_CLOCK_SKEW" if event_time > state_as_of else ("CURRENT_STATE_AT_OBSERVATION" if event_time == state_as_of else "HISTORICAL_TRANSITION"))
        timeline.append({
            "evidence_id": event.get("evidence_id"), "timestamp": event.get("timestamp"),
            "component": event.get("component"), "event": event.get("event"),
            "message": event.get("message"), "source_path": event.get("source_path"),
            "line": event.get("line"), "temporal_relation": relation,
        })
    at_or_before = [e for e in ordered_events if parse_dt(e.get("timestamp")) and parse_dt(e.get("timestamp")) <= state_as_of]
    current_state_event = at_or_before[-1] if at_or_before else None

    return {
        "schema_version": SCHEMA, "record_type": "ACTION_STATE", "action_id": action_id,
        "element_ids": sorted(x["element_id"] for x in group),
        "parent_element_ids": sorted({x.get("parent_element_id", x["element_id"]) for x in group}),
        "correlation_identifiers": sorted({token for x in group for token in correlation_tokens(x)}),
        "first_seen_at": iso(first_seen), "started_at": iso(started) if started else None,
        "last_event_at": iso(last_event) if last_event else None,
        "last_activity_at": iso(last_activity),
        "in_progress_candidate_emitted": bool(
            previous.get("in_progress_candidate_emitted")
            or outcome == "IN_PROGRESS"
        ),
        "state_as_of": iso(state_as_of),
        "current_state_event": ({"evidence_id": current_state_event.get("evidence_id"), "event": current_state_event.get("event"), "timestamp": current_state_event.get("timestamp"), "component": current_state_event.get("component"), "message": current_state_event.get("message")} if current_state_event else None),
        "historical_transition_count": sum(1 for x in timeline if x["temporal_relation"] == "HISTORICAL_TRANSITION"),
        "lifecycle_timeline": timeline,
        "deadline_at": iso(deadline), "last_evaluated_at": iso(now),
        "terminal_evidence_at": iso(max((parse_dt(e.get("timestamp")) for e in (terminal_events + evidence_terminal) if parse_dt(e.get("timestamp"))), default=now)) if lifecycle_terminal else None,
        "lifecycle": lifecycle, "outcome": outcome, "business_outcome": business,
        "monitoring_status": monitoring, "outcome_reason": reason,
        "start_evidence_count": len({str(e.get("evidence_id")) for e in (start_events + evidence_start) if e.get("evidence_id")}), "terminal_evidence_count": len({str(e.get("evidence_id")) for e in (terminal_events + evidence_terminal) if e.get("evidence_id")}) + len(terminal_platforms) + int(has_explicit_global_final),
        "expected_platforms": sorted(expected_platforms), "started_platforms": sorted(platform_starts),
        "terminal_platforms": sorted(terminal_platforms),
        "worker_result_count": len(results_for_group), "blocked_after_seconds": blocked_after,
        "late_terminal_reconciled": late_reconciled,
        "notification_required": outcome in {"IN_PROGRESS", "COMPLETED", "FAILED", "PARTIAL", "BLOCKED", "SUCCESS"},
        "generated_at": iso(now),
    }


def resolve_persisted_action_id(group: list[dict[str, Any]], prior_actions: dict[str, Any]) -> str:
    current = {token for x in group for token in correlation_tokens(x)}
    matches: list[tuple[int, str]] = []
    current_elements = {x["element_id"] for x in group}
    for action_id, state in prior_actions.items():
        if not isinstance(state, dict):
            continue
        old = set(state.get("correlation_identifiers", []))
        overlap = len(current & old)
        if not overlap:
            # When the first observation has no command/execution ID yet,
            # reuse the action identity through a stable source element ID.
            overlap = len(current_elements & set(state.get("element_ids", [])))
        if overlap:
            matches.append((overlap, action_id))
    if matches:
        matches.sort(reverse=True)
        return matches[0][1]
    return make_action_id(group)


def _evidence_execution_detail(ev: dict[str, Any]) -> dict[str, Any]:
    """Extract execution context from evidence without requiring WORKER_RESULT."""
    context = _evidence_context(ev)
    identifiers = ev.get("identifiers") if isinstance(ev.get("identifiers"), dict) else {}
    message = str(ev.get("message") or ev.get("original_text") or "")
    component = ev.get("component")

    def first(*values: Any) -> Any:
        return next((v for v in values if v not in (None, "", [], {})), None)

    def identifier(name: str) -> Any:
        values = identifiers.get(name) or identifiers.get(name.replace("_", ""))
        if isinstance(values, list):
            return first(*values)
        return values

    detail: dict[str, Any] = {}
    mappings = {
        "worker": (context.get("worker"), ev.get("worker"), component),
        "status": (context.get("status"), ev.get("status")),
        "failure_reason": (context.get("failure_reason"), ev.get("failure_reason")),
        "error_message": (context.get("error_message"), ev.get("error_message")),
        "execution_id": (context.get("execution_id"), ev.get("execution_id"), identifier("execution_id")),
        "command_id": (context.get("command_id"), ev.get("command_id"), identifier("command_id")),
        "runtime_id": (context.get("runtime_id"), ev.get("runtime_id"), identifier("runtime_id")),
        "runtime_session_id": (context.get("runtime_session_id"), ev.get("runtime_session_id"), identifier("runtime_session_id")),
        "machine_id": (context.get("machine_id"), ev.get("machine_id"), identifier("machine_id")),
        "worker_process_id": (context.get("worker_process_id"), ev.get("worker_process_id"), identifier("worker_process_id")),
        "started_at": (context.get("started_at"), ev.get("started_at")),
        "completed_at": (context.get("completed_at"), ev.get("completed_at")),
        "duration_ms": (context.get("duration_ms"), ev.get("duration_ms")),
        "organization": (context.get("organization"), ev.get("organization")),
        "queue_engine": (context.get("engine"), ev.get("engine")),
        "execution_phase": (context.get("execution_phase"), ev.get("execution_phase")),
        "execution_mode": (context.get("execution_mode"), ev.get("execution_mode")),
        "execution_progress": (context.get("execution_progress"), ev.get("execution_progress")),
        "attempts": (context.get("attempts"), ev.get("attempts")),
        "timeout_seconds": (context.get("timeout_seconds"), ev.get("timeout_seconds")),
        "component": (component, context.get("component"), ev.get("component")),
        "event": (ev.get("event"), context.get("event")),
    }
    for output_key, candidates in mappings.items():
        value = first(*candidates)
        if value is not None:
            detail[output_key] = value

    # Log evidence carries identifiers in its parsed identifier map and often
    # carries PID/phase only in the original message text.
    if "worker_process_id" not in detail:
        pid_match = re.search(r"\bpid\s*=\s*(\d+)\b", message, re.I)
        if pid_match:
            detail["worker_process_id"] = int(pid_match.group(1))

    if "status" not in detail:
        upper = message.upper()
        if re.search(r"\b(START|STARTED|RUNNING|IN_PROGRESS)\b", upper):
            detail["status"] = "RUNNING"
        elif re.search(r"\b(COMPLETED|COMPLETE|SUCCESS|SUCCEEDED)\b", upper):
            detail["status"] = "COMPLETED"
        elif re.search(r"\b(FAILED|FAILURE|ERROR)\b", upper):
            detail["status"] = "FAILED"

    # A normal log message is not automatically an error message.
    if not detail.get("error_message") and (
        ev.get("evidence_type") == "STRUCTURED_ERROR"
        or str(ev.get("severity") or "").upper() in {"ERROR", "CRITICAL", "FATAL"}
    ):
        error_text = first(ev.get("value"), message)
        if error_text:
            detail["error_message"] = redact_sensitive_text(error_text)[:MAX_EVIDENCE_TEXT]

    if detail.get("worker") in {"UNKNOWN", "QUEUE"}:
        detail.pop("worker", None)
    return detail


def _evidence_message_facts(evidence: list[dict[str, Any]], outcome: str) -> tuple[list[str], list[str], list[dict[str, str]], list[str]]:
    facts: list[str] = []
    subjects: list[str] = []
    urls: list[dict[str, str]] = []
    statuses: list[str] = []
    seen: set[str] = set()

    for ev in evidence:
        field = _normalize_outcome_token(ev.get("field"))
        value_raw = ev.get("value")
        value = str(value_raw).strip() if value_raw not in (None, "") else ""
        context = _evidence_context(ev)
        message = str(ev.get("message") or "").strip()
        if field in {"status", "outcome", "upload_state", "publish_status", "operation_status", "platform_status"} and value:
            normalized = _normalize_outcome_token(value)
            statuses.append(normalized)
            fact = f"Status: {value}."
            if fact not in seen:
                facts.append(fact); seen.add(fact)
        if ev.get("evidence_type") == "STRUCTURED_ERROR":
            error_text = str(context.get("error_message") or value or message).strip()
            if error_text:
                fact = f"Error: {redact_sensitive_text(error_text).rstrip('.')}."
                if fact not in seen:
                    facts.append(fact); seen.add(fact)
        if message and ev.get("evidence_type") in {"LOG_EVENT", "HEALTH_SIGNAL"}:
            event = str(ev.get("event") or "").upper()
            upper_message = message.upper()
            if event in {"UPLOAD_CONFIRMED", "UPLOAD_FAILED", "PUBLISHED", "FAILED", "SUCCESS", "COMPLETED", "PARTIAL_FAILURE"}:
                fact = redact_sensitive_text(message)[:MAX_EVIDENCE_TEXT]
                if fact and fact not in seen:
                    facts.append(fact); seen.add(fact)
            else:
                lifecycle_match = re.search(
                    r"\b(PARTIAL_FAILURE|IN_PROGRESS|STARTED|START|RUNNING|COMPLETED|COMPLETE|SUCCEEDED|SUCCESS|FAILED|FAILURE|BLOCKED)\b",
                    upper_message,
                )
                if lifecycle_match:
                    raw_state = lifecycle_match.group(1)
                    normalized_state = {
                        "START": "running", "STARTED": "running", "RUNNING": "running",
                        "IN_PROGRESS": "running", "COMPLETE": "completed", "COMPLETED": "completed",
                        "SUCCEEDED": "success", "SUCCESS": "success", "FAILURE": "failed",
                        "FAILED": "failed", "PARTIAL_FAILURE": "partial", "BLOCKED": "blocked",
                    }.get(raw_state, raw_state.lower())
                    statuses.append(normalized_state)
                    fact = f"Status: {normalized_state}."
                    if fact not in seen:
                        facts.append(fact); seen.add(fact)
                    if normalized_state == "running":
                        worker_name = str(ev.get("component") or context.get("worker") or "Worker").replace("_", " ")
                        worker_fact = f"{worker_name} execution started."
                        if worker_fact not in seen:
                            facts.append(worker_fact); seen.add(worker_fact)
        for key in ("file_name", "filename", "record_id", "file_path"):
            value2 = context.get(key) or ev.get(key)
            if value2:
                text_value = str(value2)
                if key in {"file_name", "filename", "record_id"}:
                    subjects.append(text_value)
        for key in ("url", "platform_url"):
            url = context.get(key) or ev.get(key)
            if url:
                urls.append({"platform": str(context.get("platform") or ev.get("platform") or "platform"), "url": str(url)})

    if outcome in {"FAILED", "BLOCKED", "PARTIAL", "SUCCESS"} and not facts:
        facts.append({
            "FAILED": "The action failed.",
            "BLOCKED": "The action was blocked because terminal evidence was not found in time.",
            "PARTIAL": "The action completed with mixed results.",
            "SUCCESS": "The action completed successfully.",
        }[outcome])
    return list(dict.fromkeys(facts)), sorted(set(subjects)), urls, sorted(set(statuses))


def build_action_outcome(
    group: list[dict[str, Any]],
    state: dict[str, Any],
    evidence: list[dict[str, Any]],
    worker_results: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build a self-contained ACTION_OUTCOME from authoritative evidence.

    Evidence owns the business conclusion and message facts. WORKER_RESULT is
    optional enrichment and is never required for an action to become useful.
    """
    ids = {str(x["element_id"]) for x in group}
    relevant_evidence = evidence_for_group(group, evidence)
    relevant_results = group_worker_results(group, worker_results)

    paths = sorted({str(x["source_path"]) for x in group if x.get("source_path")})
    identifiers: dict[str, list[str]] = defaultdict(list)
    for item in group:
        for key, values in item.get("identifiers", {}).items():
            if isinstance(values, (str, int)):
                values = [values]
            for value in values or []:
                if value not in identifiers[key]:
                    identifiers[key].append(str(value))
    for ev in relevant_evidence:
        for key, values in (ev.get("identifiers") or {}).items():
            if isinstance(values, (str, int)):
                values = [values]
            for value in values or []:
                if value not in identifiers[key]:
                    identifiers[key].append(str(value))
        context = _evidence_context(ev)
        for key in ("command_id", "execution_id", "runtime_id", "runtime_session_id", "machine_id", "worker_process_id", "record_id"):
            value = context.get(key) or ev.get(key)
            if value not in (None, "") and str(value) not in identifiers[key]:
                identifiers[key].append(str(value))

    facts, subjects, urls, evidence_statuses = _evidence_message_facts(relevant_evidence, str(state.get("business_outcome") or state.get("outcome") or "UNKNOWN").upper())
    outcome = str(state.get("business_outcome") or state.get("outcome") or "UNKNOWN").upper()

    execution_details: list[dict[str, Any]] = []
    detail_keys: set[str] = set()
    for ev in relevant_evidence:
        detail = _evidence_execution_detail(ev)
        identity = canonical_json({k: detail.get(k) for k in ("worker", "execution_id", "command_id", "error_message", "failure_reason", "completed_at")})
        if detail and identity not in detail_keys:
            execution_details.append(detail)
            detail_keys.add(identity)

    # Optional worker-result enrichment. It supplements evidence; it does not
    # replace or gate the evidence-derived message facts.
    worker_facts = [str(f) for r in relevant_results for f in r.get("facts", []) if f]
    facts = list(dict.fromkeys(facts + worker_facts))

    compact_results = []
    for result in relevant_results:
        # Worker-result ledgers may contain legacy/non-object rows. Keep the
        # action outcome resilient and derive facts from the current result,
        # not from a variable owned by another function's scope.
        if not isinstance(result, dict):
            continue
        subject = _worker_subject(result)
        result_facts = result.get("facts") if isinstance(result.get("facts"), list) else []
        compact_results.append({
            "result_id": result.get("result_id"),
            "worker": result.get("worker"),
            "status": result.get("status") or result.get("declared_status"),
            "execution_id": result.get("execution_id") or _worker_identifier(result, "execution_id"),
            "command_id": result.get("command_id") or _worker_identifier(result, "command_id"),
            "runtime_id": result.get("runtime_id"),
            "runtime_session_id": result.get("runtime_session_id"),
            "machine_id": result.get("machine_id"),
            "worker_process_id": result.get("worker_process_id"),
            "started_at": result.get("started_at"),
            "completed_at": result.get("completed_at"),
            "duration_ms": result.get("duration_ms"),
            "subject": {k: subject.get(k) for k in ("file_name", "record_id") if subject.get(k)},
            "summary": result.get("summary", {}),
            "facts": [str(f) for f in result_facts if f is not None],
            "platforms": [
                {k: row.get(k) for k in ("name", "status", "url", "platform_id", "error_code", "requires_reconciliation", "published") if row.get(k) not in (None, "", False)}
                for row in _worker_platforms(result)
            ],
        })

    return {
        "schema_version": SCHEMA,
        "record_type": "ACTION_OUTCOME",
        "action_id": state["action_id"],
        "element_ids": sorted(ids),
        "outcome": state["outcome"],
        "business_outcome": state["business_outcome"],
        "lifecycle": state["lifecycle"],
        "monitoring_status": state["monitoring_status"],
        "urgency": "URGENT" if state["outcome"] in {"FAILED", "BLOCKED"} else ("HIGH" if state["outcome"] == "PARTIAL" else "NORMAL"),
        "outcome_reason": state["outcome_reason"],
        "subject": {"file_names": subjects, "record_ids": sorted({str(v) for v in identifiers.get("record_id", [])})},
        "facts": facts,
        "execution_details": execution_details,
        "worker_result_ids": [r.get("result_id") for r in relevant_results if r.get("result_id")],
        "worker_result_summaries": compact_results,
        "identifiers": {k: sorted(set(v)) for k, v in identifiers.items() if v},
        "source_paths": paths,
        "evidence_ids": sorted({e.get("evidence_id") for e in relevant_evidence if e.get("evidence_id")}),
        "evidence_statuses": evidence_statuses,
        "start_evidence_count": state["start_evidence_count"],
        "terminal_evidence_count": state["terminal_evidence_count"],
        "notification_required": state["notification_required"],
        "late_terminal_reconciled": state["late_terminal_reconciled"],
        "generated_at": iso(),
    }


# ---------------------------------------------------------------------------
# Independent incidents and notification candidates
# ---------------------------------------------------------------------------
def build_incidents(
    evidence: list[dict[str, Any]],
    now: datetime | None = None,
    fresh_seconds: int = DEFAULT_ALERT_FRESH_SECONDS,
) -> list[dict[str, Any]]:
    """Normalize health evidence and mark stale log-tail findings non-alertable.

    One evidence row is not automatically one incident. The caller later groups
    these rows by causal signature. This function only establishes the health
    boundary and excludes pipeline-owned sources defensively.
    """
    incidents: list[dict[str, Any]] = []
    seen_evidence_ids: set[str] = set()
    reference_now = now or now_utc()
    for ev in evidence:
        severity = str(ev.get("severity", "INFO")).upper()
        if severity not in {"ERROR", "CRITICAL", "WARNING"}:
            continue
        if ev.get("evidence_type") not in {"HEALTH_SIGNAL", "STRUCTURED_ERROR"}:
            continue
        source_name = source_basename(ev.get("source_path"))
        evidence_id = str(ev.get("evidence_id") or "")
        if not evidence_id or evidence_id in seen_evidence_ids:
            continue
        seen_evidence_ids.add(evidence_id)
        urgency = "CRITICAL" if severity == "CRITICAL" else "URGENT" if severity == "ERROR" else "WARNING"
        event_time = parse_dt(ev.get("timestamp"))
        age_seconds = (reference_now - event_time).total_seconds() if event_time else None
        timestamp_verified = bool(ev.get("timestamp_verified")) and event_time is not None
        fresh_for_notification = bool(
            timestamp_verified
            and age_seconds is not None
            and -CLOCK_SKEW_SECONDS <= age_seconds <= max(0, fresh_seconds)
        )
        incidents.append({
            "schema_version": SCHEMA,
            "record_type": "INCIDENT_OUTCOME",
            "incident_id": stable_id("incident", evidence_id),
            "evidence_id": evidence_id,
            "element_id": ev.get("element_id"),
            "source_path": ev.get("source_path"),
            "line": ev.get("line"),
            "json_path": ev.get("json_path"),
            "timestamp": ev.get("timestamp"),
            "component": ev.get("component") or ev.get("worker") or "SYSTEM",
            "event": ev.get("event") or "STRUCTURED_ERROR",
            "severity": severity,
            "outcome": "FAILED" if severity in {"ERROR", "CRITICAL"} else "WARNING",
            "monitor": "SYSTEM_HEALTH",
            "lifecycle": "INDEPENDENT_OF_ACTION_LIFECYCLE",
            "urgency": urgency,
            "worker": ev.get("worker"),
            "completed_at": ev.get("completed_at"),
            "started_at": ev.get("started_at"),
            "failure_reason": ev.get("failure_reason"),
            "execution_id": ev.get("execution_id"),
            "command_id": ev.get("command_id"),
            "runtime_id": ev.get("runtime_id"),
            "runtime_session_id": ev.get("runtime_session_id"),
            "machine_id": ev.get("machine_id"),
            "duration_ms": ev.get("duration_ms"),
            "worker_process_id": ev.get("worker_process_id"),
            "status": ev.get("status"),
            "context": ev.get("context", {}),
            "message": ev.get("message") or ev.get("value"),
            "matched_terms": ev.get("matched_terms", []),
            "original_text": ev.get("original_text"),
            "incident_status": "OPEN" if fresh_for_notification else "STALE_OR_UNVERIFIED",
            "fresh_for_notification": fresh_for_notification,
            "age_seconds": round(age_seconds, 1) if age_seconds is not None else None,
            "notification_policy": "REQUIRED" if fresh_for_notification else "SUPPRESSED_STALE",
            "notification_required": fresh_for_notification,
            "related_action_id": None,
            "generated_at": iso(),
        })
    return incidents


def build_keywords(group: list[dict[str, Any]], evidence: list[dict[str, Any]]) -> list[dict[str, Any]]:
    ids = {x["element_id"] for x in group}
    counts: Counter[str] = Counter()
    sources: dict[str, set[str]] = defaultdict(set)
    for x in group:
        for term in x.get("terms", []):
            name = term["term"]
            counts[name] += int(term.get("occurrences", 0))
            sources[name].add(x["element_id"])
    for ev in evidence:
        if ev.get("element_id") not in ids:
            continue
        for key in (ev.get("event"), ev.get("severity")):
            if key:
                normalized = str(key).lower()
                counts[normalized] += 1
                sources[normalized].add(ev["element_id"])
    return [{"term": k, "occurrences": v, "distinct_elements": len(sources[k])} for k, v in counts.most_common() if v > 0]


def _notification_result_from_evidence(
    evidence: list[dict[str, Any]],
    action: dict[str, Any],
    worker_results: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Build a complete generator payload: evidence first, results optional."""
    worker_results = worker_results or []
    outcome = str(action.get("business_outcome") or action.get("outcome") or "UNKNOWN").upper()
    lifecycle = str(action.get("lifecycle") or "").upper()
    facts, subjects, urls, statuses = _evidence_message_facts(evidence, outcome)

    execution_details: list[dict[str, Any]] = []
    seen_details: set[str] = set()

    def add_detail(detail: Any) -> None:
        if not isinstance(detail, dict) or not detail:
            return
        identity = canonical_json({k: detail.get(k) for k in (
            "worker", "execution_id", "command_id", "error_message", "failure_reason", "completed_at", "status"
        )})
        if identity not in seen_details:
            execution_details.append(dict(detail))
            seen_details.add(identity)

    # Primary mapping: raw evidence. This works for logs, queue signals,
    # structured status/error records, and workers that emit no result object.
    for ev in evidence:
        add_detail(_evidence_execution_detail(ev))

    # ACTION_OUTCOME is already evidence-derived. Use its normalized details
    # only as a fallback for fields absent from the current evidence projection.
    for detail in action.get("execution_details", []) if isinstance(action.get("execution_details"), list) else []:
        add_detail(detail)

    # Results are strictly additive and never required to create the candidate.
    # Preserve the worker's structured payload as well as its readable facts;
    # this is essential for orchestrators such as media.processing whose result
    # contains nested media/source/output metadata.
    worker_result_details: list[dict[str, Any]] = []
    for result in worker_results:
        # Defensive boundary: persisted/legacy result ledgers may contain
        # non-object rows. They must never crash candidate construction.
        if not isinstance(result, dict):
            continue
        result_facts = result.get("facts") if isinstance(result.get("facts"), list) else []
        for fact in result_facts:
            if fact and str(fact) not in facts:
                facts.append(str(fact))
        result_summary = result.get("summary")
        if isinstance(result_summary, str) and result_summary.strip():
            summary_fact = f"{result.get('worker') or 'Worker'} summary: {result_summary.strip()}"
            if summary_fact not in facts:
                facts.append(summary_fact)
        elif isinstance(result_summary, (dict, list)) and result_summary:
            summary_fact = f"{result.get('worker') or 'Worker'} summary: {canonical_json(result_summary)}"
            if summary_fact not in facts:
                facts.append(summary_fact)
        worker_result_details.append({
            "result_id": result.get("result_id"),
            "worker": result.get("worker"),
            "status": result.get("status") or result.get("declared_status"),
            "execution_id": result.get("execution_id"),
            "command_id": result.get("command_id"),
            "worker_process_id": result.get("worker_process_id"),
            "started_at": result.get("started_at"),
            "completed_at": result.get("completed_at"),
            "duration_ms": result.get("duration_ms"),
            "summary": result_summary,
            "subject": result.get("subject"),
            "raw_result": result.get("raw_result"),
            "facts": list(result.get("facts", [])),
        })
        for row in _worker_platforms(result):
            name = str(row.get("name") or row.get("platform") or "platform").title()
            name = {"Youtube": "YouTube", "Facebook": "Facebook", "Tiktok": "TikTok"}.get(name, name)
            status = str(row.get("status") or "UNKNOWN").upper()
            if row.get("url") or row.get("platform_url"):
                urls.append({"platform": name, "url": str(row.get("url") or row.get("platform_url"))})
            platform_fact = f"{name} status: {status}."
            if platform_fact not in facts:
                facts.append(platform_fact)

    # If the source log proves a start but has no structured status field,
    # represent the lifecycle explicitly instead of saying it reached terminal.
    if lifecycle in {"RUNNING", "IN_PROGRESS", "STARTED"}:
        if not any(str(x).lower().startswith("status:") for x in facts):
            facts.append("Status: running.")
        reason = "The action is currently running; terminal evidence has not been received yet."
    else:
        reason = next((f for f in facts if "error:" in f.lower() or "failed" in f.lower() or "uncertain" in f.lower()), None)
        if not reason:
            reason = {
                "PARTIAL": "The action completed with mixed results.",
                "FAILED": "The action failed.",
                "BLOCKED": "The action was blocked because terminal evidence was not found in time.",
                "SUCCESS": "The action completed successfully.",
            }.get(outcome, "The action state is not yet confirmed.")

    next_action = next((f for f in facts if "reconciliation" in f.lower() or "retry" in f.lower()), None)
    if lifecycle in {"RUNNING", "IN_PROGRESS", "STARTED"}:
        next_action = next_action or "Wait for terminal execution evidence before treating the action as complete."

    # Merge evidence-derived subject/url data with action-level normalized data.
    action_subject = action.get("subject") if isinstance(action.get("subject"), dict) else {}
    subjects.extend(str(x) for x in action_subject.get("file_names", []) if x)
    subjects.extend(str(x) for x in action_subject.get("record_ids", []) if x)
    for item in action.get("facts", []) if isinstance(action.get("facts"), list) else []:
        if item and str(item) not in facts:
            facts.append(str(item))

    return {
        "summary": f"Action lifecycle: {lifecycle.lower()}." if lifecycle in {"RUNNING", "IN_PROGRESS", "STARTED"} and outcome == "UNKNOWN" else f"Action outcome: {outcome.lower()}.",
        "primary_result": outcome,
        "reason": reason,
        "next_action": next_action,
        "subjects": sorted(set(subjects)),
        "platforms": [],
        "facts": list(dict.fromkeys(facts)),
        "execution_details": execution_details,
        "worker_results": worker_result_details,
        "keywords": sorted({str(x).lower().replace("-", "_") for x in statuses + [outcome, lifecycle] if x}),
        "urls": urls,
    }


def _humanize_health_reason(message: str, component: str, event: str) -> str:
    """Convert known technical health signatures into concise semantic reasons.

    Unknown messages are retained as technical context rather than inventing a
    root cause that the evidence does not establish.
    """
    text = str(message or "").strip()
    upper = text.upper()
    if "-ERRORACTION" in upper or "'-ERRORACTION'" in upper:
        return "PowerShell rejected the -ErrorAction parameter."
    if "_UPLOAD_RESULT_UNCERTAIN" in upper or ("UNCERTAIN" in upper and "UPLOAD" in upper):
        return "The publication result could not be confirmed."
    if "TIMEOUT" in upper or "TIMED OUT" in upper:
        return "The operation did not finish within the expected time."
    if "UNAUTHORIZED" in upper or "401" in upper:
        return "The affected component was not authorized to complete the operation."
    if "FORBIDDEN" in upper or "403" in upper:
        return "The affected component was denied permission to complete the operation."
    if "NOT FOUND" in upper or "404" in upper:
        return "A required resource could not be found."
    if "CONNECTION" in upper or "WEBSOCKET" in upper:
        return "The operation encountered a communication failure."
    if text:
        return text[:300]
    return f"A health issue was detected in {component} during {event}."


def build_notifications(actions: list[dict[str, Any]], incidents: list[dict[str, Any]], worker_results: list[dict[str, Any]], evidence: list[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """Create self-contained message-fact packages for Response Generator.

    The generator receives no full evidence dump and does not need to chase
    worker_result_ids, evidence files, or source logs to understand the event.
    Provenance remains available separately for audit.
    """
    candidates: list[dict[str, Any]] = []
    evidence = evidence or []
    worker_by_id = {
        str(r.get("result_id")): r
        for r in worker_results
        if isinstance(r, dict) and r.get("result_id")
    }

    for action in actions:
        if not action.get("notification_required"):
            continue
        result_ids = [str(x) for x in action.get("worker_result_ids", []) if x]
        results = [worker_by_id[x] for x in result_ids if x in worker_by_id]
        action_evidence = [e for e in evidence if str(e.get("element_id") or "") in {str(x) for x in action.get("element_ids", [])}]
        result = _notification_result_from_evidence(action_evidence, action, results)
        candidates.append({
            "schema_version": SCHEMA,
            "record_type": "NOTIFICATION_CANDIDATE",
            "candidate_id": stable_id(
                "notification",
                f'{action["action_id"]}|{str(action.get("outcome") or "UNKNOWN").upper()}'
            ),
            "candidate_type": "ACTION_OUTCOME",
            "action": {
                "action_id": action["action_id"],
                "outcome": action.get("outcome"),
                "business_outcome": action.get("business_outcome"),
                "lifecycle": action.get("lifecycle"),
                "urgency": action.get("urgency"),
                "reason": action.get("outcome_reason"),
                "worker": (next((x.get("worker") for x in result["execution_details"] if x.get("worker")), None)),
                "execution_ids": sorted({str(x.get("execution_id")) for x in result["execution_details"] if x.get("execution_id")} | {str(x) for x in action.get("identifiers", {}).get("execution_id", [])}),
                "command_ids": sorted({str(x.get("command_id")) for x in result["execution_details"] if x.get("command_id")} | {str(x) for x in action.get("identifiers", {}).get("command_id", [])}),
            },
            "subject": result["subjects"],
            "result": result,
            "message_context": {
                "primary_result": result["primary_result"],
                "reason": result["reason"],
                "next_action": result["next_action"],
                "urls": result["urls"],
                "facts": result["facts"],
                "execution_details": result["execution_details"],
                "worker_results": result.get("worker_results", []),
            },
            "notification_required": True,
            "provenance": {
                "worker_result_ids": result_ids,
                "evidence_ids": list(action.get("evidence_ids", [])),
                "source_paths": list(action.get("source_paths", [])),
            },
            "generated_at": iso(),
        })

    for incident in incidents:
        if not incident.get("notification_required"):
            continue
        message = str(incident.get("message") or incident.get("original_text") or "").strip()
        component = str(incident.get("component") or "SYSTEM").strip()
        event = str(incident.get("event") or "HEALTH_ALERT").strip()
        severity = str(incident.get("severity") or "ERROR").upper()
        urgency = str(incident.get("urgency") or "URGENT").upper()
        matched_terms = sorted({str(x) for x in incident.get("matched_terms", []) if x})
        # Keep the technical text as secondary context. The primary message
        # context is structured so Response Generator does not blindly dump an
        # exception into WhatsApp.
        reason = _humanize_health_reason(message, component, event)
        if "_UNCERTAIN" in message.upper() and "reconcile" in message.lower():
            next_action = "Reconcile the affected operation before retrying."
        elif severity in {"ERROR", "CRITICAL"}:
            next_action = "Verify the affected component before the next operation."
        else:
            next_action = None

        candidates.append({
            "schema_version": SCHEMA,
            "record_type": "NOTIFICATION_CANDIDATE",
            "candidate_id": stable_id("notification", str(incident.get("incident_id"))),
            "candidate_type": "SYSTEM_HEALTH_ALERT",
            "alert": {
                "severity": severity,
                "urgency": urgency,
                "component": component,
                "event": event,
                "summary": f"A system health issue was detected in {component}.",
                "reason": reason,
                "technical_detail": message,
            },
            "message_context": {
                "title": "System health alert",
                "problem": f"A health issue was detected in {component}.",
                "reason": reason,
                "component": component,
                "severity": severity,
                "next_action": next_action,
                "matched_terms": matched_terms,
            },
            "notification_required": True,
            "provenance": {
                "incident_id": incident.get("incident_id"),
                "evidence_ids": [incident.get("evidence_id")] if incident.get("evidence_id") else [],
                "source_paths": [incident.get("source_path")] if incident.get("source_path") else [],
                "source_references": incident.get("source_references", []),
                "occurrence_count": incident.get("occurrence_count", 1),
            },
            "generated_at": iso(),
        })
    return candidates


# ---------------------------------------------------------------------------
# Input-scoped incident aggregation
# ---------------------------------------------------------------------------

def find_timestamp(value: Any) -> str | None:
    for key, child in walk_dict(value):
        if key in {"observed_at", "timestamp", "created_at", "updated_at", "completed_at", "started_at", "uploaded_at"}:
            parsed = parse_dt(child)
            if parsed:
                return iso(parsed)
    return None


def aggregate_incident_cases(incidents: list[dict[str, Any]], now: datetime, fresh_seconds: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Group evidence by causal incident and emit one health candidate per incident.

    The previous implementation effectively treated each evidence shape as a
    notification. This version distinguishes root incidents from consequences,
    merges equivalent component/system alerts, and lets an ACTION_OUTCOME own
    failures already explained by that action. Provenance is retained in the
    incident case even when its notification is suppressed.
    """
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for incident in incidents:
        if not incident.get("notification_required"):
            continue
        
        message = str(incident.get("message") or "")
        normalized_message = message.lower()
        error_codes = re.findall(r"\b[A-Z][A-Z0-9_]{5,}_(?:UNCERTAIN|FAILED|ERROR|TIMEOUT)\b", message.upper())
        file_match = re.search(r"([^\\/|]+\.(?:mp4|mov|mkv|avi|webm))", message, re.I)
        if error_codes:
            signature = "|".join((
                str(incident.get("component") or "UNKNOWN").lower(),
                (file_match.group(1).lower() if file_match else "<file-unspecified>"),
                error_codes[0].lower(),
            ))
        else:
            signature = "|".join(str(incident.get(k) or "").lower() for k in ("component", "event", "severity", "message"))
            # Normalize volatile UUIDs and paths in messages to prevent one incident per execution ID.
            signature = re.sub(r"[0-9a-f]{8}-[0-9a-f-]{27,}", "<id>", signature)
            signature = re.sub(r"<id>\.(queue|result)\.json", r"<artifact>.\1.json", signature)
            signature = re.sub(r"[A-Za-z]:\\[^|]*", "<path>", signature)
        grouped[stable_id("case", signature)].append(incident)
        source_name = source_basename(incident.get("source_path"))
    cases: list[dict[str, Any]] = []
    notifications: list[dict[str, Any]] = []
    for case_id, rows in grouped.items():
        workers = sorted({str(x.get("worker")).strip() for x in rows if x.get("worker")})
        components = sorted({str(x.get("component")).strip() for x in rows if x.get("component")})
        completed_times = sorted({str(x.get("completed_at")).strip() for x in rows if x.get("completed_at")})
        failure_reasons = sorted({str(x.get("failure_reason")).strip() for x in rows if x.get("failure_reason")})
        worker_name = workers[0] if len(workers) == 1 else (", ".join(workers) if workers else None)
        component_name = components[0] if len(components) == 1 else (", ".join(components) if components else (worker_name or "SYSTEM"))
        completed_at = completed_times[-1] if completed_times else None
        started_times = sorted({str(x.get("started_at")).strip() for x in rows if x.get("started_at")})
        started_at = started_times[0] if started_times else None
        execution_ids = sorted({str(x.get("execution_id")).strip() for x in rows if x.get("execution_id")})
        command_ids = sorted({str(x.get("command_id")).strip() for x in rows if x.get("command_id")})
        runtime_ids = sorted({str(x.get("runtime_id")).strip() for x in rows if x.get("runtime_id")})
        runtime_session_ids = sorted({str(x.get("runtime_session_id")).strip() for x in rows if x.get("runtime_session_id")})
        machine_ids = sorted({str(x.get("machine_id")).strip() for x in rows if x.get("machine_id")})
        worker_process_ids = sorted({int(x.get("worker_process_id")) for x in rows if isinstance(x.get("worker_process_id"), (int, float))})
        worker_statuses = sorted({str(x.get("status")).strip() for x in rows if x.get("status")})
        durations = sorted({int(x.get("duration_ms")) for x in rows if isinstance(x.get("duration_ms"), (int, float))})
        execution_id = execution_ids[0] if len(execution_ids) == 1 else None
        command_id = command_ids[0] if len(command_ids) == 1 else None
        timestamps = [parse_dt(x.get("timestamp")) for x in rows]
        timestamps = [x for x in timestamps if x]
        first = min(timestamps) if timestamps else None
        last = max(timestamps) if timestamps else None
        newest = last
        uncertainty_case = any(re.search(r"\b[A-Z0-9_]*_UNCERTAIN\b", str(x.get("message") or "").upper()) for x in rows)
        severity = "WARNING" if uncertainty_case else "CRITICAL" if any(x.get("severity") == "CRITICAL" for x in rows) else ("ERROR" if any(x.get("severity") == "ERROR" for x in rows) else "WARNING")
        source_paths = sorted({str(x.get("source_path")) for x in rows if x.get("source_path")})
        evidence_ids = sorted({str(x.get("evidence_id")) for x in rows if x.get("evidence_id")})
        # These incidents were extracted from sources explicitly referenced by
        # the CURRENT pending batch. Their eligibility is based on current input
        # membership, not comparing an old log timestamp to the wall clock.
        # Stable candidate IDs plus merge_records() suppress repeat notifications.
        fresh = any(bool(x.get("fresh_for_notification")) for x in rows)
        uncertainty_case = any(re.search(r"\b[A-Z0-9_]*_UNCERTAIN\b", str(x.get("message") or "").upper()) for x in rows)
        case_urgency = "ERROR" if uncertainty_case else ("WARNING" if severity == "CRITICAL" else ("URGENT" if severity == "ERROR" else "REVIEW"))
        case = {
            "schema_version": SCHEMA, "record_type": "ALERT_CASE", "case_id": case_id,
            "severity": severity, "urgency": case_urgency, "worker": worker_name,
            "component": component_name,
            "started_at": started_at, "completed_at": completed_at,
            "root_cause_class": "OUTCOME_UNCERTAIN" if uncertainty_case else "HEALTH_FAILURE",
            "status": "OPEN", "occurrence_count": len(rows), "failure_reason": failure_reasons,
            "execution_id": execution_id, "execution_ids": execution_ids,
            "command_id": command_id, "command_ids": command_ids,
            "runtime_ids": runtime_ids, "runtime_session_ids": runtime_session_ids,
            "machine_ids": machine_ids, "worker_process_ids": worker_process_ids,
            "worker_statuses": worker_statuses,
            "duration_ms": durations[-1] if durations else None,
            "first_seen_at": iso(first) if first else None, "last_seen_at": iso(last) if last else None,
            "source_paths": source_paths, "evidence_ids": evidence_ids,
            "components": components or [component_name],
            "events": sorted({str(x.get("event") or "MESSAGE") for x in rows}),
            "matched_terms": sorted({term for x in rows for term in x.get("matched_terms", [])}),
            "source_references": [{"source_path": x.get("source_path"), "line": x.get("line"), "evidence_id": x.get("evidence_id")} for x in rows],
            "message": next((x.get("message") for x in rows if x.get("severity") in {"ERROR", "CRITICAL"}), rows[-1].get("message")), "fresh_for_notification": fresh,
            "notification_required": fresh and severity in {"ERROR", "CRITICAL", "WARNING"},
            "incident_ids": sorted({str(x.get("incident_id")) for x in rows}), "updated_at": iso(now),
        }
        cases.append(case)
        if case["notification_required"]:
            notifications.append({
                "schema_version": SCHEMA, "record_type": "NOTIFICATION_CANDIDATE",
                "candidate_id": stable_id("notification", case_id), "candidate_type": "SYSTEM_HEALTH_ALERT",
                "incident_case_id": case_id,
                "outcome": severity,
                "urgency": case_urgency,
                "component": component_name,
                "worker": worker_name,
                "completed_at": completed_at,
                "started_at": started_at,
                "reason_block": case["message"],
                "technical_detail": case["message"],
                "source_paths": source_paths,
                "problem": failure_reasons,
                "failure_reason": failure_reasons,
                "execution_id": execution_id,
                "execution_ids": execution_ids,
                "command_id": command_id,
                "command_ids": command_ids,
                "runtime_ids": runtime_ids,
                "runtime_session_ids": runtime_session_ids,
                "machine_ids": machine_ids,
                "worker_process_ids": worker_process_ids,
                "worker_statuses": worker_statuses,
                "failure_reason_code": failure_reasons[0] if len(failure_reasons) == 1 else None,
                "duration_ms": case.get("duration_ms"),
                "alert": {
                    "severity": severity,
                    "urgency": case_urgency,
                    "component": component_name,
                    "event": (case["events"][0] if len(case["events"]) == 1 else "MULTIPLE_HEALTH_EVENTS"),
                    "summary": f"A health issue was detected in {component_name}.",
                    "reason": _humanize_health_reason(str(case["message"] or ""), component_name, "SYSTEM_HEALTH_ALERT"),
                    "technical_detail": case["message"],
                    "failure_reason": failure_reasons,
                    "failure_reason_code": failure_reasons[0] if len(failure_reasons) == 1 else None,
                    "worker_statuses": worker_statuses,
                    "started_at": started_at,
                    "completed_at": completed_at,
                    "execution_id": execution_id,
                    "execution_ids": execution_ids,
                    "command_id": command_id,
                    "command_ids": command_ids,
                    "runtime_ids": runtime_ids,
                    "runtime_session_ids": runtime_session_ids,
                    "machine_ids": machine_ids,
                    "worker_process_ids": worker_process_ids,
                    "duration_ms": case.get("duration_ms"),
                },
                "message_context": {
                    "title": "Worker execution failure" if worker_name else "System health alert",
                    "problem": f"{worker_name} reported an execution error." if worker_name else f"A health issue was detected in {component_name}.",
                    "reason": _humanize_health_reason(str(case["message"] or ""), component_name, "SYSTEM_HEALTH_ALERT"),
                    "worker": worker_name,
                    "component": component_name,
                    "severity": severity,
                    "urgency": case_urgency,
                    "failure_reason": failure_reasons,
                    "failure_reason_code": failure_reasons[0] if len(failure_reasons) == 1 else None,
                    "worker_statuses": worker_statuses,
                    "started_at": started_at,
                    "completed_at": completed_at,
                    "execution_id": execution_id,
                    "execution_ids": execution_ids,
                    "command_id": command_id,
                    "command_ids": command_ids,
                    "runtime_ids": runtime_ids,
                    "runtime_session_ids": runtime_session_ids,
                    "machine_ids": machine_ids,
                    "worker_process_ids": worker_process_ids,
                    "duration_ms": case.get("duration_ms"),
                    "next_action": "Verifye konpozan ki afekte a, revize dènye rezilta ekzekisyon an, epi konfime si erè a toujou prezan.",
                    "source_file": source_basename(source_paths[0]) if source_paths else None,
                    "source_line": rows[0].get("line") if rows else None,
                    "first_seen_at": case.get("first_seen_at"),
                    "last_seen_at": case.get("last_seen_at"),
                    "occurrence_count": len(rows),
                    "matched_terms": case["matched_terms"],
                },
                "source_references": case["source_references"],
                "matched_terms": case["matched_terms"],
                "evidence_ids": evidence_ids,
                "occurrence_count": len(rows),
                "notification_required": True,
                "reason": "PRIORITY_TERM_FOUND_IN_CURRENT_PENDING_INPUT",
                "generated_at": iso(now),
            })
    return cases, notifications


# ---------------------------------------------------------------------------
# Persistent action state, audit and main
# ---------------------------------------------------------------------------
def read_existing_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8-sig") as fh:
        for raw in fh:
            try:
                value = json.loads(raw)
                if isinstance(value, dict):
                    rows.append(value)
            except json.JSONDecodeError:
                continue
    return rows


def merge_records(path: Path, new_rows: list[dict[str, Any]], key: str) -> list[dict[str, Any]]:
    merged: dict[str, dict[str, Any]] = {}
    for row in read_existing_jsonl(path):
        identity = str(row.get(key) or stable_id("legacy", canonical_json(row)))
        merged[identity] = row
    for row in new_rows:
        identity = str(row.get(key) or stable_id("legacy", canonical_json(row)))
        if identity in merged:
            previous = merged[identity]
            combined = dict(previous)
            combined.update(row)
            for field in ("source_paths", "source_json_paths", "parent_element_ids", "evidence_ids", "worker_result_ids"):
                values = list(previous.get(field, []))
                for value in row.get(field, []):
                    if value not in values:
                        values.append(value)
                if values:
                    combined[field] = values

            # WORKER_RESULT keeps provenance and platform outcomes normalized.
            # Merge those nested collections without reintroducing duplicate
            # file/source fields into each platform row.
            if combined.get("record_type") == "WORKER_RESULT":
                prev_prov = previous.get("provenance") if isinstance(previous.get("provenance"), dict) else {}
                new_prov = row.get("provenance") if isinstance(row.get("provenance"), dict) else {}
                prov = dict(prev_prov)
                for field in ("source_paths", "source_json_paths"):
                    values = list(prev_prov.get(field, []))
                    for value in new_prov.get(field, []):
                        if value not in values:
                            values.append(value)
                    prov[field] = sorted(set(values))
                platform_paths = dict(prev_prov.get("platform_source_json_paths", {}))
                for name, values in new_prov.get("platform_source_json_paths", {}).items():
                    platform_paths[name] = sorted(set(list(platform_paths.get(name, [])) + list(values or [])))
                prov["platform_source_json_paths"] = platform_paths
                prov["duplicate_source_count"] = max(0, len(prov.get("source_json_paths", [])) - len(combined.get("platforms", [])))
                combined["provenance"] = prov

                platform_map = {str(x.get("name") or x.get("platform")): x for x in combined.get("platforms", []) if isinstance(x, dict)}
                for item in row.get("platforms", []):
                    if not isinstance(item, dict):
                        continue
                    name = str(item.get("name") or item.get("platform"))
                    current_platform = platform_map.get(name, {})
                    current_platform.update({k: v for k, v in item.items() if v not in (None, "", [])})
                    platform_map[name] = current_platform
                combined["platforms"] = [platform_map[k] for k in sorted(platform_map)]
                combined["facts"] = list(dict.fromkeys(list(previous.get("facts", [])) + list(row.get("facts", []))))
                combined["keywords"] = sorted(set(list(previous.get("keywords", [])) + list(row.get("keywords", []))))
                if combined.get("identifiers") or row.get("identifiers"):
                    idmap = dict(previous.get("identifiers", {}))
                    for key, values in row.get("identifiers", {}).items():
                        idmap[key] = sorted(set(list(idmap.get(key, [])) + list(values or [])))
                    combined["identifiers"] = idmap

            merged[identity] = combined
        else:
            merged[identity] = row
    return list(merged.values())


def load_action_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"schema_version": SCHEMA, "actions": {}}
    try:
        data = json.loads(path.read_text(encoding="utf-8-sig"))
        if isinstance(data, dict) and isinstance(data.get("actions"), dict):
            return data
    except Exception:
        pass
    return {"schema_version": SCHEMA, "actions": {}, "recovered_from_invalid_state": True}


def audit_record(run_id: str, event: str, **fields: Any) -> dict[str, Any]:
    return {"schema_version": SCHEMA, "record_type": "DATA_EVIDENCE_AUDIT", "run_id": run_id, "event": event, "timestamp": iso(), **fields}


def resolve_response_generator(paths: dict[str, Path]) -> Path | None:
    """Resolve the downstream Response Generator."""
    candidates = paths["root"] / "SYSTEM/RESPONSE/engine/response.generator.py"

    if candidates.is_file():
        return candidates.resolve()
    return None


def test_response_generator_running(script_path: Path) -> bool:
    """Best-effort duplicate check; the generator lock remains the final guard."""
    normalized = str(script_path.resolve()).lower()
    try:
        result = subprocess.run(
            [
                "powershell", "-NoProfile", "-NonInteractive", "-Command",
                "Get-CimInstance Win32_Process | Select-Object -ExpandProperty CommandLine",
            ],
            capture_output=True, text=True, timeout=10, check=False,
        )
        return normalized in (result.stdout or "").lower()
    except (OSError, subprocess.SubprocessError):
        return False


def start_response_generator(paths: dict[str, Path], pending_candidates: int) -> bool:
    """Start Response Generator only after notification-candidates.jsonl is committed."""
    if pending_candidates <= 0:
        log(paths, "INFO RESPONSE_GENERATOR_NOT_NEEDED candidates=0")
        return False

    script = resolve_response_generator(paths)

    if script is None:
        log(paths, f"ERROR RESPONSE_GENERATOR_SCRIPT_NOT_RESOLVED " f"candidates={pending_candidates}")
        return False

    if test_response_generator_running(script):
        log(paths, f"INFO RESPONSE_GENERATOR_ALREADY_RUNNING path={script}")
        return False

    python_exe = sys.executable

    if not python_exe:
        log(paths, "ERROR RESPONSE_GENERATOR_PYTHON_NOT_FOUND")
        return False

    try:
        process = subprocess.Popen(
            [
                python_exe,
                "-u",
                str(script),
            ],
            cwd=str(script.parent),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )

        log(paths, f"INFO RESPONSE_GENERATOR_LAUNCH_REQUESTED " f"pid={process.pid} " f"candidates={pending_candidates} " f"path={script}")
        return True

    except (OSError, subprocess.SubprocessError) as exc:
        log(paths, f"ERROR RESPONSE_GENERATOR_START_FAILED " f"error={type(exc).__name__}: {exc} " f"path={script}")
        return False

def main() -> int:
    parser = argparse.ArgumentParser(description="KAYA Data Evidence Worker v1.2.1")
    parser.add_argument("--context", default=None, help="NEXUS runtime context JSON path")
    parser.add_argument("--input", default=None, help="Pending JSONL path; relative paths resolve from KAYA root")
    parser.add_argument("--response-root", default=None, help="Response root; relative paths resolve from KAYA root")
    parser.add_argument("--log-dir", default=None, help="Runtime log directory")
    parser.add_argument("--window-seconds", type=int, default=DEFAULT_WINDOW_SECONDS, help="Per-source action time window in seconds (default: 3600)")
    parser.add_argument("--blocked-after-seconds", type=int, default=DEFAULT_BLOCKED_AFTER_SECONDS, help="No terminal evidence after this interval => BLOCKED")
    parser.add_argument("--alert-fresh-seconds", type=int, default=DEFAULT_ALERT_FRESH_SECONDS, help="Maximum age in seconds for a health finding to generate a new alert (default: 900)")
    args = parser.parse_args()
    if args.window_seconds < 0 or args.blocked_after_seconds < 1 or args.alert_fresh_seconds < 0:
        print("Invalid window/timeout values", file=sys.stderr)
        return 2
    try:
        paths = configure_paths(args)
        paths["log"].parent.mkdir(parents=True, exist_ok=True)
        log(paths, f"KAYA_ROOT={paths['root']}")
        log(paths, f"Input={paths['input']}")
        if not paths["input"].exists():
            log(paths, f"Pending input not found: {paths['input']}", "DEBUG")
            return 1

        # One process owns input consumption and output commits at a time.
        lock_context = input_run_lock(paths["input_lock"])
        lock_context.__enter__()
        cursor_committed = False
        pending, input_errors, next_input_cursor, cursor_metrics = _read_fresh_input(
            paths["input"], paths["input_cursor"]
        )
        batch_identity = cursor_metrics.get("batch_id")
        run_id = stable_id(
            "run",
            f"{str(paths['input'].resolve()).lower()}|{batch_identity or ('noop|' + str(cursor_metrics['new_offset']))}",
        )
        log(paths, f"Worker {VERSION} starting. run_id={run_id}")
        if cursor_metrics.get("initialized"):
            log(paths, "INPUT_CURSOR_INITIALIZED mode=READ_FROM_START existing_rows_are_eligible_for_processing")
        if cursor_metrics.get("recovered"):
            log(paths, (
                "INPUT_CURSOR_RECOVERED mode=REPLAY_FROM_START "
                f"reason={cursor_metrics.get('recovery_reason')} "
                f"previous_offset={cursor_metrics.get('previous_offset')} "
                f"read_offset={cursor_metrics.get('read_offset')}"
            ))
        log(paths, (
            "INPUT_CURSOR_LOADED "
            f"previous_offset={cursor_metrics['previous_offset']} "
            f"new_offset={cursor_metrics['new_offset']} "
            f"fresh_records={len(pending)} parse_errors={len(input_errors)} "
            f"partial_line={cursor_metrics['partial_line']} "
            f"batch_id={cursor_metrics.get('batch_id')}"
        ))
        log(paths, f"Fresh pending elements loaded: {len(pending)}")

        # Empty/partial-only input is a no-op. Initial or recovered cursors are
        # still committed at the last complete JSONL boundary so the next append
        # can finish a partial line without manual cursor deletion.
        if not pending and not input_errors:
            if cursor_metrics.get("initialized") or cursor_metrics.get("recovered"):
                next_input_cursor["committed_at"] = iso()
                write_json_atomic(paths["input_cursor"], next_input_cursor)
                log(paths, f"INPUT_CURSOR_INITIALIZED_COMMITTED offset={next_input_cursor['byte_offset']}")
            else:
                log(paths, "NO_FRESH_INPUT_RECORDS; downstream analysis skipped.")
            return 0

        extractions: list[dict[str, Any]] = []
        evidence: list[dict[str, Any]] = []
        worker_results: list[dict[str, Any]] = []
        audit: list[dict[str, Any]] = [audit_record(
            run_id, "RUN_STARTED", worker_version=VERSION,
            input_path=str(paths["input"]), input_count=len(pending),
            input_parse_errors=input_errors, input_batch_id=cursor_metrics.get("batch_id"),
            input_cursor_previous_offset=cursor_metrics["previous_offset"],
            input_cursor_new_offset=cursor_metrics["new_offset"],
            input_bytes_consumed=cursor_metrics["bytes_read"],
        )]
        if cursor_metrics.get("initialized"):
            audit.append(audit_record(
                run_id, "INPUT_CURSOR_INITIALIZED",
                mode="READ_FROM_START",
                initial_offset=cursor_metrics.get("read_offset", 0),
                fresh_records=len(pending),
            ))
        if cursor_metrics.get("recovered"):
            audit.append(audit_record(
                run_id, "INPUT_CURSOR_RECOVERED",
                mode="REPLAY_FROM_START",
                reason=cursor_metrics.get("recovery_reason"),
                previous_offset=cursor_metrics.get("previous_offset"),
                read_offset=cursor_metrics.get("read_offset"),
                fresh_records=len(pending),
            ))
        audit.append(audit_record(
            run_id, "FRESH_INPUT_BATCH_CREATED",
            batch_id=cursor_metrics.get("batch_id"),
            fresh_records=len(pending),
            parse_errors=len(input_errors),
            previous_offset=cursor_metrics["previous_offset"],
            proposed_offset=cursor_metrics["new_offset"],
        ))
        source_cache: dict[str, tuple[str, str]] = {}
        for element in pending:
            extraction, evs, wrs, _ = extract_element(element, paths["root"], args.window_seconds)
            extractions.append(extraction)
            evidence.extend(evs)
            worker_results.extend(wrs)
            p = extraction.get("source_path")
            if p:
                source_cache[p] = (extraction.get("status", "UNKNOWN"), extraction.get("source", {}).get("fingerprint", ""))
            if extraction["status"] != "EXTRACTED":
                audit.append(audit_record(run_id, "SOURCE_EXTRACTION_UNAVAILABLE", element_id=extraction["element_id"], source_path=p, status=extraction["status"], error=extraction.get("error")))
            elif extraction.get("source", {}).get("format") == "log":
                audit.append(audit_record(run_id, "LOG_WINDOW_APPLIED", element_id=extraction["element_id"], source_path=p, timestamp_filter=extraction.get("source", {}).get("timestamp_filter"), source_truncated=extraction.get("source", {}).get("truncated"), log_events=len(extraction.get("log_events", [])), event_limit_reached=extraction.get("event_limit_reached", False)))

        # STRICT INPUT BOUNDARY: only newly appended, unconsumed rows from
        # message-pending.jsonl are eligible for this run. Historical input rows
        # remain behind the committed cursor and are never reconsidered.
        audit.append(audit_record(run_id, "INPUT_SCOPE_ENFORCED", pending_elements=len(pending),
                                  extracted_sources=len({x.get("source_path") for x in extractions if x.get("source_path")})))
        health_scan_lines = sum(int(x.get("health_scan", {}).get("lines_scanned", 0)) for x in extractions)
        health_matches = sum(int(x.get("health_scan", {}).get("priority_matches", 0)) for x in extractions)
        audit.append(audit_record(run_id, "SYSTEM_HEALTH_SCAN_COMPLETED", lines_scanned=health_scan_lines,
                                  priority_matches=health_matches, independent_of_lifecycle=True))

        # De-duplicate repeated structured result records without losing their provenance.
        merged_results: dict[str, dict[str, Any]] = {}
        for row in worker_results:
            key = row["result_id"]
            if key not in merged_results:
                merged_results[key] = row
                continue
            existing = merged_results[key]
            for field in ("source_paths", "source_json_paths"):
                combined = list(existing.get(field, []))
                for value in row.get(field, []):
                    if value not in combined:
                        combined.append(value)
                existing[field] = combined
            existing.setdefault("duplicate_source_count", 1)
            existing["duplicate_source_count"] += 1
        worker_results = list(merged_results.values())

        valid = [x for x in extractions if x["status"] == "EXTRACTED"]
        correlation_units = expand_log_correlation_units(valid, evidence)
        groups, edges = correlate(correlation_units)
        correlation_rows = [build_correlation_record(g, i, edges) for i, g in enumerate(groups, 1)]

        persisted = load_action_state(paths["action_state"])
        prior_actions = persisted.get("actions", {})
        now = now_utc()
        action_states: dict[str, Any] = {}
        actions: list[dict[str, Any]] = []
        keyword_rows: list[dict[str, Any]] = []
        for group in groups:
            if not group_has_action_evidence(group, evidence, worker_results):
                continue
            action_id = resolve_persisted_action_id(group, prior_actions)
            previous = prior_actions.get(action_id, {})
            state = build_action_state(group, previous, worker_results, now, args.blocked_after_seconds, action_id_override=action_id, evidence=evidence)
            action = build_action_outcome(group, state, evidence, worker_results)

            # Keep RUNNING actions in the registry. Their first IN_PROGRESS
            # candidate is emitted once; later observations update state only.
            if state.get("lifecycle") == "RUNNING":
                already_announced = bool(previous.get("in_progress_candidate_emitted"))
                state["in_progress_candidate_emitted"] = True
                action["notification_required"] = not already_announced
                state["notification_snapshot"] = {
                    key: action.get(key)
                    for key in (
                        "element_ids", "subject", "facts", "execution_details",
                        "identifiers", "source_paths", "evidence_ids",
                        "worker_result_ids",
                    )
                }
                action_states[action_id] = state
            # Terminal and timed-out actions leave the active registry. Their
            # transition candidate remains protected by its stable candidate ID.
            actions.append(action)
            keyword_rows.append({
                "schema_version": SCHEMA, "record_type": "ACTION_KEYWORDS", "action_id": action_id,
                "keywords": build_keywords(group, evidence), "generated_at": iso(),
            })
            audit.append(audit_record(run_id, "ACTION_EVALUATED", action_id=action_id, outcome=state["outcome"], lifecycle=state["lifecycle"], reason=state["outcome_reason"], start_evidence_count=state["start_evidence_count"], terminal_evidence_count=state["terminal_evidence_count"], late_terminal_reconciled=state["late_terminal_reconciled"]))

        # Preserve still-active entries that were not present in this input
        # batch. They remain available for the next evidence/timeout evaluation.
        for prior_action_id, prior_state in prior_actions.items():
            if (
                prior_action_id in action_states
                or not isinstance(prior_state, dict)
                or str(prior_state.get("lifecycle") or "").upper() != "RUNNING"
            ):
                continue

            last_activity = (
                parse_dt(prior_state.get("last_activity_at"))
                or parse_dt(prior_state.get("last_event_at"))
                or parse_dt(prior_state.get("started_at"))
                or parse_dt(prior_state.get("first_seen_at"))
            )
            inactive_seconds = (now - last_activity).total_seconds() if last_activity else 0
            if last_activity and inactive_seconds >= args.blocked_after_seconds:
                blocked_state = dict(prior_state)
                blocked_state.update({
                    "lifecycle": "BLOCKED",
                    "outcome": "BLOCKED",
                    "business_outcome": "UNKNOWN",
                    "monitoring_status": "TIMED_OUT",
                    "outcome_reason": "TERMINAL_EVIDENCE_TIMEOUT",
                    "notification_required": True,
                    "last_evaluated_at": iso(now),
                    "blocked_at": iso(now),
                })
                snapshot = prior_state.get("notification_snapshot")
                snapshot = snapshot if isinstance(snapshot, dict) else {}
                timeout_action = {
                    "schema_version": SCHEMA,
                    "record_type": "ACTION_OUTCOME",
                    "action_id": prior_action_id,
                    "outcome": "BLOCKED",
                    "business_outcome": "UNKNOWN",
                    "lifecycle": "BLOCKED",
                    "monitoring_status": "TIMED_OUT",
                    "urgency": "URGENT",
                    "outcome_reason": "TERMINAL_EVIDENCE_TIMEOUT",
                    "notification_required": True,
                    "element_ids": snapshot.get("element_ids", prior_state.get("element_ids", [])),
                    "subject": snapshot.get("subject", {}),
                    "facts": list(snapshot.get("facts", [])) + ["Status: blocked."],
                    "execution_details": snapshot.get("execution_details", []),
                    "identifiers": snapshot.get("identifiers", {}),
                    "source_paths": snapshot.get("source_paths", []),
                    "evidence_ids": snapshot.get("evidence_ids", []),
                    "worker_result_ids": snapshot.get("worker_result_ids", []),
                }
                actions.append(timeout_action)
                audit.append(audit_record(
                    run_id, "ACTION_TIMED_OUT_WITHOUT_NEW_ACTIVITY",
                    action_id=prior_action_id,
                    last_activity_at=iso(last_activity),
                    inactive_seconds=round(inactive_seconds, 1),
                    blocked_after_seconds=args.blocked_after_seconds,
                ))
            else:
                action_states[prior_action_id] = prior_state

        incidents = build_incidents(evidence, now=now, fresh_seconds=args.alert_fresh_seconds)
        # Resolve incident-to-action links BEFORE notification grouping so an
        # ACTION_OUTCOME can own the user-facing failure while health evidence
        # remains available for provenance/audit.
        element_to_action: dict[str, str] = {}
        for action in actions:
            for element_id in action.get("element_ids", []):
                element_to_action[str(element_id)] = action["action_id"]
        action_by_element = {
            str(element_id): action
            for action in actions
            for element_id in action.get("element_ids", [])
        }
        system_fault_pattern = re.compile(
            r"\b(crash(?:ed)?|unresponsive|no\s+response|not\s+responding|"
            r"dismiss(?:ed|al)?|deadlock|worker\s+timeout|heartbeat\s+lost|"
            r"process\s+terminated|process\s+exit|blocked)\b",
            re.IGNORECASE,
        )
        for incident in incidents:
            linked_action = action_by_element.get(str(incident.get("element_id")))
            incident["related_action_id"] = linked_action.get("action_id") if linked_action else None
            incident["related_action_outcome"] = linked_action.get("outcome") if linked_action else None
            incident_text = " ".join(str(incident.get(k) or "") for k in (
                "event", "message", "failure_reason", "status"
            ))
            # A completed execution reporting FAILED is an action result, not
            # automatically a system-health incident. Explicit runtime faults
            # remain eligible for SYSTEM_HEALTH_ALERT.
            if (
                linked_action
                and str(linked_action.get("outcome") or "").upper() == "FAILED"
                and not system_fault_pattern.search(incident_text)
            ):
                incident["notification_required"] = False
                incident["notification_policy"] = "SUPPRESSED_ACTION_OUTCOME_OWNS_FAILURE"

        # Incident cases are built ONLY from incidents extracted from this pending
        # batch. Historical output ledgers are archives, never new evidence inputs.
        alert_cases, system_alert_notifications = aggregate_incident_cases(incidents, now, args.alert_fresh_seconds)

        # Attach action identity through the normalized identifier map. Do not
        # reintroduce duplicate top-level action fields into WORKER_RESULT.
        for action in actions:
            element_set = set(action.get("element_ids", []))
            for worker_result in worker_results:
                if not isinstance(worker_result, dict):
                    continue
                result_identifiers = worker_result.get("identifiers") if isinstance(worker_result.get("identifiers"), dict) else {}
                result_element_ids = set(str(x) for x in result_identifiers.get("element_id", []))
                if result_element_ids & element_set:
                    identifiers = worker_result.setdefault("identifiers", {})
                    identifiers["action_id"] = [action["action_id"]]
                    worker_result["identifiers"] = {k: sorted(set(v)) for k, v in identifiers.items() if v}
        # One ACTION_OUTCOME candidate per qualifying action, plus one health
        # candidate per distinct causal incident not already covered by an action.
        notifications = build_notifications(actions, [], worker_results, evidence)
        existing_candidate_ids = {x.get("candidate_id") for x in notifications}
        notifications.extend(x for x in system_alert_notifications if x.get("candidate_id") not in existing_candidate_ids)

        # A logical action/incident can legitimately recur in a later execution.
        # Keep its stable logical identity for traceability, but give each worker
        # run a distinct delivery candidate and message identity. This prevents
        # merge_records() from overwriting a prior notification for a new run.
        for candidate in notifications:
            logical_candidate_id = str(candidate.get("candidate_id") or "")
            candidate["source_candidate_id"] = logical_candidate_id or None
            candidate["run_id"] = run_id
            if candidate.get("candidate_type") != "ACTION_OUTCOME":
                candidate["candidate_id"] = stable_id(
                    "notification", f"{run_id}|{logical_candidate_id or canonical_json(candidate)}"
                )
            # ACTION_OUTCOME IDs are transition-scoped (action + outcome), so
            # repeated IN_PROGRESS is deduplicated but SUCCESS/FAILED/BLOCKED
            # can still be delivered as the next lifecycle transition.
            candidate["message_id"] = stable_id("message", candidate["candidate_id"])
            candidate["generated_at"] = iso(now)

        # Add evidence references and action-state metadata to audit.
        audit.extend(audit_record(
            run_id, "EVIDENCE_EXTRACTED",
            evidence_id=e["evidence_id"], evidence_type=e.get("evidence_type"),
            severity=e.get("severity"), source_path=e.get("source_path"),
            line=e.get("line"), json_path=e.get("json_path"),
            matched_terms=e.get("matched_terms"),
            worker=e.get("worker"), completed_at=e.get("completed_at"),
            failure_reason=e.get("failure_reason"),
            execution_id=e.get("execution_id"), command_id=e.get("command_id"),
        ) for e in evidence)
        audit.extend(
            audit_record(
                run_id,
                "WORKER_RESULT_PRESERVED",
                result_id=r["result_id"],
                worker=r.get("worker"),
                status=r.get("status"),
                # Generic worker summaries may be strings (e.g. media.processing),
                # while normalized publisher summaries are objects. Never call
                # .get() until the value's shape has been checked.
                platform_count=(
                    r.get("summary", {}).get("platform_count")
                    if isinstance(r.get("summary"), dict) else None
                ),
                urls=[row.get("url") for row in _worker_platforms(r) if isinstance(row, dict) and row.get("url")],
                source_paths=(r.get("provenance", {}).get("source_paths", [])
                              if isinstance(r.get("provenance"), dict) else []),
                source_json_paths=(r.get("provenance", {}).get("source_json_paths", [])
                                   if isinstance(r.get("provenance"), dict) else []),
            )
            for r in worker_results
        )
        audit.append(audit_record(run_id, "RUN_COMPLETED", input_count=len(pending), extracted_count=sum(x["status"] == "EXTRACTED" for x in extractions), unavailable_count=sum(x["status"] != "EXTRACTED" for x in extractions), evidence_count=len(evidence), health_lines_scanned=health_scan_lines, health_priority_matches=health_matches, correlation_groups=len(groups), action_outcomes=len(actions), incidents=len(incidents), worker_results=len(worker_results), notification_candidates=len(notifications)))

        # Outputs are atomic individually; state is committed last.
        write_jsonl_atomic(paths["extractions"], extractions)
        write_jsonl_atomic(paths["evidence"], merge_records(paths["evidence"], evidence, "evidence_id"))
        write_jsonl_atomic(paths["correlations"], correlation_rows)
        write_jsonl_atomic(paths["keywords"], keyword_rows)
        write_jsonl_atomic(paths["actions"], merge_records(paths["actions"], actions, "action_id"))
        write_jsonl_atomic(paths["incidents"], merge_records(paths["incidents"], incidents, "incident_id"))
        # Results remain available to Response Generator across worker runs.
        write_jsonl_atomic(paths["worker_results"], merge_records(paths["worker_results"], worker_results, "result_id"))
        # Preserve the complete candidate ledger, but count only rows that are
        # genuinely new relative to the ledger BEFORE this merge. The generator
        # is not launched for candidates that were already present.
        existing_inbox_rows = read_existing_jsonl(paths["notifications"])
        existing_archive_rows = read_existing_jsonl(paths["notification_archive"])
        existing_notification_ids = {
            str(row.get("candidate_id"))
            for row in (existing_archive_rows + existing_inbox_rows)
            if row.get("candidate_id")
        }
        new_notifications: list[dict[str, Any]] = []
        seen_new_ids: set[str] = set()
        for candidate in notifications:
            candidate_id = str(candidate.get("candidate_id") or "")
            if candidate_id and candidate_id not in existing_notification_ids and candidate_id not in seen_new_ids:
                new_notifications.append(candidate)
                seen_new_ids.add(candidate_id)

        # Migrate/retain the full historical ledger in the archive. The file
        # consumed by Response Generator is deliberately a delta inbox, not the
        # merged history: old candidates are never presented again as new work.
        merged_notifications = merge_records(
            paths["notification_archive"],
            existing_inbox_rows + notifications,
            "candidate_id",
        )
        write_jsonl_atomic(paths["notification_archive"], merged_notifications)
        write_jsonl_atomic(paths["notifications"], new_notifications)
        notification_candidates_written = len(new_notifications)

        audit.append(audit_record(
            run_id,
            "NOTIFICATION_CANDIDATES_MERGED",
            candidates_built=len(notifications),
            candidates_before_merge=(len(existing_archive_rows) + len(existing_inbox_rows)),
            candidates_added=notification_candidates_written,
            candidates_after_merge=len(merged_notifications),
            candidate_ids=[x.get("candidate_id") for x in new_notifications],
            message_ids=[x.get("message_id") for x in new_notifications],
        ))

        write_jsonl_atomic(paths["audit"], read_existing_jsonl(paths["audit"]) + audit)
        write_json_atomic(paths["action_state"], {"schema_version": SCHEMA, "worker_version": VERSION, "updated_at": iso(now), "blocked_after_seconds": args.blocked_after_seconds, "actions": action_states})
        counts = Counter(a.get("outcome", "UNKNOWN") for a in actions)
        state = {
            "schema_version": SCHEMA, "worker_version": VERSION, "run_id": run_id, "last_run": iso(now),
            "root": str(paths["root"]), "input_file": str(paths["input"]),
            "outputs": {k: str(paths[k]) for k in ("extractions", "evidence", "correlations", "keywords", "actions", "incidents", "worker_results", "notifications", "notification_archive", "audit", "action_state", "input_cursor")},
            "input_cursor": {
                "path": str(paths["input_cursor"]),
                "batch_id": cursor_metrics.get("batch_id"),
                "previous_offset": cursor_metrics["previous_offset"],
                "read_offset": cursor_metrics["read_offset"],
                "committed_offset": cursor_metrics["new_offset"],
                "bytes_consumed": cursor_metrics["bytes_read"],
                "partial_line_waiting": cursor_metrics["partial_line"],
                "recovered": cursor_metrics.get("recovered", False),
                "recovery_reason": cursor_metrics.get("recovery_reason"),
            },
            "counts": {"input_elements": len(pending), "fresh_input_elements": len(pending), "extractions": len(extractions), "extracted": sum(x["status"] == "EXTRACTED" for x in extractions), "unavailable": sum(x["status"] != "EXTRACTED" for x in extractions), "evidence": len(evidence), "health_lines_scanned": health_scan_lines, "health_priority_matches": health_matches, "correlation_groups": len(groups), "action_outcomes": len(actions), "incidents": len(incidents), "worker_results": len(worker_results), "notification_candidates_built": len(notifications), "notification_candidates_added": notification_candidates_written, "notification_candidates_total": len(merged_notifications), "alert_cases": len(alert_cases), "outcomes": dict(counts)},
        }
        write_json_atomic(paths["state"], state)

        # Commit cursor LAST: every durable output for this batch must exist first.
        # A crash before this point replays the same byte range; stable batch/row
        # fingerprints allow the operator to identify that retry.
        next_input_cursor["committed_at"] = iso()
        write_json_atomic(paths["input_cursor"], next_input_cursor)
        cursor_committed = True
        log(paths, (
            "INPUT_CURSOR_COMMITTED "
            f"offset={next_input_cursor['byte_offset']} "
            f"line={next_input_cursor['line_number']} "
            f"batch_id={next_input_cursor.get('last_batch_id')}"
        ))

        # Downstream launch occurs only after the input batch and cursor are durable.
        start_response_generator(paths, notification_candidates_written)

        log(paths, "Worker completed.")
        log(paths, f"Input elements={len(pending)} extracted={state['counts']['extracted']} unavailable={state['counts']['unavailable']}")
        notification_counts = Counter(x.get("candidate_type", "UNKNOWN") for x in notifications)
        log(paths, f"Health scan lines={health_scan_lines} priority_matches={health_matches}")
        log(paths, f"Evidence={len(evidence)} groups={len(groups)} actions={len(actions)} incidents={len(incidents)} worker_results={len(worker_results)} alert_cases={len(alert_cases)} notifications_built={len(notifications)} notifications_new={notification_candidates_written} notifications_total={len(merged_notifications)}")
        log(paths, "Notification distribution=" + json.dumps(dict(notification_counts), ensure_ascii=False))
        log(paths, "Outcome distribution=" + json.dumps(dict(counts), ensure_ascii=False))
        print("\nOUTPUTS:")
        for key in ("extractions", "evidence", "correlations", "keywords", "actions", "incidents", "worker_results", "notifications", "notification_archive", "action_state", "input_cursor", "audit", "state"):
            print(f"  {key:18s}: {paths[key]}")
        return 0
    except Exception as exc:

        import traceback
        traceback.print_exc()

        try:
            if "paths" in locals():
                log(paths, f"Fatal worker error: {type(exc).__name__}: {exc}", "ERROR")
        except Exception:
            pass
        print(f"FATAL: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        try:
            if "lock_context" in locals():
                lock_context.__exit__(None, None, None)
        except Exception:
            pass


if __name__ == "__main__":
    sys.exit(main())