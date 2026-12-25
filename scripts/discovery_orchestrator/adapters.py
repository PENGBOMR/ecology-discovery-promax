"""Verified CLI and host-bridge adapters for Gemini, Claude, Codex, and AGORA.

Implements D06 through D18 and empirical runtime contracts P1 through P10 using
only the Python 3.10+ standard library.
"""

from __future__ import annotations

import json
import math
import os
import re
import shutil
import signal
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from .http_transport import check_agora_health
from .ledgers import LedgerStore
from .models import (
    AgentResult,
    AgentTask,
    Availability,
    ConsentTier,
    DecisionCategory,
    IsolationGrade,
    OrchestrationError,
    TaskStatus,
    sha256_bytes,
    utc_now_iso,
)
from .state import atomic_write_json

STRIPPED_ENV_API_KEYS: dict[str, tuple[str, ...]] = {
    "claude": (
        "ANTHROPIC_API_KEY",
        "ANTHROPIC_AUTH_TOKEN",
        "CLAUDE_CODE_USE_BEDROCK",
        "CLAUDE_CODE_USE_VERTEX",
    ),
    "codex": (
        "OPENAI_API_KEY",
        "CODEX_API_KEY",
        "OPENAI_BASE_URL",
    ),
    "gemini": (
        "GEMINI_API_KEY",
        "GOOGLE_API_KEY",
        "GOOGLE_GENAI_USE_VERTEXAI",
    ),
}

ALL_STRIPPED_API_KEYS: tuple[str, ...] = (
    "ANTHROPIC_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "CLAUDE_CODE_USE_BEDROCK",
    "CLAUDE_CODE_USE_VERTEX",
    "OPENAI_API_KEY",
    "CODEX_API_KEY",
    "OPENAI_BASE_URL",
    "GEMINI_API_KEY",
    "GOOGLE_API_KEY",
    "GOOGLE_GENAI_USE_VERTEXAI",
)

CONSENT_TIER_RANK: dict[str, int] = {
    ConsentTier.NONE.value: 0,
    ConsentTier.BRIEF_ONLY.value: 1,
    ConsentTier.BRIEF_AND_AGGREGATES.value: 2,
    ConsentTier.ROW_LEVEL.value: 3,
}

AGY_PACKET_INSTRUCTION = (
    "Read packet.md in the workspace directory and follow its instructions. "
    "Return only the requested response."
)

_AUTH_ERROR_RE = re.compile(
    r"(?:"
    r"authentication_error|permission_error|invalid_api_key|"
    r"\b(?:not\s+logged\s+in|login\s+required|authentication\s+failed|auth\s+required|"
    r"unauthorized|invalid\s+api\s+key|expired\s+token|credential|sign\s+in|401|403)\b"
    r")",
    re.IGNORECASE,
)

_QUOTA_EXHAUSTED_RE = re.compile(
    r"(?:"
    r"insufficient_quota|quota_exceeded|billing_hard_limit|usage_limit_exceeded|"
    r"hit\s+your\s+(?:[\w\-]+\s+){0,3}limit|credit\s+balance\s+is\s+too\s+low|"
    r"\b(?:quota\s+exceeded|out\s+of\s+quota|out\s+of\s+credits|"
    r"usage\s+limit\s+reached|monthly\s+limit|plan\s+limit|"
    r"exceeded\s+your\s+current\s+quota|billing\s+error)\b"
    r")",
    re.IGNORECASE,
)

_TRANSIENT_RATE_LIMIT_RE = re.compile(
    r"(?:"
    r"rate_limit(?:_error)?|overloaded(?:_error)?|RESOURCE_EXHAUSTED|"
    r"throttl(?:e|ed|ing)?|rate[\s\-]limit(?:ed|ing)?|"
    r"\b(?:429|529|too\s+many)\b"
    r")",
    re.IGNORECASE,
)

_TIMEOUT_STDERR_RE = re.compile(
    r"(?:DEADLINE_EXCEEDED|print_timeout|\btimed\s+out\b)",
    re.IGNORECASE,
)

# Strictly recognizes short CLI transport banners on non-zero exit (never scientific prose; D14 / B-P1-03)
_CLI_TRANSPORT_BANNER_RE = re.compile(
    r"^\s*(?:"
    r"agy_error\s*:|"
    r"you['\u2019]ve\s+hit\s+your\s+(?:[\w\-]+\s+){0,3}limit\b|"
    r"http\s+(?:error\s+|status\s+)?(?:401|403|429|529)\b|"
    r"(?:status|error|code)\s*[:=]\s*(?:401|403|429|529)\b|"
    r"(?:401|403|429|529)\s+(?:too\s+many\s+req[u]ests|unauthorized|forbidden|overloaded|rate[\s_\-]?limit)\b|"
    r"(?:api|server|service|provider|system)\s+is\s+overloaded\b|"
    r"overloaded_error\b|"
    r"please\s+run\s+/login\b|"
    r"(?:authentication_error|permission_error|invalid_api_key|insufficient_quota|"
    r"quota_exceeded|usage_limit_exceeded|rate_limit|overloaded|not\s+logged\s+in)\s*(?:[:.!]|$)"
    r")",
    re.IGNORECASE,
)

_SAFE_CMD_PATH_RE = re.compile(r"^[A-Za-z0-9_./:\\-]+$")
_SAFE_HOST_TASK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.\-]{0,127}$")
_CLAUDE_FAILURE_TERMINAL_REASONS = frozenset(
    {"error", "aborted", "cancelled", "canceled", "timeout", "timed_out", "failed", "max_budget_exceeded"}
)


def _validate_safe_host_task_id(task_id: str, target_dir: Path) -> Path:
    """Validate task_id as a single safe filename stem and verify path containment inside target_dir (R4-B2-P0-01)."""
    clean_tid = str(task_id or "").strip()
    if not clean_tid or ".." in clean_tid or not _SAFE_HOST_TASK_ID_RE.fullmatch(clean_tid):
        raise ValueError(
            f"Unsafe or malformed host-bridge task_id '{task_id}': must be a single bounded filename stem."
        )
    base_res = target_dir.resolve()
    probe_file = (base_res / f"{clean_tid}.json").resolve()
    if probe_file.parent != base_res:
        raise ValueError(f"Host-bridge task_id '{task_id}' escapes containment directory '{base_res}'.")
    return target_dir


def _is_equal_or_inside(candidate: Path, root: Path) -> bool:
    try:
        candidate.resolve().relative_to(root.resolve())
        return True
    except ValueError:
        return False


def _extract_verified_cli_banner(text: str | None, *, exit_code: int | None) -> str:
    """Return text ONLY if exit_code != 0 and text is a short CLI transport diagnostic banner (B-P1-03)."""
    if exit_code == 0 or not text:
        return ""
    cleaned = text.strip()
    if not cleaned or len(cleaned) > 220 or len(cleaned.splitlines()) > 3:
        return ""
    if _CLI_TRANSPORT_BANNER_RE.search(cleaned):
        return cleaned
    return ""


def verify_gemini_model_family(model_id: str | None) -> str:
    """Verify whether an explicit --model value confirms the Gemini model family (D12/D18)."""
    if not model_id or not isinstance(model_id, str):
        return "UNVERIFIED"
    cleaned = model_id.strip().lower()
    if not cleaned or cleaned in {"default", "auto", "unknown", "unverified"}:
        return "UNVERIFIED"
    if cleaned.startswith("gemini"):
        return "gemini"
    return "UNVERIFIED"


def _parse_csv_or_set(raw: Any) -> set[str]:
    if raw is None:
        return set()
    if isinstance(raw, str):
        return {item.strip().lower() for item in raw.split(",") if item.strip()}
    if isinstance(raw, (list, tuple, set, frozenset)):
        return {str(item).strip().lower() for item in raw if str(item).strip()}
    return set()


def _normalize_command_prefix(custom_cmd: Any) -> list[str] | None:
    if custom_cmd is None:
        return None
    if isinstance(custom_cmd, str) and custom_cmd.strip():
        return [custom_cmd.strip()]
    if isinstance(custom_cmd, (list, tuple)):
        parts = [str(x) for x in custom_cmd if str(x)]
        return parts if parts else None
    return None


def resolve_cli_executable(candidates: tuple[str, ...], custom_cmd: Any = None) -> list[str] | None:
    """Resolve custom test command prefix or system executable path."""
    override = _normalize_command_prefix(custom_cmd)
    if override is not None:
        exe0 = override[0]
        if Path(exe0).exists() or shutil.which(exe0) is not None:
            return override
        return None
    for cand in candidates:
        found = shutil.which(cand)
        if found:
            return [found]
    return None


def build_scrubbed_child_env(
    provider: str,
    allow_env_api_key: bool = False,
    base_env: dict[str, str] | None = None,
) -> tuple[dict[str, str], bool]:
    """Build child process environment stripping inherited API/routing keys by default (D15).

    Returns (child_env, provider_key_was_stripped).
    """
    source = dict(os.environ if base_env is None else base_env)
    provider_keys = STRIPPED_ENV_API_KEYS.get(provider.lower(), ())
    was_stripped = False

    for key in ALL_STRIPPED_API_KEYS:
        if key in provider_keys and allow_env_api_key:
            continue
        if key in source and source[key].strip():
            if key in provider_keys:
                was_stripped = True
        source.pop(key, None)

    source.pop("PYTHONPATH", None)
    source["PYTHONIOENCODING"] = "utf-8"
    return source, was_stripped


def classify_transport_error(
    *,
    exit_code: int | None,
    timed_out: bool,
    stderr_text: str,
    api_error_status: int | None = None,
    envelope_error_text: str = "",
    is_agy: bool = False,
    launch_error_kind: str | None = None,
) -> str:
    """Classify transport/CLI errors without ever scanning scientific prose output (D14, B-P1-03)."""
    if launch_error_kind == "NOT_INSTALLED":
        return Availability.NOT_INSTALLED.value
    if launch_error_kind:
        return Availability.FAILED_UNCLASSIFIED.value

    if timed_out:
        return Availability.TIMEOUT.value
    if is_agy and (exit_code == 3 or ("AGY_ERROR" in stderr_text and _TIMEOUT_STDERR_RE.search(stderr_text))):
        return Availability.TIMEOUT.value
    if _TIMEOUT_STDERR_RE.search(envelope_error_text) or _TIMEOUT_STDERR_RE.search(stderr_text):
        return Availability.TIMEOUT.value

    diagnostic = f"{stderr_text}\n{envelope_error_text}".strip()

    if api_error_status in {401, 403}:
        return Availability.AUTH_REQUIRED.value

    if _QUOTA_EXHAUSTED_RE.search(diagnostic):
        return Availability.QUOTA_EXHAUSTED.value

    if api_error_status in {429, 529} or _TRANSIENT_RATE_LIMIT_RE.search(diagnostic):
        return Availability.RATE_LIMITED_TRANSIENT.value

    if _AUTH_ERROR_RE.search(diagnostic):
        return Availability.AUTH_REQUIRED.value

    return Availability.FAILED_UNCLASSIFIED.value


def _create_unassigned_windows_job_object() -> int | None:
    """Create a Kill-On-Close Windows Job Object BEFORE launching child process so 0 descendants can escape (B-P1-06)."""
    if os.name != "nt":
        return None
    try:
        import ctypes  # noqa: PLC0415
        from ctypes import wintypes  # noqa: PLC0415

        kernel32 = ctypes.windll.kernel32
        kernel32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
        kernel32.CreateJobObjectW.restype = wintypes.HANDLE
        kernel32.SetInformationJobObject.argtypes = [wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD]
        kernel32.SetInformationJobObject.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL

        job = kernel32.CreateJobObjectW(None, None)
        if not job:
            return None

        class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_int64),
                ("PerJobUserTimeLimit", ctypes.c_int64),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class _IO_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("ReadOperationCount", ctypes.c_uint64),
                ("WriteOperationCount", ctypes.c_uint64),
                ("OtherOperationCount", ctypes.c_uint64),
                ("ReadTransferCount", ctypes.c_uint64),
                ("WriteTransferCount", ctypes.c_uint64),
                ("OtherTransferCount", ctypes.c_uint64),
            ]

        class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
                ("IoInfo", _IO_COUNTERS),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        info.BasicLimitInformation.LimitFlags = 0x2000  # JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        if not kernel32.SetInformationJobObject(job, 9, ctypes.byref(info), ctypes.sizeof(info)):
            kernel32.CloseHandle(job)
            return None
        return int(job)
    except Exception:  # noqa: BLE001
        return None


def _assign_and_resume_suspended_windows_proc(job_handle: int, proc: subprocess.Popen[bytes]) -> bool:
    """Assign suspended child process to Job Object and resume execution strictly after ownership is established (B-P1-06)."""
    if os.name != "nt" or not job_handle:
        return False
    try:
        import ctypes  # noqa: PLC0415
        from ctypes import wintypes  # noqa: PLC0415

        kernel32 = ctypes.windll.kernel32
        ntdll = ctypes.windll.ntdll
        kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
        ntdll.NtResumeProcess.argtypes = [wintypes.HANDLE]
        ntdll.NtResumeProcess.restype = ctypes.c_long

        proc_handle = int(getattr(proc, "_handle", 0) or 0)
        if not proc_handle:
            return False
        h_proc = wintypes.HANDLE(proc_handle)
        if not kernel32.AssignProcessToJobObject(wintypes.HANDLE(job_handle), h_proc):
            return False
        status = int(ntdll.NtResumeProcess(h_proc))
        return status >= 0
    except Exception:  # noqa: BLE001
        return False


def _close_windows_job_object(job_handle: int | None, *, terminate: bool) -> bool:
    if os.name != "nt" or not job_handle:
        return False
    try:
        import ctypes  # noqa: PLC0415
        from ctypes import wintypes  # noqa: PLC0415

        kernel32 = ctypes.windll.kernel32
        kernel32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
        kernel32.TerminateJobObject.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.CloseHandle.restype = wintypes.BOOL
        ok = True
        if terminate:
            ok = bool(kernel32.TerminateJobObject(wintypes.HANDLE(job_handle), 1))
        kernel32.CloseHandle(wintypes.HANDLE(job_handle))
        return ok
    except Exception:  # noqa: BLE001
        return False


def _kill_process_tree(
    proc: subprocess.Popen[bytes],
    pgid: int | None = None,
    job_handle: int | None = None,
) -> bool:
    """Terminate child and grandchild process tree even if immediate launcher exited (P9, B-P1-06)."""
    pid = proc.pid
    clean = True
    if os.name == "nt":
        job_killed = _close_windows_job_object(job_handle, terminate=True) if job_handle else False
        try:
            tk = subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
                check=False,
            )
            if tk.returncode != 0 and not job_killed:
                clean = False
                if proc.poll() is None:
                    proc.kill()
        except Exception:  # noqa: BLE001
            if not job_killed:
                clean = False
            if proc.poll() is None:
                try:
                    proc.kill()
                except OSError:
                    pass
    else:
        target_pgid = pgid if pgid is not None else pid
        try:
            os.killpg(target_pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        except Exception:  # noqa: BLE001
            clean = False
            if proc.poll() is None:
                try:
                    proc.kill()
                except OSError:
                    pass
    return clean


def run_process_with_tree_kill(
    argv: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout_s: int,
    stdin_bytes: bytes | None = None,
) -> tuple[int | None, bytes, bytes, bool, float]:
    """Execute CLI via Popen capturing raw bytes, handling launch OSError, and killing full tree on timeout (B-P1-06)."""
    t0 = time.monotonic()
    popen_kwargs: dict[str, Any] = {
        "cwd": str(cwd),
        "env": env,
        "stdin": subprocess.PIPE if stdin_bytes is not None else subprocess.DEVNULL,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
    }
    job_handle: int | None = None
    if os.name == "nt":
        job_handle = _create_unassigned_windows_job_object()
        if job_handle is None:
            elapsed = round(max(0.0, time.monotonic() - t0), 4)
            return (
                None,
                b"",
                b"LAUNCH_OS_ERROR: Failed to initialize Windows Job Object containment.",
                False,
                elapsed,
            )
        # CREATE_NEW_PROCESS_GROUP (0x00000200) | CREATE_SUSPENDED (0x00000004)
        popen_kwargs["creationflags"] = int(getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)) | 0x00000004
    else:
        popen_kwargs["start_new_session"] = True

    try:
        proc = subprocess.Popen(argv, **popen_kwargs)
    except FileNotFoundError as exc:
        if job_handle is not None:
            _close_windows_job_object(job_handle, terminate=False)
        elapsed = round(max(0.0, time.monotonic() - t0), 4)
        tag = "LAUNCH_NOT_INSTALLED" if cwd.is_dir() else "LAUNCH_OS_ERROR"
        return None, b"", f"{tag}: {exc}".encode("utf-8", errors="replace"), False, elapsed
    except OSError as exc:
        if job_handle is not None:
            _close_windows_job_object(job_handle, terminate=False)
        elapsed = round(max(0.0, time.monotonic() - t0), 4)
        return None, b"", f"LAUNCH_OS_ERROR: {type(exc).__name__}: {exc}".encode("utf-8", errors="replace"), False, elapsed

    if os.name == "nt" and job_handle is not None:
        if not _assign_and_resume_suspended_windows_proc(job_handle, proc):
            try:
                proc.kill()
                proc.wait(timeout=2.0)
            except Exception:  # noqa: BLE001
                pass
            for pipe in (proc.stdout, proc.stderr, proc.stdin):
                if pipe is not None:
                    try:
                        pipe.close()
                    except OSError:
                        pass
            _close_windows_job_object(job_handle, terminate=True)
            elapsed = round(max(0.0, time.monotonic() - t0), 4)
            return (
                None,
                b"",
                b"LAUNCH_OS_ERROR: Failed to bind suspended Windows child process to Job Object.",
                False,
                elapsed,
            )

    pgid: int | None = proc.pid if os.name != "nt" else None
    timed_out = False
    try:
        out_b, err_b = proc.communicate(input=stdin_bytes, timeout=max(1.0, float(timeout_s)))
    except subprocess.TimeoutExpired as exc_to:
        timed_out = True
        partial_out = exc_to.stdout if isinstance(exc_to.stdout, bytes) else b""
        partial_err = exc_to.stderr if isinstance(exc_to.stderr, bytes) else b""
        killed_clean = _kill_process_tree(proc, pgid=pgid, job_handle=job_handle)
        job_handle = None
        drain_buf: dict[str, bytes] = {}

        def _bounded_drain() -> None:
            try:
                ro, re_b = proc.communicate(timeout=1.5)
                drain_buf["out"] = ro or b""
                drain_buf["err"] = re_b or b""
            except Exception:  # noqa: BLE001
                for pipe in (proc.stdout, proc.stderr, proc.stdin):
                    if pipe is not None:
                        try:
                            pipe.close()
                        except OSError:
                            pass

        drainer = threading.Thread(target=_bounded_drain, daemon=True)
        drainer.start()
        drainer.join(timeout=2.0)
        if not drainer.is_alive() and "out" in drain_buf:
            r_out = drain_buf["out"]
            r_err = drain_buf["err"]
            out_b = r_out if (partial_out and r_out.startswith(partial_out)) else (partial_out + r_out)
            err_b = r_err if (partial_err and r_err.startswith(partial_err)) else (partial_err + r_err)
            if not killed_clean:
                err_b = err_b + b"\n[PROCESS_TREE_CLEANUP_INCOMPLETE]"
        else:
            out_b = partial_out
            warn = b"\n[PROCESS_TREE_CLEANUP_INCOMPLETE]" if not killed_clean else b"\n[PIPE_DRAIN_TIMEOUT_AFTER_KILL]"
            err_b = partial_err + warn
    finally:
        if job_handle is not None:
            _close_windows_job_object(job_handle, terminate=False)
    elapsed = round(max(0.0, time.monotonic() - t0), 4)
    return proc.returncode, out_b or b"", err_b or b"", timed_out, elapsed


def _strict_cfg_bool(
    val: Any,
    *,
    default: bool,
    errors: list[str],
    label: str,
    allow_none: bool = True,
) -> bool:
    """Require literal JSON booleans in provider settings so 'false' or explicit null never enable sharing (R3-B-P0-02)."""
    if val is None:
        if allow_none:
            return default
        errors.append(f"Explicit null configuration for '{label}' is invalid (expected true/false).")
        return False
    if isinstance(val, bool):
        return val
    errors.append(f"Malformed non-boolean configuration for '{label}' (expected true/false, got {type(val).__name__}).")
    return False


def _extract_provider_settings(provider: str, config: dict[str, Any] | None) -> dict[str, Any]:
    cfg = config or {}
    prov_map = cfg.get("providers", {})
    p_cfg = dict(prov_map.get(provider, {})) if isinstance(prov_map, dict) else {}
    cfg_errors: list[str] = []

    disabled_set = _parse_csv_or_set(cfg.get("disabled_providers"))
    if provider in disabled_set:
        p_cfg["enabled"] = False
    elif "enabled" in p_cfg:
        p_cfg["enabled"] = _strict_cfg_bool(
            p_cfg.get("enabled"),
            default=False,
            errors=cfg_errors,
            label=f"providers.{provider}.enabled",
            allow_none=False,
        )
    else:
        p_cfg["enabled"] = True

    has_explicit_auth = "authorized" in p_cfg
    explicit_prov_auth = (
        _strict_cfg_bool(
            p_cfg.get("authorized"),
            default=False,
            errors=cfg_errors,
            label=f"providers.{provider}.authorized",
            allow_none=False,
        )
        if has_explicit_auth
        else True
    )
    default_auth_all = (
        _strict_cfg_bool(
            cfg.get("default_authorize_all"),
            default=False,
            errors=cfg_errors,
            label="default_authorize_all",
            allow_none=False,
        )
        if "default_authorize_all" in cfg
        else False
    )

    allow_raw = cfg.get("allow_providers", cfg.get("authorized_providers"))
    if allow_raw is not None:
        allow_set = _parse_csv_or_set(allow_raw)
        p_cfg["authorized"] = bool((provider in allow_set) and (explicit_prov_auth is True))
    elif has_explicit_auth:
        p_cfg["authorized"] = explicit_prov_auth is True
    else:
        p_cfg["authorized"] = bool(p_cfg.get("consent_tier", "NONE") != ConsentTier.NONE.value) and (
            "providers" in cfg or (default_auth_all is True)
        )

    default_tier = str(
        cfg.get(
            "default_consent_tier",
            ConsentTier.BRIEF_AND_AGGREGATES.value if (p_cfg.get("authorized") is True) else ConsentTier.NONE.value,
        )
    )
    tiers_map = cfg.get("consent_tiers", {})
    if "consent_tier" not in p_cfg:
        if isinstance(tiers_map, dict) and provider in tiers_map:
            p_cfg["consent_tier"] = str(tiers_map[provider])
        elif p_cfg.get("authorized") is True:
            p_cfg["consent_tier"] = default_tier
        else:
            p_cfg["consent_tier"] = ConsentTier.NONE.value

    if p_cfg.get("authorized") is not True:
        p_cfg["consent_tier"] = ConsentTier.NONE.value

    custom_cmds = cfg.get("custom_commands", {})
    if "custom_command" not in p_cfg and isinstance(custom_cmds, dict) and provider in custom_cmds:
        p_cfg["custom_command"] = custom_cmds[provider]
    if "custom_command" not in p_cfg and "executable" in p_cfg:
        p_cfg["custom_command"] = p_cfg["executable"]

    allow_env_raw = cfg.get("allow_env_api_keys")
    if "allow_env_api_key" in p_cfg:
        p_cfg["allow_env_api_key"] = _strict_cfg_bool(
            p_cfg.get("allow_env_api_key"),
            default=False,
            errors=cfg_errors,
            label=f"providers.{provider}.allow_env_api_key",
            allow_none=False,
        )
    elif isinstance(allow_env_raw, bool):
        p_cfg["allow_env_api_key"] = allow_env_raw
    elif isinstance(allow_env_raw, dict) and provider in allow_env_raw:
        p_cfg["allow_env_api_key"] = _strict_cfg_bool(
            allow_env_raw.get(provider),
            default=False,
            errors=cfg_errors,
            label=f"allow_env_api_keys.{provider}",
            allow_none=False,
        )
    else:
        p_cfg["allow_env_api_key"] = provider in _parse_csv_or_set(allow_env_raw)

    if provider == "codex":
        if "quota_exhausted" in p_cfg and not isinstance(p_cfg["quota_exhausted"], bool):
            p_cfg["quota_exhausted"] = str(p_cfg["quota_exhausted"]).strip().lower() in {"1", "true", "yes", "exhausted"}
        elif "quota_exhausted" not in p_cfg and "codex_quota_exhausted" in cfg:
            raw_qe = cfg["codex_quota_exhausted"]
            p_cfg["quota_exhausted"] = (
                raw_qe if isinstance(raw_qe, bool) else str(raw_qe).strip().lower() in {"1", "true", "yes", "exhausted"}
            )

    if provider == "gemini" and "transport" not in p_cfg:
        if cfg.get("host_bridge") is True or cfg.get("gemini_transport") == "host_bridge":
            p_cfg["transport"] = "host_bridge"
        else:
            p_cfg["transport"] = str(cfg.get("gemini_transport", "agy"))

    if "retry_backoff_s" not in p_cfg:
        p_cfg["retry_backoff_s"] = float(cfg.get("retry_backoff_s", 1.0))

    if cfg_errors:
        p_cfg["_config_validation_error"] = "; ".join(cfg_errors)
        p_cfg["authorized"] = False
        p_cfg["allow_env_api_key"] = False

    return p_cfg


def _safe_nonneg_finite_float(val: Any) -> tuple[float, bool]:
    """Parse a finite non-negative float without raising ValueError or OverflowError on malformed CLI envelopes (NEW-B-P1-03)."""
    if val is None:
        return 0.0, True
    if isinstance(val, bool):
        return 0.0, False
    if isinstance(val, (int, float)):
        try:
            fval = float(val)
        except (OverflowError, ValueError, TypeError):
            return 0.0, False
        return (fval, True) if (math.isfinite(fval) and fval >= 0.0) else (0.0, False)
    if isinstance(val, str) and val.strip():
        try:
            fval = float(val.strip())
            return (fval, True) if (math.isfinite(fval) and fval >= 0.0) else (0.0, False)
        except (OverflowError, ValueError, TypeError):
            return 0.0, False
    return 0.0, False


def _safe_nonneg_int(val: Any) -> int:
    if val is None or isinstance(val, bool):
        return 0
    if isinstance(val, int):
        return max(0, val)
    try:
        return max(0, int(str(val).strip()))
    except (TypeError, ValueError):
        return 0


def _select_primary_model_from_usage(model_usage: dict[str, Any]) -> str | None:
    """Pick the primary model from Claude modelUsage by highest token count / cost (A-P2-21, NEW-B-P1-03)."""
    best_model: str | None = None
    best_score: tuple[int, float] = (-1, -1.0)
    for key, entry in model_usage.items():
        if isinstance(entry, dict):
            toks = _safe_nonneg_int(entry.get("inputTokens")) + _safe_nonneg_int(entry.get("outputTokens"))
            cost, _ = _safe_nonneg_finite_float(entry.get("costUSD"))
            canonical = str(entry.get("canonicalModel") or key)
        else:
            toks = 0
            cost = 0.0
            canonical = str(key)
        score = (toks, cost)
        if score > best_score:
            best_score = score
            best_model = canonical
    return best_model


class _BaseCliAdapter:
    provider_name: str = "unknown"
    default_family: str = "UNVERIFIED"

    def __init__(
        self,
        config: dict[str, Any] | None = None,
        workspace_root: Path | None = None,
    ) -> None:
        self.workspace_root = Path(workspace_root) if workspace_root is not None else None
        self.config = config or {}
        self.settings = _extract_provider_settings(self.provider_name, self.config)
        self.subprocess_call_count = 0
        self.last_argv: list[str] | None = None

    def update_config(self, config: dict[str, Any], workspace_root: Path | None = None) -> None:
        self.config = config
        if workspace_root is not None:
            self.workspace_root = Path(workspace_root)
        self.settings = _extract_provider_settings(self.provider_name, self.config)

    def get_consent_tier(self) -> str:
        return str(self.settings.get("consent_tier", ConsentTier.NONE.value))

    def _resolve_state_json_path(self) -> Path | None:
        if self.workspace_root is None:
            return None
        primary = self.workspace_root / "00_PROJECT" / "RESEARCH_STATE.json"
        if primary.is_file():
            return primary
        legacy = self.workspace_root / "RESEARCH_STATE.json"
        if legacy.is_file():
            return legacy
        return None

    def _protected_roots(self) -> list[Path]:
        roots: list[Path] = []
        if self.workspace_root is not None:
            ws_res = self.workspace_root.resolve()
            roots.append(ws_res)
            if ws_res.name == "_RESEARCH_DISCOVERY" and ws_res.parent != ws_res:
                roots.append(ws_res.parent)
                # B-P1-05: D05 default sibling layout places workspace at <parent>/<study>__discovery/_RESEARCH_DISCOVERY
                parent_name = ws_res.parent.name
                if parent_name.endswith("__discovery") and len(parent_name) > len("__discovery"):
                    sib_study = (ws_res.parent.parent / parent_name[: -len("__discovery")]).resolve()
                    roots.append(sib_study)
            for cfg_rel in ("00_PROJECT/PROJECT_CONFIG.json", "00_PROJECT/RESEARCH_STATE.json"):
                cfg_p = ws_res / cfg_rel
                if cfg_p.is_file():
                    try:
                        cfg_obj = json.loads(cfg_p.read_text(encoding="utf-8"))
                        if isinstance(cfg_obj, dict):
                            for dk in ("data_dir", "raw_data_dir"):
                                if cfg_obj.get(dk):
                                    roots.append(Path(str(cfg_obj[dk])).resolve())
                    except (OSError, json.JSONDecodeError):
                        pass
        raw_dd = self.config.get("data_dir") or self.config.get("raw_data_dir")
        if raw_dd:
            try:
                roots.append(Path(str(raw_dd)).resolve())
            except OSError:
                pass
        return roots

    def _can_retry_transient(self, task: AgentTask, *, first_attempt_elapsed_s: float = 0.0) -> bool:
        """Require affirmative retry authorization + verified 2nd-call & wall-clock budget right before attempt 2 (B-P1-15)."""
        raw_allow = task.metadata.get("allow_transient_retry")
        if raw_allow is False or (raw_allow is not None and raw_allow is not True):
            return False
        rem_allow = task.metadata.get("remaining_call_allowance")
        has_affirmative_meta = False
        if rem_allow is not None:
            try:
                if isinstance(rem_allow, bool) or int(rem_allow) < 2:
                    return False
                if raw_allow is True:
                    has_affirmative_meta = True
            except (TypeError, ValueError):
                return False

        st_path = self._resolve_state_json_path()
        if st_path is not None:
            try:
                from .dag import DAGScheduler  # noqa: PLC0415
                from .models import BudgetLimits, DAGNode  # noqa: PLC0415

                st_obj = json.loads(st_path.read_text(encoding="utf-8"))
                if not isinstance(st_obj, dict) or not isinstance(st_obj.get("resource_usage"), dict):
                    return False
                u_after_first = dict(st_obj["resource_usage"])
                u_after_first["agent_calls_used"] = int(u_after_first.get("agent_calls_used", 0)) + 1
                u_after_first["wall_clock_s"] = float(u_after_first.get("wall_clock_s", 0.0)) + max(
                    0.0, float(first_attempt_elapsed_s)
                )
                phase_u = str(task.phase or "").strip().upper()
                tid_u = str(task.task_id or "").strip().upper()
                is_fals = phase_u == "PHASE_7_FALSIFICATION" or tid_u.startswith(("FALSIFY_", "P7_"))
                if is_fals:
                    u_after_first["falsification_calls_used"] = int(
                        u_after_first.get("falsification_calls_used", 0)
                    ) + 1
                probe_node = DAGNode(
                    task_id=task.task_id,
                    phase=task.phase,
                    task_type="RETRY_CHECK",
                    is_falsification=is_fals,
                    is_new_exploration=bool(task.metadata.get("is_new_exploration", False)),
                )
                lims = (
                    BudgetLimits.from_dict(u_after_first["limits"])
                    if isinstance(u_after_first.get("limits"), dict)
                    else BudgetLimits.for_mode(u_after_first.get("mode", "Standard"))
                )
                can_second, _ = DAGScheduler().can_dispatch_task(probe_node, u_after_first, lims)
                return bool(can_second)
            except Exception:  # noqa: BLE001
                return False

        if has_affirmative_meta:
            return True
        if raw_allow is None and rem_allow is None:
            try:
                from .models import BudgetLimits  # noqa: PLC0415

                raw_lims = self.config.get("limits")
                lims_fb = (
                    BudgetLimits.from_dict(raw_lims)
                    if isinstance(raw_lims, dict)
                    else BudgetLimits.for_mode(str(self.config.get("mode", "Standard")))
                )
                return bool(
                    int(lims_fb.max_agent_calls) >= 2
                    and float(lims_fb.max_wall_clock_s) > max(0.0, float(first_attempt_elapsed_s))
                )
            except Exception:  # noqa: BLE001
                return False
        return False

    def _verify_authoritative_decision_g(self, task: AgentTask) -> bool:
        """Verify ROW_LEVEL outbound sharing against settled, affirmative, project/target-bound Decision G (NEW-B-P0-03)."""
        if task.metadata.get("decision_g_approved") is not True:
            return False
        if self.workspace_root is None:
            return False
        dec_id_filter = str(task.metadata.get("decision_g_id") or "").strip()
        req_pid = str(task.metadata.get("project_id") or self.config.get("project_id") or "").strip()
        st_path = self._resolve_state_json_path()
        if not req_pid and st_path is not None:
            try:
                st_live = json.loads(st_path.read_text(encoding="utf-8"))
                if isinstance(st_live, dict):
                    req_pid = str(st_live.get("project_id") or "").strip()
            except (OSError, json.JSONDecodeError):
                pass

        explicit_targets = {
            t.lower()
            for t in (
                str(task.metadata.get("sharing_scope_id") or "").strip(),
                str(task.metadata.get("dataset_id") or "").strip(),
            )
            if t
        }
        fallback_targets = {
            t.lower()
            for t in (
                str(task.question_id or "").strip(),
                str(task.task_id or "").strip(),
            )
            if t
        }
        required_targets = explicit_targets or fallback_targets
        prov_low = self.provider_name.lower()

        try:
            decisions = LedgerStore(self.workspace_root).read_all("decisions")
        except Exception:  # noqa: BLE001
            return False

        known_provs = {"gemini", "claude", "codex"}
        for d in reversed(decisions):
            if str(d.get("category") or "") != DecisionCategory.DECISION_G.value:
                continue
            if str(d.get("status") or "").upper() != "SETTLED":
                continue
            d_pid = str(d.get("project_id") or "").strip()
            if not d_pid or (req_pid and d_pid != req_pid):
                continue

            raw_scopes = [
                str(s).strip()
                for s in list(d.get("scope_ids") or [])
                + list(d.get("providers") or [])
                + ([str(d["provider"])] if d.get("provider") else [])
                if str(s).strip()
            ]
            if not raw_scopes:
                continue
            scopes_low = {s.lower() for s in raw_scopes}
            prov_matched = (
                prov_low in scopes_low
                or f"provider:{prov_low}" in scopes_low
                or ("all_providers" in scopes_low and not (scopes_low & (known_provs - {prov_low})))
            )
            if not prov_matched:
                continue

            non_prov_scopes = {
                s
                for s in scopes_low
                if s not in known_provs
                and not s.startswith("provider:")
                and s != "all_providers"
            }
            if required_targets:
                if not non_prov_scopes or not (non_prov_scopes & required_targets):
                    continue

            disp_up = str(d.get("disposition") or "").strip().upper()
            is_refused = d.get("approved") is False or disp_up in {"REJECTED", "REFUSED", "REVOKED", "DEFERRED", "UNCLEAR"}
            # Evaluate newer revocations BEFORE filtering by dec_id_filter so an older decision_g_id cannot bypass a later revocation!
            if is_refused:
                return False

            if dec_id_filter and str(d.get("decision_id") or "") != dec_id_filter:
                continue

            is_affirmatively_approved = d.get("approved") is True or disp_up in {"APPROVED", "APPROVE", "GRANTED"}
            if not is_affirmatively_approved:
                continue

            # NEW-B-P0-03: Inspect ONLY actual approved grants (NEVER requested_grants!)
            actual_grants_raw = (
                d.get("authorizes")
                if isinstance(d.get("authorizes"), list)
                else (d.get("approved_grants") if isinstance(d.get("approved_grants"), list) else None)
            )
            if actual_grants_raw is not None:
                grants = {str(g).strip().upper() for g in actual_grants_raw if str(g).strip()}
                has_row_grant = bool(grants & {"ROW_LEVEL_CONSENT", "ROW_LEVEL", "PROVIDER_ROW_LEVEL"})
            else:
                has_row_grant = d.get("authorize_row_level") is True
            if not has_row_grant:
                continue

            return True
        return False

    def _check_consent_gate(self, task: AgentTask | None = None) -> tuple[bool, str, str | None]:
        cfg_err = self.settings.get("_config_validation_error")
        if cfg_err:
            return False, Availability.NOT_AUTHORIZED.value, str(cfg_err)
        if self.settings.get("enabled") is False:
            return False, Availability.DISABLED_BY_USER.value, "Provider disabled by configuration."
        tier = str(self.settings.get("consent_tier", ConsentTier.NONE.value))
        if tier not in CONSENT_TIER_RANK:
            return False, Availability.NOT_AUTHORIZED.value, f"Unknown provider consent tier '{tier}'."
        if self.settings.get("authorized") is not True or tier == ConsentTier.NONE.value:
            return False, Availability.NOT_AUTHORIZED.value, "Provider outbound consent not granted (D06)."

        if task is not None:
            raw_tid_check = str(task.task_id or "").strip()
            if (
                not raw_tid_check
                or ".." in raw_tid_check
                or not _SAFE_HOST_TASK_ID_RE.fullmatch(raw_tid_check)
                or (len(raw_tid_check) + 1 + len(self.provider_name)) > 128
            ):
                return (
                    False,
                    Availability.FAILED_UNCLASSIFIED.value,
                    f"Unsafe or overlong task_id '{task.task_id}' for raw-log archival (must leave headroom for '_{self.provider_name}' within 128 chars; NEW-R6-W5-BC-01).",
                )
            phase_tok = str(task.phase or "").strip().upper()
            tid_tok = str(task.task_id or "").strip().upper()
            if (
                phase_tok in {"PHASE_2_INDEPENDENT_DISCOVERY", "PHASE_7_FALSIFICATION"}
                or tid_tok.startswith(("P2_", "FALSIFY_", "P7_"))
            ) and task.allow_read_tools is not False:
                return (
                    False,
                    Availability.NOT_AUTHORIZED.value,
                    "Tool-enabled file reads (allow_read_tools=True) are forbidden in blind Phase 2 and Phase 7 tasks (NEW-B-P1-04).",
                )
            req_tier = str(
                task.metadata.get("required_consent_tier", ConsentTier.BRIEF_AND_AGGREGATES.value)
            )
            if req_tier not in CONSENT_TIER_RANK:
                return (
                    False,
                    Availability.NOT_AUTHORIZED.value,
                    f"Unknown required_consent_tier '{req_tier}' (NEW-B-P0-03).",
                )
            if req_tier == ConsentTier.ROW_LEVEL.value and not self._verify_authoritative_decision_g(task):
                return (
                    False,
                    Availability.NOT_AUTHORIZED.value,
                    "ROW_LEVEL outbound sharing requires explicit settled PI Decision G (NEW-B-P0-03).",
                )
            if CONSENT_TIER_RANK[tier] < CONSENT_TIER_RANK[req_tier]:
                return (
                    False,
                    Availability.NOT_AUTHORIZED.value,
                    f"Provider consent tier {tier} is below required tier {req_tier}.",
                )
        return True, Availability.AVAILABLE.value, None

    def _archive_raw_logs(
        self,
        task: AgentTask,
        stdout_bytes: bytes,
        stderr_bytes: bytes,
        attempt: int = 1,
        *,
        selected_response_bytes: bytes | None = None,
        selected_source: str | None = None,
    ) -> tuple[str | None, str | None, str, str]:
        """Persist non-overwriting per-attempt raw logs and atomic SHA-256 manifest (D08, B-P2-05)."""
        out_sha = sha256_bytes(stdout_bytes)
        err_sha = sha256_bytes(stderr_bytes)
        target_dir: Path | None = None
        if self.workspace_root is not None:
            logs_root = self.workspace_root / "_internal" / "task_logs"
            logs_root.mkdir(parents=True, exist_ok=True)
            clean_tid = str(task.task_id or "").strip()
            safe_task_stem = f"{clean_tid}_{self.provider_name}"
            if (len(clean_tid) + 1 + len(self.provider_name)) > 128:
                raise ValueError(
                    f"task_id '{task.task_id}' exceeds archival length headroom for '_{self.provider_name}' (NEW-R6-W5-BC-01)."
                )
            _validate_safe_host_task_id(clean_tid, logs_root)
            _validate_safe_host_task_id(safe_task_stem, logs_root)
            cand_dir = logs_root / safe_task_stem
            if cand_dir.is_symlink():
                raise ValueError(f"Refusing symlink raw-log directory '{cand_dir}' (R5-B2-P0-01).")
            cand_res = cand_dir.resolve()
            if cand_res.parent != logs_root.resolve():
                raise ValueError(
                    f"Raw-log destination for task_id '{task.task_id}' escapes '{logs_root.resolve()}' (R5-B2-P0-01)."
                )
            target_dir = cand_res
        elif task.staging_dir is not None:
            stage_root = Path(task.staging_dir).resolve()
            cand_stage_logs = stage_root / "_raw_logs"
            if cand_stage_logs.is_symlink():
                raise ValueError(f"Refusing symlink staging raw-log directory '{cand_stage_logs}' (R5-B2-P0-01).")
            cand_stage_res = cand_stage_logs.resolve()
            if cand_stage_res.parent != stage_root:
                raise ValueError("Staging raw-log destination escapes staging_dir.")
            target_dir = cand_stage_res

        if target_dir is None:
            return None, None, out_sha, err_sha

        target_dir.mkdir(parents=True, exist_ok=True)
        existing_runs = len(list(target_dir.glob("run_*_stdout.raw")))
        seq = max(attempt, existing_runs + 1)

        def _seq_paths(s_num: int) -> tuple[Path, Path, Path]:
            return (
                target_dir / f"run_{s_num:03d}_stdout.raw",
                target_dir / f"run_{s_num:03d}_stderr.raw",
                target_dir / f"run_{s_num:03d}_selected.raw",
            )

        def _path_occupied_or_symlink(p: Path) -> bool:
            return p.is_symlink() or p.exists()

        out_file, err_file, sel_file = _seq_paths(seq)
        while (
            _path_occupied_or_symlink(out_file)
            or _path_occupied_or_symlink(err_file)
            or (selected_response_bytes is not None and _path_occupied_or_symlink(sel_file))
        ):
            seq += 1
            out_file, err_file, sel_file = _seq_paths(seq)

        def _write_exclusive_no_symlink(dst: Path, payload: bytes) -> None:
            if dst.is_symlink() or dst.resolve().parent != target_dir.resolve():
                raise ValueError(f"Refusing symlink or escaped raw-log path '{dst}' (R5-B2-P0-01).")
            with dst.open("xb") as fh:
                fh.write(payload)

        _write_exclusive_no_symlink(out_file, stdout_bytes)
        _write_exclusive_no_symlink(err_file, stderr_bytes)

        selected_file_name: str | None = None
        selected_sha: str | None = None
        if selected_response_bytes is not None:
            _write_exclusive_no_symlink(sel_file, selected_response_bytes)
            selected_file_name = sel_file.name
            selected_sha = sha256_bytes(selected_response_bytes)

        manifest_file = target_dir / "logs_sha256.json"
        records: list[dict[str, Any]] = []
        if manifest_file.is_file():
            try:
                loaded = json.loads(manifest_file.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    records = loaded
            except json.JSONDecodeError:
                # Preserve malformed manifest for forensic recovery and reconstruct from raw files (B-P2-05)
                corrupt_copy = target_dir / f"logs_sha256.corrupt.{int(time.time() * 1000)}.json"
                try:
                    os.replace(str(manifest_file), str(corrupt_copy))
                except OSError:
                    pass
                for prev_out in sorted(target_dir.glob("run_*_stdout.raw")):
                    if prev_out == out_file:
                        continue
                    m_seq = re.match(r"run_(\d+)_stdout\.raw$", prev_out.name)
                    p_seq = int(m_seq.group(1)) if m_seq else 0
                    prev_err = target_dir / f"run_{p_seq:03d}_stderr.raw"
                    records.append(
                        {
                            "seq": p_seq,
                            "attempt": p_seq,
                            "task_id": task.task_id,
                            "reconstructed": True,
                            "stdout_file": prev_out.name,
                            "stdout_sha256": sha256_bytes(prev_out.read_bytes()),
                            "stderr_file": prev_err.name if prev_err.is_file() else None,
                            "stderr_sha256": sha256_bytes(prev_err.read_bytes()) if prev_err.is_file() else None,
                        }
                    )

        new_entry: dict[str, Any] = {
            "seq": seq,
            "attempt": attempt,
            "task_id": task.task_id,
            "packet_sha256": task.packet_sha256,
            "stdout_file": out_file.name,
            "stdout_sha256": out_sha,
            "stderr_file": err_file.name,
            "stderr_sha256": err_sha,
            "recorded_utc": utc_now_iso(),
        }
        if selected_file_name and selected_sha:
            new_entry["selected_response_file"] = selected_file_name
            new_entry["selected_response_sha256"] = selected_sha
            new_entry["selected_response_source"] = selected_source or "selected"
        records.append(new_entry)
        atomic_write_json(manifest_file, records)

        if self.workspace_root is not None:
            try:
                return (
                    out_file.relative_to(self.workspace_root).as_posix(),
                    err_file.relative_to(self.workspace_root).as_posix(),
                    out_sha,
                    err_sha,
                )
            except ValueError:
                pass
        return str(out_file), str(err_file), out_sha, err_sha

    def _prepare_safe_exec_dir(self, task: AgentTask) -> tuple[Path, bool]:
        """Always execute CLIs in a fresh/empty external ASCII-safe eco_task_ temp directory (D09, B-P1-05)."""
        protected = self._protected_roots()
        candidate: Path | None = None
        if task.staging_dir:
            try:
                candidate = Path(task.staging_dir).resolve()
            except OSError:
                candidate = None
        canonical_pkt_bytes = task.packet_text.replace("\r\n", "\n").encode("utf-8")
        if (
            candidate is not None
            and candidate.is_dir()
            and not any(_is_equal_or_inside(candidate, root) for root in protected)
            and candidate.name.startswith("eco_task_")
            and _SAFE_CMD_PATH_RE.fullmatch(str(candidate))
        ):
            try:
                existing_entries = [p.name for p in candidate.iterdir()]
                if not existing_entries:
                    (candidate / "packet.md").write_bytes(canonical_pkt_bytes)
                    return candidate, False
            except OSError as exc:
                raise OrchestrationError(f"Unable to write packet in supplied external staging directory: {exc}") from exc

        candidate_roots: list[Path | None] = [None]
        if os.name == "nt":
            sys_drive = os.environ.get("SystemDrive", "C:")
            candidate_roots.append(Path(f"{sys_drive}\\Temp"))
            pub = os.environ.get("PUBLIC")
            if pub:
                candidate_roots.append(Path(pub) / "Temp")
        else:
            candidate_roots.append(Path("/tmp"))
            candidate_roots.append(Path("/var/tmp"))

        for root_opt in candidate_roots:
            if root_opt is not None:
                if any(_is_equal_or_inside(root_opt, root) for root in protected):
                    continue
                try:
                    root_opt.mkdir(parents=True, exist_ok=True)
                except OSError:
                    continue
                if not _SAFE_CMD_PATH_RE.fullmatch(str(root_opt)):
                    continue
            try:
                cand_dir = Path(
                    tempfile.mkdtemp(prefix="eco_task_", dir=str(root_opt) if root_opt else None)
                ).resolve()
            except OSError:
                continue
            try:
                if (
                    not any(_is_equal_or_inside(cand_dir, root) for root in protected)
                    and _SAFE_CMD_PATH_RE.fullmatch(str(cand_dir))
                    and not any(cand_dir.iterdir())
                ):
                    (cand_dir / "packet.md").write_bytes(canonical_pkt_bytes)
                    return cand_dir, True
            except OSError:
                pass
            shutil.rmtree(cand_dir, ignore_errors=True)

        raise OrchestrationError(
            "Unable to allocate an empty, strict ASCII-safe external staging directory outside protected roots."
        )

    def _reset_exec_dir_for_retry(self, exec_dir: Path, owns_exec_dir: bool, task: AgentTask) -> tuple[Path, bool]:
        """Allocate a clean staging directory before attempt 2 so retries never inherit attempt 1 files (B-P1-05)."""
        if owns_exec_dir:
            shutil.rmtree(exec_dir, ignore_errors=True)
        retry_task = AgentTask(
            task_id=task.task_id,
            agent_name=task.agent_name,
            role=task.role,
            phase=task.phase,
            packet_text=task.packet_text,
            packet_sha256=task.packet_sha256,
            staging_dir=None,
            timeout_s=task.timeout_s,
            question_id=task.question_id,
            replication_id=task.replication_id,
            allow_read_tools=task.allow_read_tools,
            max_budget_usd=task.max_budget_usd,
            metadata=dict(task.metadata),
        )
        return self._prepare_safe_exec_dir(retry_task)

    def _format_stripped_key_hint(self, status: str, detail: str | None, key_was_stripped: bool) -> str | None:
        if status == Availability.AUTH_REQUIRED.value and key_was_stripped:
            hint = (
                f"Inherited environment API key for '{self.provider_name}' was stripped by default "
                f"to block unapproved metered billing (D15); sign in to subscription CLI or authorize "
                f"--allow-env-api-key {self.provider_name} under Decision D."
            )
            return f"{detail} | {hint}" if detail else hint
        return detail


def _detect_launch_error_kind(rc: int | None, stderr_text: str) -> str | None:
    if rc is not None:
        return None
    if stderr_text.startswith("LAUNCH_NOT_INSTALLED:"):
        return "NOT_INSTALLED"
    if stderr_text.startswith("LAUNCH_OS_ERROR:"):
        return "OS_ERROR"
    return None


class ClaudeAdapter(_BaseCliAdapter):
    """Official Claude Code CLI adapter verified via P5, P7a, and P8b (D10)."""

    provider_name = "claude"
    default_family = "claude"

    def _resolve_cmd(self) -> list[str] | None:
        candidates = ("claude.cmd", "claude") if os.name == "nt" else ("claude",)
        return resolve_cli_executable(candidates, self.settings.get("custom_command"))

    def probe(self) -> dict[str, Any]:
        ok, status, note = self._check_consent_gate()
        cmd = self._resolve_cmd()
        model = str(self.settings.get("model", "opus")).strip() or "opus"
        if not ok:
            avail = status
        elif cmd is None:
            avail = Availability.NOT_INSTALLED.value
            note = "claude CLI executable not found on PATH."
        else:
            avail = Availability.AVAILABLE.value
        return {
            "availability": avail,
            "transport": "cli",
            "executable_found": cmd is not None,
            "requested_model": model,
            "verified_family": "claude" if avail == Availability.AVAILABLE.value else "UNVERIFIED",
            "consent_tier": str(self.settings.get("consent_tier", ConsentTier.NONE.value)),
            "circuit_open": False,
            "voice_count": 1 if avail == Availability.AVAILABLE.value else 0,
            "file_reach": "NONE",
            "isolation_grade": IsolationGrade.PROCEDURALLY_ISOLATED.value,
            "notes": note or "",
        }

    def build_argv(self, base_cmd: list[str], task: AgentTask, model: str) -> list[str]:
        argv = [
            *base_cmd,
            "-p",
            "--model",
            model,
            "--restricted",
            "--strict-mcp-config",
            "--no-session-persistence",
            "--disable-slash-commands",
            "--permission-prompts",
            "none",
            "--output-format",
            "json",
        ]
        budget = task.max_budget_usd if task.max_budget_usd is not None else self.settings.get("max_budget_usd")
        if budget is not None:
            argv.extend(["--max-budget-usd", str(budget)])
        tool_spec = "Read,Glob,Grep" if task.allow_read_tools else ""
        argv.extend(["--tools", tool_spec])
        return argv

    def run_task(self, task: AgentTask) -> AgentResult:
        model = str(self.settings.get("model", "opus")).strip() or "opus"
        file_reach = "UNRESTRICTED_READ_POSSIBLE" if task.allow_read_tools else "NONE"
        ok, gate_status, gate_note = self._check_consent_gate(task)
        if not ok:
            return AgentResult(
                task_id=task.task_id,
                agent_name="claude",
                family="claude",
                status=gate_status,
                output_text=None,
                exit_code=None,
                requested_model=model,
                reported_model=None,
                transport="cli",
                context_kind="FRESH_PROCESS",
                file_reach=file_reach,
                error_detail=gate_note,
                attempts=0,
            )

        base_cmd = self._resolve_cmd()
        if base_cmd is None:
            return AgentResult(
                task_id=task.task_id,
                agent_name="claude",
                family="claude",
                status=Availability.NOT_INSTALLED.value,
                output_text=None,
                exit_code=None,
                requested_model=model,
                reported_model=None,
                transport="cli",
                context_kind="FRESH_PROCESS",
                file_reach=file_reach,
                error_detail="claude CLI executable not found.",
                attempts=0,
            )

        argv = self.build_argv(base_cmd, task, model)
        self.last_argv = list(argv)
        child_env, key_stripped = build_scrubbed_child_env(
            "claude",
            allow_env_api_key=(self.settings.get("allow_env_api_key") is True),
        )
        try:
            exec_dir, owns_exec_dir = self._prepare_safe_exec_dir(task)
        except OrchestrationError as exc:
            return AgentResult(
                task_id=task.task_id,
                agent_name="claude",
                family="claude",
                status=Availability.FAILED_UNCLASSIFIED.value,
                output_text=None,
                exit_code=None,
                requested_model=model,
                reported_model=None,
                transport="cli",
                context_kind="FRESH_PROCESS",
                file_reach=file_reach,
                error_detail=str(exc),
                attempts=0,
            )

        stdin_bytes = task.packet_text.replace("\r\n", "\n").encode("utf-8")
        backoff_s = float(self.settings.get("retry_backoff_s", 1.0))

        try:
            attempt = 0
            total_elapsed = 0.0
            total_cost = 0.0
            while True:
                attempt += 1
                self.subprocess_call_count += 1
                rc, out_b, err_b, timed_out, elapsed = run_process_with_tree_kill(
                    argv,
                    cwd=exec_dir,
                    env=child_env,
                    timeout_s=task.timeout_s,
                    stdin_bytes=stdin_bytes,
                )
                total_elapsed = round(total_elapsed + elapsed, 4)
                out_path, err_path, out_sha, err_sha = self._archive_raw_logs(
                    task, out_b, err_b, attempt=attempt
                )
                stdout_text = out_b.decode("utf-8", errors="replace")
                stderr_text = err_b.decode("utf-8", errors="replace")
                launch_err = _detect_launch_error_kind(rc, stderr_text)

                parsed = _try_parse_json_object(stdout_text)
                is_error = False
                api_err_status: int | None = None
                classifier_err_text = ""
                envelope_err_detail = ""
                cost_usd = 0.0
                usage: dict[str, Any] = {}
                reported_model: str | None = None
                result_text: str | None = None

                if isinstance(parsed, dict):
                    raw_api_status = parsed.get("api_error_status")
                    has_api_error_status = raw_api_status is not None and str(raw_api_status).strip() != ""
                    if isinstance(raw_api_status, int) and not isinstance(raw_api_status, bool):
                        api_err_status = raw_api_status
                    elif isinstance(raw_api_status, str) and re.fullmatch(r"[0-9]{1,4}", raw_api_status.strip()):
                        api_err_status = int(raw_api_status.strip())
                    term_reason = str(parsed.get("terminal_reason") or "").strip().lower()
                    has_err_field = parsed.get("error") is not None and parsed.get("error") != ""
                    cost_usd, cost_ok = _safe_nonneg_finite_float(parsed.get("total_cost_usd"))
                    model_usage = parsed.get("modelUsage")
                    model_usage_cost_ok = True
                    if isinstance(model_usage, dict):
                        for mu_ent in model_usage.values():
                            if isinstance(mu_ent, dict) and "costUSD" in mu_ent:
                                _, mu_ok = _safe_nonneg_finite_float(mu_ent.get("costUSD"))
                                if not mu_ok:
                                    model_usage_cost_ok = False
                                    break
                    cost_ok = cost_ok and model_usage_cost_ok
                    total_cost = round(total_cost + cost_usd, 6)
                    # B-P1-04 & NEW-B-P1-03: Reject non-null api_error_status, malformed cost, explicit error fields, or failure terminal_reason
                    is_error = (
                        bool(parsed.get("is_error", False))
                        or has_api_error_status
                        or (not cost_ok)
                        or has_err_field
                        or (bool(term_reason) and term_reason in _CLAUDE_FAILURE_TERMINAL_REASONS)
                    )
                    if isinstance(parsed.get("usage"), dict):
                        usage = dict(parsed["usage"])
                    if isinstance(model_usage, dict) and model_usage:
                        reported_model = _select_primary_model_from_usage(model_usage)
                    elif parsed.get("model"):
                        reported_model = str(parsed["model"])

                    if is_error:
                        explicit_err = str(parsed.get("error") or "").strip()
                        bad_cost_err = "invalid_total_cost_usd" if not cost_ok else ""
                        res_banner = (
                            _extract_verified_cli_banner(str(parsed.get("result") or ""), exit_code=rc)
                            if (not explicit_err and not bad_cost_err)
                            else ""
                        )
                        # B-P1-03: Only short verified CLI quota/auth/rate-limit banners on rc!=0 enter classifier (never generic Error: prose)
                        classifier_err_text = (
                            explicit_err
                            or bad_cost_err
                            or res_banner
                            or term_reason
                            or (str(raw_api_status) if has_api_error_status else "")
                            or "claude_error_envelope"
                        )
                        envelope_err_detail = (
                            explicit_err
                            or ("Claude JSON envelope has invalid non-numeric total_cost_usd." if not cost_ok else "")
                            or str(parsed.get("result") or "")[:240]
                            or term_reason
                            or "claude_error_envelope"
                        )
                    elif isinstance(parsed.get("result"), str) and parsed["result"].strip():
                        result_text = parsed["result"]
                    else:
                        is_error = True
                        classifier_err_text = "missing_result_field"
                        envelope_err_detail = "Claude JSON envelope missing non-empty string 'result' field."
                elif not timed_out and launch_err is None:
                    is_error = True
                    # B-P1-03: Never pass arbitrary malformed stdout prose into transport classifier!
                    classifier_err_text = (
                        _extract_verified_cli_banner(stdout_text, exit_code=rc) or "malformed_json_stdout"
                    )
                    non_json_hint = stdout_text.strip()[:240]
                    envelope_err_detail = (
                        f"Claude CLI did not emit a valid JSON object envelope: {non_json_hint}"
                        if non_json_hint
                        else "Empty output on Claude CLI stdout."
                    )

                if not timed_out and rc == 0 and launch_err is None and not is_error and result_text is not None:
                    return AgentResult(
                        task_id=task.task_id,
                        agent_name="claude",
                        family="claude",
                        status="COMPLETED",
                        output_text=result_text,
                        exit_code=0,
                        requested_model=model,
                        reported_model=reported_model,
                        transport="cli",
                        context_kind="FRESH_PROCESS",
                        file_reach=file_reach,
                        raw_stdout_path=out_path,
                        raw_stderr_path=err_path,
                        raw_stdout_sha256=out_sha,
                        raw_stderr_sha256=err_sha,
                        duration_s=total_elapsed,
                        cost_usd=total_cost,
                        usage=usage,
                        attempts=attempt,
                    )

                err_status = classify_transport_error(
                    exit_code=rc,
                    timed_out=timed_out,
                    stderr_text=stderr_text,
                    api_error_status=api_err_status,
                    envelope_error_text=classifier_err_text,
                    launch_error_kind=launch_err,
                )
                if err_status == Availability.RATE_LIMITED_TRANSIENT.value and attempt == 1:
                    if backoff_s > 0:
                        time.sleep(min(backoff_s, 5.0))
                    post_wait_elapsed = total_elapsed + (min(backoff_s, 5.0) if backoff_s > 0 else 0.0)
                    if self._can_retry_transient(task, first_attempt_elapsed_s=post_wait_elapsed):
                        try:
                            exec_dir, owns_exec_dir = self._reset_exec_dir_for_retry(exec_dir, owns_exec_dir, task)
                            continue
                        except OrchestrationError:
                            pass

                detail = (stderr_text.strip() or envelope_err_detail.strip() or f"exit_code={rc}")[:500]
                detail = self._format_stripped_key_hint(err_status, detail, key_stripped)
                return AgentResult(
                    task_id=task.task_id,
                    agent_name="claude",
                    family="claude",
                    status=err_status,
                    output_text=None,
                    exit_code=rc,
                    requested_model=model,
                    reported_model=reported_model,
                    transport="cli",
                    context_kind="FRESH_PROCESS",
                    file_reach=file_reach,
                    raw_stdout_path=out_path,
                    raw_stderr_path=err_path,
                    raw_stdout_sha256=out_sha,
                    raw_stderr_sha256=err_sha,
                    duration_s=total_elapsed,
                    cost_usd=total_cost,
                    usage=usage,
                    error_detail=detail,
                    attempts=attempt,
                )
        finally:
            if owns_exec_dir:
                shutil.rmtree(exec_dir, ignore_errors=True)


class CodexAdapter(_BaseCliAdapter):
    """Official OpenAI Codex CLI adapter with strict pre-flight quota guard and turn lifecycle parser (D11, B-P1-01/02)."""

    provider_name = "codex"
    default_family = "codex"

    def _is_quota_pre_exhausted(self) -> bool:
        if bool(self.settings.get("quota_exhausted", False)):
            return True
        env_flag = os.environ.get("ECO_DISCOVERY_CODEX_QUOTA_EXHAUSTED", "").strip().lower()
        return env_flag in {"1", "true", "yes", "exhausted"}

    def _resolve_cmd(self) -> list[str] | None:
        candidates = ("codex.cmd", "codex") if os.name == "nt" else ("codex",)
        return resolve_cli_executable(candidates, self.settings.get("custom_command"))

    def probe(self) -> dict[str, Any]:
        model = str(self.settings.get("model", "")).strip() or None
        if self._is_quota_pre_exhausted():
            return {
                "availability": Availability.QUOTA_EXHAUSTED.value,
                "transport": "cli",
                "executable_found": self._resolve_cmd() is not None,
                "requested_model": model,
                "verified_family": "codex",
                "consent_tier": str(self.settings.get("consent_tier", ConsentTier.NONE.value)),
                "circuit_open": True,
                "voice_count": 0,
                "file_reach": "UNRESTRICTED_READ_POSSIBLE",
                "isolation_grade": IsolationGrade.CONTEXT_ISOLATED_FILE_ACCESS_POSSIBLE.value,
                "notes": "Quota pre-flagged exhausted; 0 subprocess calls made.",
            }

        ok, status, note = self._check_consent_gate()
        cmd = self._resolve_cmd()
        if not ok:
            avail = status
        elif cmd is None:
            avail = Availability.NOT_INSTALLED.value
            note = "codex CLI executable not found on PATH."
        else:
            avail = Availability.AVAILABLE.value

        return {
            "availability": avail,
            "transport": "cli",
            "executable_found": cmd is not None,
            "requested_model": model,
            "verified_family": "codex" if avail == Availability.AVAILABLE.value else "UNVERIFIED",
            "consent_tier": str(self.settings.get("consent_tier", ConsentTier.NONE.value)),
            "circuit_open": False,
            "voice_count": 1 if avail == Availability.AVAILABLE.value else 0,
            "file_reach": "UNRESTRICTED_READ_POSSIBLE",
            "isolation_grade": IsolationGrade.CONTEXT_ISOLATED_FILE_ACCESS_POSSIBLE.value,
            "notes": note or "",
        }

    def build_argv(self, base_cmd: list[str], model: str | None) -> list[str]:
        argv = [
            *base_cmd,
            "exec",
            "--sandbox",
            "read-only",
            "--skip-git-repo-check",
            "--ephemeral",
            "--ignore-user-config",
            "--ignore-rules",
            "--color",
            "never",
            "--json",
            "-o",
            "last_message.txt",
        ]
        if model:
            argv.extend(["-m", model])
        argv.append("-")
        return argv

    def run_task(self, task: AgentTask) -> AgentResult:
        model = str(self.settings.get("model", "")).strip() or None
        if self._is_quota_pre_exhausted():
            return AgentResult(
                task_id=task.task_id,
                agent_name="codex",
                family="codex",
                status=Availability.QUOTA_EXHAUSTED.value,
                output_text=None,
                exit_code=None,
                requested_model=model,
                reported_model=None,
                transport="cli",
                context_kind="FRESH_PROCESS",
                file_reach="UNRESTRICTED_READ_POSSIBLE",
                error_detail="Codex quota marked exhausted; skipped with 0 subprocess calls.",
                attempts=0,
            )

        ok, gate_status, gate_note = self._check_consent_gate(task)
        if not ok:
            return AgentResult(
                task_id=task.task_id,
                agent_name="codex",
                family="codex",
                status=gate_status,
                output_text=None,
                exit_code=None,
                requested_model=model,
                reported_model=None,
                transport="cli",
                context_kind="FRESH_PROCESS",
                file_reach="UNRESTRICTED_READ_POSSIBLE",
                error_detail=gate_note,
                attempts=0,
            )

        base_cmd = self._resolve_cmd()
        if base_cmd is None:
            return AgentResult(
                task_id=task.task_id,
                agent_name="codex",
                family="codex",
                status=Availability.NOT_INSTALLED.value,
                output_text=None,
                exit_code=None,
                requested_model=model,
                reported_model=None,
                transport="cli",
                context_kind="FRESH_PROCESS",
                file_reach="UNRESTRICTED_READ_POSSIBLE",
                error_detail="codex CLI executable not found.",
                attempts=0,
            )

        argv = self.build_argv(base_cmd, model)
        self.last_argv = list(argv)
        child_env, key_stripped = build_scrubbed_child_env(
            "codex",
            allow_env_api_key=(self.settings.get("allow_env_api_key") is True),
        )
        try:
            exec_dir, owns_exec_dir = self._prepare_safe_exec_dir(task)
        except OrchestrationError as exc:
            return AgentResult(
                task_id=task.task_id,
                agent_name="codex",
                family="codex",
                status=Availability.FAILED_UNCLASSIFIED.value,
                output_text=None,
                exit_code=None,
                requested_model=model,
                reported_model=None,
                transport="cli",
                context_kind="FRESH_PROCESS",
                file_reach="UNRESTRICTED_READ_POSSIBLE",
                error_detail=str(exc),
                attempts=0,
            )

        stdin_bytes = task.packet_text.replace("\r\n", "\n").encode("utf-8")
        backoff_s = float(self.settings.get("retry_backoff_s", 1.0))

        try:
            attempt = 0
            total_elapsed = 0.0
            while True:
                attempt += 1
                last_msg_file = exec_dir / "last_message.txt"
                if last_msg_file.exists():
                    last_msg_file.unlink()

                self.subprocess_call_count += 1
                rc, out_b, err_b, timed_out, elapsed = run_process_with_tree_kill(
                    argv,
                    cwd=exec_dir,
                    env=child_env,
                    timeout_s=task.timeout_s,
                    stdin_bytes=stdin_bytes,
                )
                total_elapsed = round(total_elapsed + elapsed, 4)
                stdout_text = out_b.decode("utf-8", errors="replace")
                stderr_text = err_b.decode("utf-8", errors="replace")
                launch_err = _detect_launch_error_kind(rc, stderr_text)

                reported_model, usage, jsonl_errors, fallback_msg = _parse_codex_jsonl(stdout_text)

                output_text: str | None = None
                selected_source: str | None = None
                sel_bytes: bytes | None = None
                if not timed_out and rc == 0 and launch_err is None and not jsonl_errors:
                    # B-P1-01 & P2-9: Fall back to completed JSONL agent_message when last_message.txt is absent OR whitespace-only;
                    # never accept arbitrary non-JSON plaintext stdout in --json mode!
                    if last_msg_file.exists():
                        raw_file_bytes = last_msg_file.read_bytes()
                        cand_txt = raw_file_bytes.decode("utf-8", errors="replace")
                        if cand_txt.strip():
                            output_text = cand_txt
                            selected_source = "last_message.txt"
                            sel_bytes = raw_file_bytes
                    if output_text is None and fallback_msg is not None and fallback_msg.strip():
                        output_text = fallback_msg
                        selected_source = "jsonl_agent_message"
                        sel_bytes = fallback_msg.encode("utf-8")

                out_path, err_path, out_sha, err_sha = self._archive_raw_logs(
                    task,
                    out_b,
                    err_b,
                    attempt=attempt,
                    selected_response_bytes=sel_bytes,
                    selected_source=selected_source,
                )

                if output_text is not None and output_text.strip():
                    return AgentResult(
                        task_id=task.task_id,
                        agent_name="codex",
                        family="codex",
                        status="COMPLETED",
                        output_text=output_text,
                        exit_code=0,
                        requested_model=model,
                        reported_model=reported_model,
                        transport="cli",
                        context_kind="FRESH_PROCESS",
                        file_reach="UNRESTRICTED_READ_POSSIBLE",
                        raw_stdout_path=out_path,
                        raw_stderr_path=err_path,
                        raw_stdout_sha256=out_sha,
                        raw_stderr_sha256=err_sha,
                        duration_s=total_elapsed,
                        usage=usage,
                        attempts=attempt,
                    )

                err_env = "\n".join(jsonl_errors) if jsonl_errors else "Empty or missing Codex output message."
                classifier_err = (
                    err_env
                    if jsonl_errors and err_env not in {"malformed_codex_jsonl_line", "missing_codex_turn_completed"}
                    else _extract_verified_cli_banner(stdout_text, exit_code=rc)
                )
                err_status = classify_transport_error(
                    exit_code=rc,
                    timed_out=timed_out,
                    stderr_text=stderr_text,
                    envelope_error_text=classifier_err,
                    launch_error_kind=launch_err,
                )
                if err_status == Availability.RATE_LIMITED_TRANSIENT.value and attempt == 1:
                    if backoff_s > 0:
                        time.sleep(min(backoff_s, 5.0))
                    post_wait_elapsed = total_elapsed + (min(backoff_s, 5.0) if backoff_s > 0 else 0.0)
                    if self._can_retry_transient(task, first_attempt_elapsed_s=post_wait_elapsed):
                        try:
                            exec_dir, owns_exec_dir = self._reset_exec_dir_for_retry(exec_dir, owns_exec_dir, task)
                            continue
                        except OrchestrationError:
                            pass

                detail = (stderr_text.strip() or err_env or f"exit_code={rc}")[:500]
                detail = self._format_stripped_key_hint(err_status, detail, key_stripped)
                return AgentResult(
                    task_id=task.task_id,
                    agent_name="codex",
                    family="codex",
                    status=err_status,
                    output_text=None,
                    exit_code=rc,
                    requested_model=model,
                    reported_model=reported_model,
                    transport="cli",
                    context_kind="FRESH_PROCESS",
                    file_reach="UNRESTRICTED_READ_POSSIBLE",
                    raw_stdout_path=out_path,
                    raw_stderr_path=err_path,
                    raw_stdout_sha256=out_sha,
                    raw_stderr_sha256=err_sha,
                    duration_s=total_elapsed,
                    usage=usage,
                    error_detail=detail,
                    attempts=attempt,
                )
        finally:
            if owns_exec_dir:
                shutil.rmtree(exec_dir, ignore_errors=True)


class GeminiAdapter(_BaseCliAdapter):
    """Gemini adapter supporting verified agy CLI (P1-P4/P8a) and non-deadlocking host_bridge (D12/D13)."""

    provider_name = "gemini"
    default_family = "gemini"

    def _transport_mode(self) -> str:
        mode = str(self.settings.get("transport", "agy")).strip().lower()
        return "host_bridge" if mode == "host_bridge" else "agy"

    def is_host_bridge(self) -> bool:
        return self._transport_mode() == "host_bridge"

    def _resolve_cmd(self) -> list[str] | None:
        candidates = ("agy.exe", "agy") if os.name == "nt" else ("agy",)
        return resolve_cli_executable(candidates, self.settings.get("custom_command"))

    def probe(self) -> dict[str, Any]:
        transport = self._transport_mode()
        req_model = str(self.settings.get("model", "")).strip() or None
        ok, status, note = self._check_consent_gate()

        if transport == "host_bridge":
            avail = Availability.AVAILABLE.value if ok else status
            # B-P1-07: Keep family strictly UNVERIFIED unless explicit Gemini model is configured
            # (never promote probe voice_count from historical unrelated response files on disk!).
            fam = verify_gemini_model_family(req_model)
            return {
                "availability": avail,
                "transport": "host_bridge",
                "executable_found": True,
                "requested_model": req_model,
                "verified_family": fam if avail == Availability.AVAILABLE.value else "UNVERIFIED",
                "consent_tier": str(self.settings.get("consent_tier", ConsentTier.NONE.value)),
                "circuit_open": False,
                "voice_count": 1 if (avail == Availability.AVAILABLE.value and fam == "gemini") else 0,
                "file_reach": "UNRESTRICTED_READ_POSSIBLE",
                "isolation_grade": IsolationGrade.LIMITED.value,
                "notes": note or "Non-blocking host packet bridge active (freeze_order=1).",
            }

        cmd = self._resolve_cmd()
        fam = verify_gemini_model_family(req_model)
        if not ok:
            avail = status
        elif cmd is None:
            avail = Availability.NOT_INSTALLED.value
            note = "agy CLI executable not found on PATH."
        else:
            avail = Availability.AVAILABLE.value
            if fam != "gemini":
                note = (
                    "Explicit Gemini --model not configured; family tagged UNVERIFIED "
                    "(does not count as independent Gemini voice per D12)."
                )

        return {
            "availability": avail,
            "transport": "agy",
            "executable_found": cmd is not None,
            "requested_model": req_model,
            "verified_family": fam if avail == Availability.AVAILABLE.value else "UNVERIFIED",
            "consent_tier": str(self.settings.get("consent_tier", ConsentTier.NONE.value)),
            "circuit_open": False,
            "voice_count": 1 if (avail == Availability.AVAILABLE.value and fam == "gemini") else 0,
            "file_reach": "UNRESTRICTED_READ_POSSIBLE",
            "isolation_grade": (
                IsolationGrade.CONTEXT_ISOLATED_FILE_ACCESS_POSSIBLE.value
                if fam == "gemini"
                else IsolationGrade.LIMITED.value
            ),
            "notes": note or "",
        }

    def build_argv(
        self,
        base_cmd: list[str],
        staging_dir: Path,
        timeout_s: int,
        requested_model: str | None,
    ) -> list[str]:
        """Construct empirically verified agy command vector (P1-P4, omitting --mode plan)."""
        argv = [
            *base_cmd,
            "--sandbox",
            "--disable-slash-commands",
            "--no-server",
            "--output-format",
            "json",
            "--print-timeout",
            f"{int(max(1, timeout_s))}s",
        ]
        if requested_model:
            argv.extend(["--model", requested_model])
        argv.extend(
            [
                "--add-dir",
                str(staging_dir),
                "-p",
                AGY_PACKET_INSTRUCTION,
            ]
        )
        return argv

    def _host_bridge_paths(self, task_id: str) -> tuple[Path, Path, Path]:
        if self.workspace_root is None:
            raise ValueError("workspace_root is required when running GeminiAdapter in host_bridge mode.")
        base = self.workspace_root / "_internal" / "host_bridge"
        pkt_dir = base / "packets"
        resp_dir = base / "responses"
        pkt_dir.mkdir(parents=True, exist_ok=True)
        resp_dir.mkdir(parents=True, exist_ok=True)
        pkt_base = _validate_safe_host_task_id(task_id, pkt_dir)
        resp_base = _validate_safe_host_task_id(task_id, resp_dir)
        clean_tid = str(task_id).strip()
        return pkt_base / f"{clean_tid}.md", pkt_base / f"{clean_tid}.meta.json", resp_base / f"{clean_tid}.json"

    def _run_host_bridge(self, task: AgentTask) -> AgentResult:
        req_model = str(self.settings.get("model", "")).strip() or None
        pkt_path, meta_path, resp_path = self._host_bridge_paths(task.task_id)

        if resp_path.exists():
            try:
                payload = json.loads(resp_path.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                payload = {}

            stored_sha = payload.get("packet_sha256")
            stored_rep = payload.get("replication_id")
            sha_mismatch = bool(task.packet_sha256 and (not stored_sha or stored_sha != task.packet_sha256))
            rep_mismatch = bool(task.replication_id and (not stored_rep or stored_rep != task.replication_id))

            if sha_mismatch or rep_mismatch:
                stale_path = resp_path.parent / f"stale_{task.task_id}_{int(time.time() * 1000)}.json"
                try:
                    os.replace(str(resp_path), str(stale_path))
                except OSError:
                    resp_path.unlink(missing_ok=True)
            else:
                rep_model = str(payload.get("reported_model") or "").strip() or None
                fam = verify_gemini_model_family(rep_model)
                ctx_kind = str(payload.get("context_kind") or "FRESH_SUBAGENT_DECLARED")
                out_text = str(payload.get("output_text", ""))
                resp_bytes = resp_path.read_bytes()
                resp_sha = sha256_bytes(resp_bytes)
                rel_resp = (
                    resp_path.resolve().relative_to(self.workspace_root.resolve()).as_posix()
                    if self.workspace_root
                    else str(resp_path)
                )
                if not out_text.strip():
                    return AgentResult(
                        task_id=task.task_id,
                        agent_name="gemini",
                        family=fam,
                        status=Availability.FAILED_UNCLASSIFIED.value,
                        output_text=None,
                        exit_code=1,
                        requested_model=req_model,
                        reported_model=rep_model,
                        transport="host_bridge",
                        context_kind=ctx_kind,
                        file_reach="UNRESTRICTED_READ_POSSIBLE",
                        raw_stdout_path=rel_resp,
                        raw_stdout_sha256=resp_sha,
                        error_detail="Submitted host-bridge response is empty.",
                    )
                return AgentResult(
                    task_id=task.task_id,
                    agent_name="gemini",
                    family=fam,
                    status="COMPLETED",
                    output_text=out_text,
                    exit_code=0,
                    requested_model=req_model,
                    reported_model=rep_model,
                    transport="host_bridge",
                    context_kind=ctx_kind,
                    file_reach="UNRESTRICTED_READ_POSSIBLE",
                    raw_stdout_path=rel_resp,
                    raw_stderr_path=None,
                    raw_stdout_sha256=resp_sha,
                    duration_s=0.0,
                )

        pkt_path.write_bytes(task.packet_text.replace("\r\n", "\n").encode("utf-8"))
        atomic_write_json(
            meta_path,
            {
                "task_id": task.task_id,
                "agent_name": "gemini",
                "role": task.role,
                "phase": task.phase,
                "question_id": task.question_id,
                "packet_sha256": task.packet_sha256,
                "replication_id": task.replication_id,
                "created_utc": utc_now_iso(),
            },
        )
        return AgentResult(
            task_id=task.task_id,
            agent_name="gemini",
            family=verify_gemini_model_family(req_model),
            status=TaskStatus.AWAITING_HOST.value,
            output_text=None,
            exit_code=None,
            requested_model=req_model,
            reported_model=None,
            transport="host_bridge",
            context_kind="FRESH_SUBAGENT_DECLARED",
            file_reach="UNRESTRICTED_READ_POSSIBLE",
            error_detail=f"Packet emitted to {pkt_path.name}; awaiting host submit + resume.",
            attempts=0,
        )

    def run_task(self, task: AgentTask) -> AgentResult:
        transport = self._transport_mode()
        req_model = str(self.settings.get("model", "")).strip() or None
        fam = verify_gemini_model_family(req_model)

        ok, gate_status, gate_note = self._check_consent_gate(task)
        if not ok:
            return AgentResult(
                task_id=task.task_id,
                agent_name="gemini",
                family=fam,
                status=gate_status,
                output_text=None,
                exit_code=None,
                requested_model=req_model,
                reported_model=None,
                transport=transport,
                context_kind="FRESH_SUBAGENT_DECLARED" if transport == "host_bridge" else "FRESH_PROCESS",
                file_reach="UNRESTRICTED_READ_POSSIBLE",
                error_detail=gate_note,
                attempts=0,
            )

        if transport == "host_bridge":
            return self._run_host_bridge(task)

        if self.workspace_root is not None:
            _, _, resp_path = self._host_bridge_paths(task.task_id)
            if resp_path.exists():
                return self._run_host_bridge(task)

        base_cmd = self._resolve_cmd()
        if base_cmd is None:
            return AgentResult(
                task_id=task.task_id,
                agent_name="gemini",
                family=fam,
                status=Availability.NOT_INSTALLED.value,
                output_text=None,
                exit_code=None,
                requested_model=req_model,
                reported_model=None,
                transport="agy",
                context_kind="FRESH_PROCESS",
                file_reach="UNRESTRICTED_READ_POSSIBLE",
                error_detail="agy CLI executable not found.",
                attempts=0,
            )

        child_env, key_stripped = build_scrubbed_child_env(
            "gemini",
            allow_env_api_key=(self.settings.get("allow_env_api_key") is True),
        )
        try:
            exec_dir, owns_exec_dir = self._prepare_safe_exec_dir(task)
        except OrchestrationError as exc:
            return AgentResult(
                task_id=task.task_id,
                agent_name="gemini",
                family=fam,
                status=Availability.FAILED_UNCLASSIFIED.value,
                output_text=None,
                exit_code=None,
                requested_model=req_model,
                reported_model=None,
                transport="agy",
                context_kind="FRESH_PROCESS",
                file_reach="UNRESTRICTED_READ_POSSIBLE",
                error_detail=str(exc),
                attempts=0,
            )

        backoff_s = float(self.settings.get("retry_backoff_s", 1.0))

        try:
            attempt = 0
            total_elapsed = 0.0
            while True:
                attempt += 1
                argv = self.build_argv(base_cmd, exec_dir, task.timeout_s, req_model)
                self.last_argv = list(argv)
                self.subprocess_call_count += 1
                rc, out_b, err_b, timed_out, elapsed = run_process_with_tree_kill(
                    argv,
                    cwd=exec_dir,
                    env=child_env,
                    timeout_s=task.timeout_s + 15,
                    stdin_bytes=None,
                )
                total_elapsed = round(total_elapsed + elapsed, 4)
                out_path, err_path, out_sha, err_sha = self._archive_raw_logs(
                    task, out_b, err_b, attempt=attempt
                )
                stdout_text = out_b.decode("utf-8", errors="replace")
                stderr_text = err_b.decode("utf-8", errors="replace")
                launch_err = _detect_launch_error_kind(rc, stderr_text)

                parsed = _try_parse_json_object(stdout_text)
                usage: dict[str, Any] = {}
                envelope_status = ""
                is_error = False
                classifier_err_text = ""
                envelope_err_detail = ""
                response_text: str | None = None
                reported_model: str | None = None

                if isinstance(parsed, dict):
                    if isinstance(parsed.get("usage"), dict):
                        usage = dict(parsed["usage"])
                    if parsed.get("model"):
                        reported_model = str(parsed["model"])
                    envelope_status = str(parsed.get("status") or "")
                    has_err_field = parsed.get("error") is not None and parsed.get("error") != ""
                    # B-P1-04: Require exact status == 'SUCCESS' and reject contradictory error fields
                    is_error = (
                        bool(parsed.get("is_error", False))
                        or has_err_field
                        or (envelope_status != "SUCCESS")
                    )
                    if is_error:
                        explicit_err = str(parsed.get("error") or "").strip()
                        classifier_err_text = explicit_err or (envelope_status if envelope_status else "missing_success_status")
                        envelope_err_detail = explicit_err or envelope_status or "agy_missing_success_status"
                    elif isinstance(parsed.get("response"), str) and parsed["response"].strip():
                        response_text = parsed["response"]
                    else:
                        is_error = True
                        classifier_err_text = "missing_response_field"
                        envelope_err_detail = "agy JSON envelope missing non-empty string 'response' field."
                elif not timed_out and launch_err is None:
                    is_error = True
                    # B-P1-03: Never pass malformed stdout prose into transport classifier!
                    classifier_err_text = (
                        _extract_verified_cli_banner(stdout_text, exit_code=rc) or "malformed_json_stdout"
                    )
                    non_json_hint = stdout_text.strip()[:240]
                    envelope_err_detail = (
                        f"agy CLI did not emit a valid JSON object envelope: {non_json_hint}"
                        if non_json_hint
                        else "Empty output on agy CLI stdout."
                    )

                # B-P1-07: Require explicit requested --model confirmation (and non-contradicting reported_model)
                req_fam = verify_gemini_model_family(req_model)
                if req_fam == "gemini" and reported_model is not None:
                    resolved_family = verify_gemini_model_family(reported_model)
                else:
                    resolved_family = req_fam

                if not timed_out and rc == 0 and launch_err is None and not is_error and response_text is not None:
                    return AgentResult(
                        task_id=task.task_id,
                        agent_name="gemini",
                        family=resolved_family,
                        status="COMPLETED",
                        output_text=response_text,
                        exit_code=0,
                        requested_model=req_model,
                        reported_model=reported_model,
                        transport="agy",
                        context_kind="FRESH_PROCESS",
                        file_reach="UNRESTRICTED_READ_POSSIBLE",
                        raw_stdout_path=out_path,
                        raw_stderr_path=err_path,
                        raw_stdout_sha256=out_sha,
                        raw_stderr_sha256=err_sha,
                        duration_s=total_elapsed,
                        usage=usage,
                        attempts=attempt,
                    )

                err_status = classify_transport_error(
                    exit_code=rc,
                    timed_out=timed_out,
                    stderr_text=stderr_text,
                    envelope_error_text=classifier_err_text,
                    is_agy=True,
                    launch_error_kind=launch_err,
                )
                if err_status == Availability.RATE_LIMITED_TRANSIENT.value and attempt == 1:
                    if backoff_s > 0:
                        time.sleep(min(backoff_s, 5.0))
                    post_wait_elapsed = total_elapsed + (min(backoff_s, 5.0) if backoff_s > 0 else 0.0)
                    if self._can_retry_transient(task, first_attempt_elapsed_s=post_wait_elapsed):
                        try:
                            exec_dir, owns_exec_dir = self._reset_exec_dir_for_retry(exec_dir, owns_exec_dir, task)
                            continue
                        except OrchestrationError:
                            pass

                detail = (stderr_text.strip() or envelope_err_detail or f"exit_code={rc}")[:500]
                detail = self._format_stripped_key_hint(err_status, detail, key_stripped)
                return AgentResult(
                    task_id=task.task_id,
                    agent_name="gemini",
                    family=resolved_family,
                    status=err_status,
                    output_text=None,
                    exit_code=rc,
                    requested_model=req_model,
                    reported_model=reported_model,
                    transport="agy",
                    context_kind="FRESH_PROCESS",
                    file_reach="UNRESTRICTED_READ_POSSIBLE",
                    raw_stdout_path=out_path,
                    raw_stderr_path=err_path,
                    raw_stdout_sha256=out_sha,
                    raw_stderr_sha256=err_sha,
                    duration_s=total_elapsed,
                    usage=usage,
                    error_detail=detail,
                    attempts=attempt,
                )
        finally:
            if owns_exec_dir:
                shutil.rmtree(exec_dir, ignore_errors=True)


class AgoraAdapter:
    """Loopback health probe and metadata-only outbox bridge for AGORA (D16, B-P2-01)."""

    def __init__(
        self,
        config: dict[str, Any] | None = None,
        workspace_root: Path | None = None,
    ) -> None:
        self.workspace_root = Path(workspace_root) if workspace_root is not None else None
        self.update_config(config or {}, workspace_root)

    def update_config(self, config: dict[str, Any], workspace_root: Path | None = None) -> None:
        self.config = config
        if workspace_root is not None:
            self.workspace_root = Path(workspace_root)
        agora_cfg = config.get("agora", {})
        if not isinstance(agora_cfg, dict):
            agora_cfg = {}
        agora_errs: list[str] = []
        self.enabled = (
            _strict_cfg_bool(agora_cfg.get("enabled"), default=False, errors=agora_errs, label="agora.enabled", allow_none=False)
            if "enabled" in agora_cfg
            else False
        )
        self.health_url = str(agora_cfg.get("health_url", "http://127.0.0.1:8766/health"))
        self.timeout_s = float(agora_cfg.get("timeout_s", 1.5))
        self.per_account_limit = int(agora_cfg.get("per_account_limit", 6))
        self.total_limit = int(agora_cfg.get("total_limit", 12))
        self.acct_load = int(agora_cfg.get("account_load", 0))
        self.total_load = int(agora_cfg.get("total_load", 0))

    def compute_available_slots(
        self,
        acct_load: int | None = None,
        total_load: int | None = None,
    ) -> int:
        """Compute non-negative available worker slots; returns 0 at capacity (never max(1, ...))."""
        a_used = self.acct_load if acct_load is None else int(acct_load)
        t_used = self.total_load if total_load is None else int(total_load)
        return max(0, min(self.per_account_limit - a_used, self.total_limit - t_used))

    def probe(self) -> dict[str, Any]:
        if not self.enabled:
            return {
                "availability": Availability.DISABLED_BY_USER.value,
                "transport": "loopback_health_and_outbox",
                "executable_found": False,
                "requested_model": None,
                "verified_family": "NONE",
                "consent_tier": ConsentTier.NONE.value,
                "circuit_open": False,
                "voice_count": 0,
                "available_slots": self.compute_available_slots(),
                "notes": "AGORA sync off by default (D16).",
            }
        note_err = ""
        try:
            healthy = check_agora_health(url=self.health_url, timeout_s=self.timeout_s)
        except ValueError as exc:
            healthy = False
            note_err = f"Invalid AGORA loopback health endpoint rejected: {exc}"
        return {
            "availability": Availability.AVAILABLE.value if healthy else Availability.FAILED_UNCLASSIFIED.value,
            "transport": "loopback_health_and_outbox",
            "executable_found": healthy,
            "requested_model": None,
            "verified_family": "NONE",
            "consent_tier": ConsentTier.NONE.value,
            "circuit_open": not healthy,
            "voice_count": 0,
            "available_slots": self.compute_available_slots(),
            "notes": "127.0.0.1:8766/health OK" if healthy else (note_err or "127.0.0.1:8766/health unreachable"),
        }

    def emit_metadata_notice(
        self,
        *,
        project_id: str,
        phase: str,
        event_kind: str,
        decision_id: str | None = None,
    ) -> Path | None:
        """Write minimal metadata-only notice to _internal/agora_outbox/ (zero data or hypotheses)."""
        if not self.enabled or self.workspace_root is None:
            return None
        outbox = self.workspace_root / "_internal" / "agora_outbox"
        outbox.mkdir(parents=True, exist_ok=True)
        stamp = int(time.time() * 1000)
        notice_path = outbox / f"notice_{stamp}_{event_kind.lower()}.json"
        payload = {
            "project_id": str(project_id),
            "phase": str(phase),
            "event_kind": str(event_kind),
            "decision_id": decision_id,
            "created_utc": utc_now_iso(),
        }
        atomic_write_json(notice_path, payload)
        return notice_path


class SingleAgentFallback:
    """Sequential role-separated single-family fallback counting strictly as <= 1 verified voice (D18, B-P1-07)."""

    def __init__(self, backing_adapter: _BaseCliAdapter) -> None:
        self.backing_adapter = backing_adapter

    @property
    def voice_count(self) -> int:
        return 1 if self.family in {"gemini", "claude", "codex"} else 0

    @property
    def family(self) -> str:
        probe_info = self.backing_adapter.probe()
        return str(probe_info.get("verified_family", "UNVERIFIED"))

    def run_role_task(self, task: AgentTask) -> AgentResult:
        res = self.backing_adapter.run_task(task)
        return AgentResult(
            task_id=res.task_id,
            agent_name=res.agent_name,
            family=res.family,
            status=res.status,
            output_text=res.output_text,
            exit_code=res.exit_code,
            requested_model=res.requested_model,
            reported_model=res.reported_model,
            transport=res.transport,
            context_kind=res.context_kind,
            file_reach=res.file_reach,
            raw_stdout_path=res.raw_stdout_path,
            raw_stderr_path=res.raw_stderr_path,
            raw_stdout_sha256=res.raw_stdout_sha256,
            raw_stderr_sha256=res.raw_stderr_sha256,
            duration_s=res.duration_s,
            cost_usd=res.cost_usd,
            usage=dict(res.usage),
            error_detail=res.error_detail,
            attempts=res.attempts,
        )


class AdapterRegistry:
    """Central registry managing Gemini, Claude, Codex, AGORA, circuit breakers, and voice counts."""

    DISCOVERY_PROVIDERS: tuple[str, ...] = ("gemini", "claude", "codex")

    def __init__(
        self,
        config: dict[str, Any] | None = None,
        workspace_root: Path | None = None,
    ) -> None:
        self.workspace_root = Path(workspace_root) if workspace_root is not None else None
        self.config: dict[str, Any] = dict(config or {})
        self.gemini = GeminiAdapter(self.config, self.workspace_root)
        self.claude = ClaudeAdapter(self.config, self.workspace_root)
        self.codex = CodexAdapter(self.config, self.workspace_root)
        self.agora = AgoraAdapter(self.config, self.workspace_root)
        self._adapters: dict[str, _BaseCliAdapter] = {
            "gemini": self.gemini,
            "claude": self.claude,
            "codex": self.codex,
        }
        self._circuit_breakers: dict[str, str] = {}
        self._last_probe: dict[str, dict[str, Any]] = {}

    def get_adapter(self, name: str) -> _BaseCliAdapter:
        key = name.strip().lower()
        if key not in self._adapters:
            raise KeyError(f"Unknown discovery adapter '{name}'.")
        return self._adapters[key]

    def available_concurrency_slots(self, max_concurrent: int = 3) -> int:
        """Return currently available dispatch slots honoring AGORA load caps when enabled (A-P2-24)."""
        cap = max(0, int(max_concurrent))
        if self.agora.enabled:
            return min(cap, self.agora.compute_available_slots())
        return cap

    def _recompute_probe_voices(self, report: dict[str, dict[str, Any]]) -> None:
        seen_verified_families: set[str] = set()
        for name in self.DISCOVERY_PROVIDERS:
            info = report.get(name)
            if not isinstance(info, dict):
                continue
            fam = str(info.get("verified_family", "UNVERIFIED"))
            if (
                info.get("availability") == Availability.AVAILABLE.value
                and not info.get("circuit_open")
                and fam in {"gemini", "claude", "codex"}
            ):
                if fam in seen_verified_families:
                    info["voice_count"] = 0
                else:
                    seen_verified_families.add(fam)
                    info["voice_count"] = 1
            else:
                info["voice_count"] = 0

    def probe_all(self, config: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
        """Run non-billable availability, consent, and family verification probe across all adapters."""
        if config is not None:
            self.config = dict(config)
            for adapter in self._adapters.values():
                adapter.update_config(self.config, self.workspace_root)
            self.agora.update_config(self.config, self.workspace_root)

        report: dict[str, dict[str, Any]] = {}
        for name in self.DISCOVERY_PROVIDERS:
            info = self._adapters[name].probe()
            tripped = self._circuit_breakers.get(name)
            if tripped:
                info["availability"] = tripped
                info["circuit_open"] = True
                info["voice_count"] = 0
            report[name] = info

        self._recompute_probe_voices(report)
        report["agora"] = self.agora.probe()
        self._last_probe = report
        return report

    def get_voice_count(self) -> int:
        """Return count of distinct verified model families currently AVAILABLE (D18, B-P1-07)."""
        probe_map = self._last_probe or self.probe_all()
        families: set[str] = set()
        for name in self.DISCOVERY_PROVIDERS:
            info = probe_map.get(name, {})
            if info.get("availability") == Availability.AVAILABLE.value and not info.get("circuit_open"):
                fam = str(info.get("verified_family", "UNVERIFIED"))
                if fam in {"gemini", "claude", "codex"}:
                    families.add(fam)
        return len(families)

    def get_active_discovery_agents(self) -> list[str]:
        """Return AVAILABLE discovery agents ordered with host_bridge first (freeze_order=1, D13)."""
        probe_map = self._last_probe or self.probe_all()
        active = [
            name
            for name in self.DISCOVERY_PROVIDERS
            if probe_map.get(name, {}).get("availability") == Availability.AVAILABLE.value
            and not probe_map.get(name, {}).get("circuit_open")
        ]
        active.sort(key=lambda n: 0 if probe_map.get(n, {}).get("transport") == "host_bridge" else 1)
        return active

    def get_single_agent_fallback(self) -> SingleAgentFallback | None:
        active = self.get_active_discovery_agents()
        if len(active) == 1:
            return SingleAgentFallback(self._adapters[active[0]])
        return None

    def run_task(self, agent_name: str, task: AgentTask) -> AgentResult:
        """Execute an isolated task on the requested provider respecting circuit breakers and AGORA slots."""
        if self.agora.enabled and self.agora.compute_available_slots() <= 0:
            return AgentResult(
                task_id=task.task_id,
                agent_name=agent_name.strip().lower(),
                family="UNVERIFIED",
                status=Availability.RATE_LIMITED_TRANSIENT.value,
                output_text=None,
                exit_code=None,
                requested_model=None,
                reported_model=None,
                transport="agora_capacity_deferred",
                context_kind="FRESH_PROCESS",
                file_reach="NONE",
                error_detail="AGORA concurrency slots at capacity (0 available); task deferred (D16).",
                attempts=0,
            )

        key = agent_name.strip().lower()
        if key == "single_agent_fallback":
            fb = self.get_single_agent_fallback()
            if fb is None:
                active = self.get_active_discovery_agents()
                if not active:
                    return AgentResult(
                        task_id=task.task_id,
                        agent_name=agent_name,
                        family="UNVERIFIED",
                        status=Availability.NOT_AUTHORIZED.value,
                        output_text=None,
                        exit_code=None,
                        requested_model=None,
                        reported_model=None,
                        transport="none",
                        context_kind="FRESH_PROCESS",
                        file_reach="NONE",
                        error_detail="No active discovery agent available for SingleAgentFallback.",
                        attempts=0,
                    )
                fb = SingleAgentFallback(self._adapters[active[0]])
            result = fb.run_role_task(task)
            key = result.agent_name
        else:
            adapter = self.get_adapter(key)
            if key in self._circuit_breakers:
                tripped_status = self._circuit_breakers[key]
                return AgentResult(
                    task_id=task.task_id,
                    agent_name=key,
                    family=adapter.default_family,
                    status=tripped_status,
                    output_text=None,
                    exit_code=None,
                    requested_model=str(adapter.settings.get("model", "")) or None,
                    reported_model=None,
                    transport="cli",
                    context_kind="FRESH_PROCESS",
                    file_reach="NONE",
                    error_detail=f"Circuit breaker open ({tripped_status}); skipped with 0 subprocess calls.",
                    attempts=0,
                )
            result = adapter.run_task(task)

        # B-P1-07: Reconcile cached probe family & voice counts with actual verified runtime family
        if key in self._last_probe and result.status in {"COMPLETED", TaskStatus.AWAITING_HOST.value}:
            if result.status == "COMPLETED":
                self._last_probe[key]["verified_family"] = result.family
                self._recompute_probe_voices(self._last_probe)

        if result.status in {Availability.QUOTA_EXHAUSTED.value, Availability.AUTH_REQUIRED.value}:
            self._circuit_breakers[key] = result.status
            if key in self._last_probe:
                self._last_probe[key]["availability"] = result.status
                self._last_probe[key]["circuit_open"] = True
                self._recompute_probe_voices(self._last_probe)

        return result

    def submit_host_response(
        self,
        *,
        task_id: str,
        output_text: str,
        reported_model: str,
        context_kind: str = "FRESH_SUBAGENT_DECLARED",
        packet_sha256: str | None = None,
        replication_id: str | None = None,
        require_pending_packet: bool = False,
    ) -> Path:
        """Persist an external host-session packet reply bound to packet_sha256 (D13, A-P0-3, A-P1-5)."""
        if self.workspace_root is None:
            raise ValueError("workspace_root is required to submit a host response.")
        if not isinstance(output_text, str) or not output_text.strip():
            raise ValueError("Host response output_text must be a non-empty string.")

        pkt_dir = self.workspace_root / "_internal" / "host_bridge" / "packets"
        resp_dir = self.workspace_root / "_internal" / "host_bridge" / "responses"
        pkt_dir.mkdir(parents=True, exist_ok=True)
        resp_dir.mkdir(parents=True, exist_ok=True)
        pkt_base = _validate_safe_host_task_id(task_id, pkt_dir)
        resp_base = _validate_safe_host_task_id(task_id, resp_dir)
        clean_tid = str(task_id).strip()
        meta_path = pkt_base / f"{clean_tid}.meta.json"
        bound_sha = packet_sha256
        bound_rep = replication_id
        matched_pending_meta = False

        if meta_path.is_file():
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
                if not isinstance(meta, dict):
                    raise ValueError(f"Malformed pending host-bridge metadata for task_id '{clean_tid}'.")
                meta_sha = meta.get("packet_sha256")
                meta_rep = meta.get("replication_id")
                if packet_sha256 and meta_sha and packet_sha256 != meta_sha:
                    raise ValueError(
                        f"Submitted packet_sha256 ({packet_sha256}) mismatches pending packet ({meta_sha})."
                    )
                if replication_id and meta_rep and replication_id != meta_rep:
                    raise ValueError(
                        f"Submitted replication_id ({replication_id}) mismatches pending packet ({meta_rep})."
                    )
                bound_sha = bound_sha or meta_sha
                bound_rep = bound_rep or meta_rep
                matched_pending_meta = True
            except json.JSONDecodeError as exc:
                if require_pending_packet:
                    raise ValueError(
                        f"Pending host-bridge metadata for task_id '{clean_tid}' is malformed JSON."
                    ) from exc
        elif require_pending_packet:
            raise ValueError(f"No pending host-bridge packet metadata found for task_id '{clean_tid}'.")

        resp_path = resp_base / f"{clean_tid}.json"
        was_outstanding = matched_pending_meta
        if was_outstanding and resp_path.is_file():
            try:
                prev_r = json.loads(resp_path.read_text(encoding="utf-8"))
                if (
                    isinstance(prev_r, dict)
                    and str(prev_r.get("output_text") or "").strip()
                    and (not bound_sha or prev_r.get("packet_sha256") == bound_sha)
                    and (not bound_rep or prev_r.get("replication_id") == bound_rep)
                ):
                    was_outstanding = False
            except (OSError, json.JSONDecodeError):
                pass
        verified_fam = verify_gemini_model_family(reported_model)
        payload = {
            "task_id": task_id,
            "output_text": output_text,
            "reported_model": reported_model,
            "verified_family": verified_fam,
            "context_kind": context_kind,
            "packet_sha256": bound_sha,
            "replication_id": bound_rep,
            "submitted_utc": utc_now_iso(),
        }
        atomic_write_json(resp_path, payload)
        if was_outstanding and "gemini" in self._last_probe:
            self._last_probe["gemini"]["verified_family"] = verified_fam
            self._recompute_probe_voices(self._last_probe)
        return resp_path

    def list_pending_host_packets(self) -> list[dict[str, Any]]:
        """Return metadata for host-bridge packets that do not yet have a matching submitted response."""
        if self.workspace_root is None:
            return []
        pkt_dir = self.workspace_root / "_internal" / "host_bridge" / "packets"
        resp_dir = self.workspace_root / "_internal" / "host_bridge" / "responses"
        if not pkt_dir.exists():
            return []
        pending: list[dict[str, Any]] = []
        for meta_file in sorted(pkt_dir.glob("*.meta.json")):
            try:
                meta = json.loads(meta_file.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                continue
            tid = str(meta.get("task_id", ""))
            if not tid:
                continue
            resp_file = resp_dir / f"{tid}.json"
            if resp_file.is_file():
                try:
                    r_obj = json.loads(resp_file.read_text(encoding="utf-8"))
                    r_sha = r_obj.get("packet_sha256")
                    m_sha = meta.get("packet_sha256")
                    r_rep = r_obj.get("replication_id")
                    m_rep = meta.get("replication_id")
                    sha_ok = (not m_sha) or (bool(r_sha) and r_sha == m_sha)
                    rep_ok = (not m_rep) or (bool(r_rep) and r_rep == m_rep)
                    if sha_ok and rep_ok and str(r_obj.get("output_text", "")).strip():
                        continue
                except json.JSONDecodeError:
                    pass
            meta["packet_relpath"] = (
                (pkt_dir / f"{tid}.md").resolve().relative_to(self.workspace_root.resolve()).as_posix()
            )
            pending.append(meta)
        return pending


def _try_parse_json_object(raw_stdout: str) -> dict[str, Any] | None:
    stripped = raw_stdout.strip()
    if not stripped:
        return None
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, dict):
            return parsed
    except json.JSONDecodeError:
        pass
    for line in reversed(stripped.splitlines()):
        cand = line.strip()
        if cand.startswith("{") and cand.endswith("}"):
            try:
                parsed = json.loads(cand)
                if isinstance(parsed, dict):
                    return parsed
            except json.JSONDecodeError:
                continue
    return None


def _is_transient_codex_stream_notice(evt: dict[str, Any], msg: str) -> bool:
    # B-P1-02: Explicit negative recovery flags or nested error nonrecoverable flags strictly override text heuristics!
    if evt.get("recoverable") is False or evt.get("transient") is False:
        return False
    nested_err = evt.get("error") if isinstance(evt.get("error"), dict) else None
    if nested_err is not None and (nested_err.get("recoverable") is False or nested_err.get("transient") is False):
        return False
    code_low = str(evt.get("code") or (nested_err or {}).get("code") or "").strip().lower()
    if code_low in {
        "fatal",
        "unrecoverable",
        "auth_error",
        "authentication_error",
        "permission_error",
        "quota_exceeded",
        "insufficient_quota",
        "invalid_request",
        "session_closed",
    }:
        return False
    if evt.get("recoverable") is True or evt.get("transient") is True:
        return True
    if code_low in {"reconnecting", "stream_reconnecting", "transient_retry"}:
        return True
    low = msg.strip().lower()
    if not low or re.search(
        r"\b(?:not\s+retrying|no\s+retry|permanently|fatal|unrecoverable|failed|closed|aborted|terminated)\b",
        low,
    ):
        return False
    return bool(re.match(r"^(?:reconnecting\b|stream\s+disconnected[,;:\s]+retrying\b)", low))


def _parse_codex_jsonl(
    raw_stdout: str,
) -> tuple[str | None, dict[str, Any], list[str], str | None]:
    """Parse Codex --json event stream enforcing turn completion, nested errors, and item.completed agent_message-only fallback (B-P1-01/02)."""
    reported_model: str | None = None
    usage: dict[str, Any] = {}
    terminal_errors: list[str] = []
    unrecovered_errors: list[str] = []
    last_agent_message: str | None = None
    turn_completed = False
    saw_json_event = False

    # Split strictly on physical LF boundaries so Unicode U+2028/U+2029 inside JSON strings stay intact
    for raw_line in raw_stdout.split("\n"):
        cand = raw_line.rstrip("\r").strip()
        if not cand:
            continue
        if not (cand.startswith("{") and cand.endswith("}")):
            terminal_errors.append("malformed_codex_jsonl_line")
            continue
        try:
            evt = json.loads(cand)
        except json.JSONDecodeError:
            terminal_errors.append("malformed_codex_jsonl_line")
            continue
        if not isinstance(evt, dict):
            terminal_errors.append("malformed_codex_jsonl_line")
            continue

        saw_json_event = True
        if evt.get("model") and not reported_model:
            reported_model = str(evt["model"])
        if isinstance(evt.get("usage"), dict):
            usage = dict(evt["usage"])

        etype = str(evt.get("type", "")).strip().lower()
        nested_item = evt.get("item") if isinstance(evt.get("item"), dict) else None
        item_type = str(nested_item.get("type", "")).strip().lower() if nested_item is not None else ""

        if etype in {"turn.started", "thread.started"}:
            turn_completed = False
            last_agent_message = None
            continue

        if etype in {"turn.failed", "response.failed"}:
            msg = evt.get("message") or evt.get("error")
            if isinstance(msg, dict):
                msg = msg.get("message") or json.dumps(msg, ensure_ascii=False)
            terminal_errors.append(str(msg or "codex_turn_failed"))
            continue

        if etype == "error" or evt.get("is_error") is True:
            msg = evt.get("message") or evt.get("error")
            if isinstance(msg, dict):
                msg = msg.get("message") or json.dumps(msg, ensure_ascii=False)
            err_s = str(msg or "codex_error_event")
            if not turn_completed and _is_transient_codex_stream_notice(evt, err_s):
                unrecovered_errors.append(err_s)
            else:
                terminal_errors.append(err_s)
            continue

        if nested_item is not None and (item_type == "error" or nested_item.get("is_error") is True):
            imsg = nested_item.get("message") or nested_item.get("error") or nested_item.get("text")
            if isinstance(imsg, dict):
                imsg = imsg.get("message") or json.dumps(imsg, ensure_ascii=False)
            ierr_s = str(imsg or "codex_item_error")
            if not turn_completed and _is_transient_codex_stream_notice(nested_item, ierr_s):
                unrecovered_errors.append(ierr_s)
            else:
                terminal_errors.append(ierr_s)
            continue

        # B-P1-01 & B-P1-02: Accept fallback answer text ONLY from item.completed agent_message BEFORE turn.completed!
        if nested_item is not None and item_type == "agent_message":
            if turn_completed:
                terminal_errors.append("unexpected_codex_agent_message_after_turn_completed")
                continue
            item_status = str(nested_item.get("status") or "").strip().lower()
            if etype == "item.completed" and item_status in {"", "completed"}:
                itxt = nested_item.get("text")
                if isinstance(itxt, str) and itxt.strip():
                    last_agent_message = itxt
                    unrecovered_errors.clear()
        elif etype == "agent_message":
            # Reject unsupported standalone agent_message events lacking an item.completed envelope (B-P1-01)
            terminal_errors.append("unsupported_standalone_codex_agent_message")
            continue

        if etype in {"turn.completed", "response.completed"}:
            turn_completed = True

    if not saw_json_event:
        terminal_errors.append("malformed_codex_jsonl_line" if raw_stdout.strip() else "missing_codex_turn_completed")
    elif not turn_completed and not terminal_errors and not unrecovered_errors:
        terminal_errors.append("missing_codex_turn_completed")

    all_errors = terminal_errors + unrecovered_errors
    return reported_model, usage, all_errors, last_agent_message
