"""Verified CLI and host-bridge adapters for Gemini, Claude, Codex, and AGORA.

Implements D06 through D18 and empirical runtime contracts P1 through P9 using
only the Python 3.10+ standard library.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

from .http_transport import check_agora_health
from .models import (
    AgentResult,
    AgentTask,
    Availability,
    ConsentTier,
    IsolationGrade,
    TaskStatus,
    sha256_bytes,
    utc_now_iso,
)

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

_SAFE_CMD_PATH_RE = re.compile(r"^[A-Za-z0-9_./:\\-]+$")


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
    """Classify transport/CLI errors without ever scanning scientific prose output (D14)."""
    if launch_error_kind == "NOT_INSTALLED":
        return Availability.NOT_INSTALLED.value
    if launch_error_kind:
        return Availability.FAILED_UNCLASSIFIED.value

    if timed_out:
        return Availability.TIMEOUT.value
    if is_agy and (exit_code == 3 or ("AGY_ERROR" in stderr_text and _TIMEOUT_STDERR_RE.search(stderr_text))):
        return Availability.TIMEOUT.value
    if _TIMEOUT_STDERR_RE.search(envelope_error_text):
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


def _kill_process_tree(proc: subprocess.Popen[bytes]) -> None:
    """Terminate child and grandchild process tree cleanly on timeout (P9)."""
    if proc.poll() is not None:
        return
    pid = proc.pid
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/T", "/F", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
                check=False,
            )
        except Exception:  # noqa: BLE001
            try:
                proc.kill()
            except OSError:
                pass
    else:
        try:
            os.killpg(pid, signal.SIGKILL)
        except Exception:  # noqa: BLE001
            try:
                proc.kill()
            except OSError:
                pass


def run_process_with_tree_kill(
    argv: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    timeout_s: int,
    stdin_bytes: bytes | None = None,
) -> tuple[int | None, bytes, bytes, bool, float]:
    """Execute CLI via Popen capturing raw bytes, handling launch OSError, and killing tree on timeout."""
    t0 = time.monotonic()
    popen_kwargs: dict[str, Any] = {
        "cwd": str(cwd),
        "env": env,
        "stdin": subprocess.PIPE if stdin_bytes is not None else subprocess.DEVNULL,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
    }
    if os.name != "nt":
        popen_kwargs["start_new_session"] = True

    try:
        proc = subprocess.Popen(argv, **popen_kwargs)
    except FileNotFoundError as exc:
        elapsed = round(max(0.0, time.monotonic() - t0), 4)
        tag = "LAUNCH_NOT_INSTALLED" if cwd.is_dir() else "LAUNCH_OS_ERROR"
        return None, b"", f"{tag}: {exc}".encode("utf-8", errors="replace"), False, elapsed
    except OSError as exc:
        elapsed = round(max(0.0, time.monotonic() - t0), 4)
        return None, b"", f"LAUNCH_OS_ERROR: {type(exc).__name__}: {exc}".encode("utf-8", errors="replace"), False, elapsed

    timed_out = False
    try:
        out_b, err_b = proc.communicate(input=stdin_bytes, timeout=max(1.0, float(timeout_s)))
    except subprocess.TimeoutExpired:
        timed_out = True
        _kill_process_tree(proc)
        try:
            out_b, err_b = proc.communicate(timeout=5.0)
        except Exception:  # noqa: BLE001
            out_b = b""
            err_b = b""
    elapsed = round(max(0.0, time.monotonic() - t0), 4)
    return proc.returncode, out_b or b"", err_b or b"", timed_out, elapsed


def _extract_provider_settings(provider: str, config: dict[str, Any] | None) -> dict[str, Any]:
    cfg = config or {}
    prov_map = cfg.get("providers", {})
    p_cfg = dict(prov_map.get(provider, {})) if isinstance(prov_map, dict) else {}

    disabled_set = _parse_csv_or_set(cfg.get("disabled_providers"))
    if provider in disabled_set:
        p_cfg["enabled"] = False
    elif "enabled" not in p_cfg:
        p_cfg["enabled"] = True

    # A-P1-26: When allow_providers is present, treat it as authoritative and intersect with stored grants
    allow_raw = cfg.get("allow_providers", cfg.get("authorized_providers"))
    if allow_raw is not None:
        allow_set = _parse_csv_or_set(allow_raw)
        explicit_prov_auth = p_cfg.get("authorized", True)
        p_cfg["authorized"] = (provider in allow_set) and (explicit_prov_auth is not False)
    elif "authorized" not in p_cfg:
        p_cfg["authorized"] = bool(p_cfg.get("consent_tier", "NONE") != ConsentTier.NONE.value) and (
            "providers" in cfg or bool(cfg.get("default_authorize_all", False))
        )

    default_tier = str(
        cfg.get(
            "default_consent_tier",
            ConsentTier.BRIEF_AND_AGGREGATES.value if p_cfg.get("authorized") else ConsentTier.NONE.value,
        )
    )
    tiers_map = cfg.get("consent_tiers", {})
    if "consent_tier" not in p_cfg:
        if isinstance(tiers_map, dict) and provider in tiers_map:
            p_cfg["consent_tier"] = str(tiers_map[provider])
        elif p_cfg.get("authorized"):
            p_cfg["consent_tier"] = default_tier
        else:
            p_cfg["consent_tier"] = ConsentTier.NONE.value

    if not p_cfg.get("authorized"):
        p_cfg["consent_tier"] = ConsentTier.NONE.value

    custom_cmds = cfg.get("custom_commands", {})
    if "custom_command" not in p_cfg and isinstance(custom_cmds, dict) and provider in custom_cmds:
        p_cfg["custom_command"] = custom_cmds[provider]
    if "custom_command" not in p_cfg and "executable" in p_cfg:
        p_cfg["custom_command"] = p_cfg["executable"]

    allow_env_raw = cfg.get("allow_env_api_keys")
    if "allow_env_api_key" not in p_cfg:
        if isinstance(allow_env_raw, bool):
            p_cfg["allow_env_api_key"] = allow_env_raw
        elif isinstance(allow_env_raw, dict):
            p_cfg["allow_env_api_key"] = bool(allow_env_raw.get(provider, False))
        else:
            p_cfg["allow_env_api_key"] = provider in _parse_csv_or_set(allow_env_raw)

    if provider == "codex" and "quota_exhausted" not in p_cfg:
        if "codex_quota_exhausted" in cfg:
            p_cfg["quota_exhausted"] = bool(cfg["codex_quota_exhausted"])

    if provider == "gemini" and "transport" not in p_cfg:
        if cfg.get("host_bridge") is True or cfg.get("gemini_transport") == "host_bridge":
            p_cfg["transport"] = "host_bridge"
        else:
            p_cfg["transport"] = str(cfg.get("gemini_transport", "agy"))

    if "retry_backoff_s" not in p_cfg:
        p_cfg["retry_backoff_s"] = float(cfg.get("retry_backoff_s", 1.0))

    return p_cfg


def _select_primary_model_from_usage(model_usage: dict[str, Any]) -> str | None:
    """Pick the primary model from Claude modelUsage by highest token count / cost (A-P2-21)."""
    best_model: str | None = None
    best_score: tuple[int, float] = (-1, -1.0)
    for key, entry in model_usage.items():
        if isinstance(entry, dict):
            toks = int(entry.get("inputTokens") or 0) + int(entry.get("outputTokens") or 0)
            cost = float(entry.get("costUSD") or 0.0)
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

    def _check_consent_gate(self, task: AgentTask | None = None) -> tuple[bool, str, str | None]:
        if not self.settings.get("enabled", True):
            return False, Availability.DISABLED_BY_USER.value, "Provider disabled by configuration."
        tier = str(self.settings.get("consent_tier", ConsentTier.NONE.value))
        if not self.settings.get("authorized", False) or tier == ConsentTier.NONE.value:
            return False, Availability.NOT_AUTHORIZED.value, "Provider outbound consent not granted (D06)."

        if task is not None:
            req_tier = str(
                task.metadata.get("required_consent_tier", ConsentTier.BRIEF_AND_AGGREGATES.value)
            )
            if req_tier == ConsentTier.ROW_LEVEL.value and not task.metadata.get("decision_g_approved", False):
                return (
                    False,
                    Availability.NOT_AUTHORIZED.value,
                    "ROW_LEVEL outbound sharing requires explicit PI Decision G.",
                )
            if CONSENT_TIER_RANK.get(tier, 0) < CONSENT_TIER_RANK.get(req_tier, 2):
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
    ) -> tuple[str | None, str | None]:
        """Persist non-overwriting per-attempt raw logs and SHA-256 manifest (D08, A-P2-23)."""
        target_dir: Path | None = None
        if self.workspace_root is not None:
            target_dir = (
                self.workspace_root
                / "_internal"
                / "task_logs"
                / f"{task.task_id}_{self.provider_name}"
            )
        elif task.staging_dir is not None:
            target_dir = Path(task.staging_dir) / "_raw_logs"

        if target_dir is None:
            return None, None

        target_dir.mkdir(parents=True, exist_ok=True)
        existing_runs = len(list(target_dir.glob("run_*_stdout.raw")))
        seq = max(attempt, existing_runs + 1)
        out_file = target_dir / f"run_{seq:03d}_stdout.raw"
        err_file = target_dir / f"run_{seq:03d}_stderr.raw"
        while out_file.exists():
            seq += 1
            out_file = target_dir / f"run_{seq:03d}_stdout.raw"
            err_file = target_dir / f"run_{seq:03d}_stderr.raw"

        out_file.write_bytes(stdout_bytes)
        err_file.write_bytes(stderr_bytes)

        manifest_file = target_dir / "logs_sha256.json"
        records: list[dict[str, Any]] = []
        if manifest_file.is_file():
            try:
                loaded = json.loads(manifest_file.read_text(encoding="utf-8"))
                if isinstance(loaded, list):
                    records = loaded
            except json.JSONDecodeError:
                records = []
        records.append(
            {
                "seq": seq,
                "attempt": attempt,
                "task_id": task.task_id,
                "packet_sha256": task.packet_sha256,
                "stdout_file": out_file.name,
                "stdout_sha256": sha256_bytes(stdout_bytes),
                "stderr_file": err_file.name,
                "stderr_sha256": sha256_bytes(stderr_bytes),
                "recorded_utc": utc_now_iso(),
            }
        )
        manifest_file.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

        if self.workspace_root is not None:
            try:
                return (
                    out_file.relative_to(self.workspace_root).as_posix(),
                    err_file.relative_to(self.workspace_root).as_posix(),
                )
            except ValueError:
                pass
        return str(out_file), str(err_file)

    def _prepare_safe_exec_dir(self, task: AgentTask) -> tuple[Path, bool]:
        """Always execute CLIs in an external ASCII-safe eco_task_ temp directory (D09, A-P2-11)."""
        candidate = Path(task.staging_dir) if task.staging_dir else None
        is_outside_workspace = True
        if candidate is not None and self.workspace_root is not None:
            try:
                candidate.resolve().relative_to(self.workspace_root.resolve())
                is_outside_workspace = False
            except ValueError:
                is_outside_workspace = True

        if (
            candidate is not None
            and candidate.exists()
            and is_outside_workspace
            and candidate.name.startswith("eco_")
            and _SAFE_CMD_PATH_RE.match(str(candidate))
        ):
            (candidate / "packet.md").write_text(task.packet_text, encoding="utf-8")
            return candidate, False

        candidate_roots: list[Path | None] = []
        if os.name == "nt":
            sys_drive = os.environ.get("SystemDrive", "C:")
            candidate_roots.append(Path(f"{sys_drive}\\Temp"))
            pub = os.environ.get("PUBLIC")
            if pub:
                candidate_roots.append(Path(pub) / "Temp")
        else:
            candidate_roots.append(Path("/tmp"))
            candidate_roots.append(Path("/var/tmp"))
        candidate_roots.append(None)

        fresh: Path | None = None
        for root_opt in candidate_roots:
            if root_opt is not None:
                try:
                    root_opt.mkdir(parents=True, exist_ok=True)
                except OSError:
                    continue
                if not _SAFE_CMD_PATH_RE.match(str(root_opt)):
                    continue
            try:
                cand_dir = Path(tempfile.mkdtemp(prefix="eco_task_", dir=str(root_opt) if root_opt else None))
            except OSError:
                continue
            if _SAFE_CMD_PATH_RE.match(str(cand_dir)):
                fresh = cand_dir
                break
            if fresh is None:
                fresh = cand_dir

        if fresh is None:
            fresh = Path(tempfile.mkdtemp(prefix="eco_task_"))
        (fresh / "packet.md").write_text(task.packet_text, encoding="utf-8")
        return fresh, True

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
            )

        argv = self.build_argv(base_cmd, task, model)
        self.last_argv = list(argv)
        child_env, key_stripped = build_scrubbed_child_env(
            "claude",
            allow_env_api_key=bool(self.settings.get("allow_env_api_key", False)),
        )
        exec_dir, owns_exec_dir = self._prepare_safe_exec_dir(task)
        stdin_bytes = task.packet_text.encode("utf-8")
        backoff_s = float(self.settings.get("retry_backoff_s", 1.0))

        try:
            attempt = 0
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
                out_path, err_path = self._archive_raw_logs(task, out_b, err_b, attempt=attempt)
                stdout_text = out_b.decode("utf-8", errors="replace")
                stderr_text = err_b.decode("utf-8", errors="replace")
                launch_err = _detect_launch_error_kind(rc, stderr_text)

                parsed = _try_parse_json_object(stdout_text)
                is_error = False
                api_err_status: int | None = None
                envelope_err = ""
                cost_usd = 0.0
                usage: dict[str, Any] = {}
                reported_model: str | None = None
                result_text: str | None = None

                if isinstance(parsed, dict):
                    is_error = bool(parsed.get("is_error", False)) or ("error" in parsed and "result" not in parsed)
                    raw_api_status = parsed.get("api_error_status")
                    if isinstance(raw_api_status, int):
                        api_err_status = raw_api_status
                    cost_usd = float(parsed.get("total_cost_usd") or 0.0)
                    if isinstance(parsed.get("usage"), dict):
                        usage = dict(parsed["usage"])
                    model_usage = parsed.get("modelUsage")
                    if isinstance(model_usage, dict) and model_usage:
                        reported_model = _select_primary_model_from_usage(model_usage)
                    elif parsed.get("model"):
                        reported_model = str(parsed["model"])

                    if is_error:
                        envelope_err = str(
                            parsed.get("error")
                            or parsed.get("result")
                            or parsed.get("terminal_reason")
                            or "error_envelope"
                        )
                    elif isinstance(parsed.get("result"), str) and parsed["result"].strip():
                        result_text = parsed["result"]
                    else:
                        is_error = True
                        envelope_err = "Claude JSON envelope missing non-empty string 'result' field."
                elif not timed_out and launch_err is None:
                    is_error = True
                    non_json_hint = stdout_text.strip()[:240]
                    envelope_err = (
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
                        duration_s=elapsed,
                        cost_usd=cost_usd,
                        usage=usage,
                    )

                err_status = classify_transport_error(
                    exit_code=rc,
                    timed_out=timed_out,
                    stderr_text=stderr_text,
                    api_error_status=api_err_status,
                    envelope_error_text=envelope_err,
                    launch_error_kind=launch_err,
                )
                if err_status == Availability.RATE_LIMITED_TRANSIENT.value and attempt == 1:
                    if backoff_s > 0:
                        time.sleep(min(backoff_s, 5.0))
                    continue

                detail = (stderr_text.strip() or envelope_err.strip() or f"exit_code={rc}")[:500]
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
                    duration_s=elapsed,
                    cost_usd=cost_usd,
                    usage=usage,
                    error_detail=detail,
                )
        finally:
            if owns_exec_dir:
                shutil.rmtree(exec_dir, ignore_errors=True)


class CodexAdapter(_BaseCliAdapter):
    """Official OpenAI Codex CLI adapter with strict pre-flight quota guard (D11)."""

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
            )

        argv = self.build_argv(base_cmd, model)
        self.last_argv = list(argv)
        child_env, key_stripped = build_scrubbed_child_env(
            "codex",
            allow_env_api_key=bool(self.settings.get("allow_env_api_key", False)),
        )
        exec_dir, owns_exec_dir = self._prepare_safe_exec_dir(task)
        stdin_bytes = task.packet_text.encode("utf-8")
        backoff_s = float(self.settings.get("retry_backoff_s", 1.0))

        try:
            attempt = 0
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
                out_path, err_path = self._archive_raw_logs(task, out_b, err_b, attempt=attempt)
                stdout_text = out_b.decode("utf-8", errors="replace")
                stderr_text = err_b.decode("utf-8", errors="replace")
                launch_err = _detect_launch_error_kind(rc, stderr_text)

                reported_model, usage, jsonl_errors, fallback_msg = _parse_codex_jsonl(stdout_text)

                if not timed_out and rc == 0 and launch_err is None and not jsonl_errors:
                    output_text: str | None = None
                    if last_msg_file.exists():
                        cand_txt = last_msg_file.read_text(encoding="utf-8", errors="replace")
                        if cand_txt.strip():
                            output_text = cand_txt
                    elif fallback_msg is not None and fallback_msg.strip():
                        output_text = fallback_msg
                    elif stdout_text.strip() and not stdout_text.lstrip().startswith("{"):
                        output_text = stdout_text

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
                            duration_s=elapsed,
                            usage=usage,
                        )

                err_env = "\n".join(jsonl_errors) if jsonl_errors else "Empty or missing Codex output message."
                err_status = classify_transport_error(
                    exit_code=rc,
                    timed_out=timed_out,
                    stderr_text=stderr_text,
                    envelope_error_text=err_env if (rc != 0 or jsonl_errors) else "",
                    launch_error_kind=launch_err,
                )
                if err_status == Availability.RATE_LIMITED_TRANSIENT.value and attempt == 1:
                    if backoff_s > 0:
                        time.sleep(min(backoff_s, 5.0))
                    continue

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
                    duration_s=elapsed,
                    usage=usage,
                    error_detail=detail,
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
            fam = verify_gemini_model_family(req_model) if req_model else "gemini"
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
        return pkt_dir / f"{task_id}.md", pkt_dir / f"{task_id}.meta.json", resp_dir / f"{task_id}.json"

    def _run_host_bridge(self, task: AgentTask) -> AgentResult:
        req_model = str(self.settings.get("model", "")).strip() or None
        pkt_path, meta_path, resp_path = self._host_bridge_paths(task.task_id)

        if resp_path.exists():
            try:
                payload = json.loads(resp_path.read_text(encoding="utf-8"))
            except json.JSONDecodeError:
                payload = {}

            # A-P1-5: Require non-null matching packet_sha256 when task specifies packet_sha256; archive stale responses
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
                rep_model = str(payload.get("reported_model") or req_model or "").strip() or None
                fam = verify_gemini_model_family(rep_model)
                ctx_kind = str(payload.get("context_kind") or "FRESH_SUBAGENT_DECLARED")
                out_text = str(payload.get("output_text", ""))
                rel_resp = resp_path.relative_to(self.workspace_root).as_posix() if self.workspace_root else str(resp_path)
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
                    duration_s=0.0,
                )

        pkt_path.write_text(task.packet_text, encoding="utf-8")
        meta_path.write_text(
            json.dumps(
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
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        return AgentResult(
            task_id=task.task_id,
            agent_name="gemini",
            family=verify_gemini_model_family(req_model) if req_model else "gemini",
            status=TaskStatus.AWAITING_HOST.value,
            output_text=None,
            exit_code=None,
            requested_model=req_model,
            reported_model=None,
            transport="host_bridge",
            context_kind="FRESH_SUBAGENT_DECLARED",
            file_reach="UNRESTRICTED_READ_POSSIBLE",
            error_detail=f"Packet emitted to {pkt_path.name}; awaiting host submit + resume.",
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
            )

        child_env, key_stripped = build_scrubbed_child_env(
            "gemini",
            allow_env_api_key=bool(self.settings.get("allow_env_api_key", False)),
        )
        exec_dir, owns_exec_dir = self._prepare_safe_exec_dir(task)
        argv = self.build_argv(base_cmd, exec_dir, task.timeout_s, req_model)
        self.last_argv = list(argv)
        backoff_s = float(self.settings.get("retry_backoff_s", 1.0))

        try:
            attempt = 0
            while True:
                attempt += 1
                self.subprocess_call_count += 1
                rc, out_b, err_b, timed_out, elapsed = run_process_with_tree_kill(
                    argv,
                    cwd=exec_dir,
                    env=child_env,
                    timeout_s=task.timeout_s + 15,
                    stdin_bytes=None,
                )
                out_path, err_path = self._archive_raw_logs(task, out_b, err_b, attempt=attempt)
                stdout_text = out_b.decode("utf-8", errors="replace")
                stderr_text = err_b.decode("utf-8", errors="replace")
                launch_err = _detect_launch_error_kind(rc, stderr_text)

                parsed = _try_parse_json_object(stdout_text)
                usage: dict[str, Any] = {}
                envelope_status = ""
                is_error = False
                envelope_err = ""
                response_text: str | None = None
                reported_model: str | None = None

                if isinstance(parsed, dict):
                    if isinstance(parsed.get("usage"), dict):
                        usage = dict(parsed["usage"])
                    if parsed.get("model"):
                        reported_model = str(parsed["model"])
                    envelope_status = str(parsed.get("status", ""))
                    is_error = (
                        bool(parsed.get("is_error", False))
                        or ("error" in parsed and "response" not in parsed)
                        or (envelope_status not in {"", "SUCCESS"})
                    )
                    if is_error:
                        envelope_err = str(parsed.get("error") or envelope_status or "agy_error_envelope")
                    elif isinstance(parsed.get("response"), str) and parsed["response"].strip():
                        response_text = parsed["response"]
                    else:
                        is_error = True
                        envelope_err = "agy JSON envelope missing non-empty string 'response' field."
                elif not timed_out and launch_err is None:
                    is_error = True
                    non_json_hint = stdout_text.strip()[:240]
                    envelope_err = (
                        f"agy CLI did not emit a valid JSON object envelope: {non_json_hint}"
                        if non_json_hint
                        else "Empty output on agy CLI stdout."
                    )

                resolved_family = verify_gemini_model_family(reported_model or req_model)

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
                        duration_s=elapsed,
                        usage=usage,
                    )

                err_status = classify_transport_error(
                    exit_code=rc,
                    timed_out=timed_out,
                    stderr_text=stderr_text,
                    envelope_error_text=envelope_err,
                    is_agy=True,
                    launch_error_kind=launch_err,
                )
                if err_status == Availability.RATE_LIMITED_TRANSIENT.value and attempt == 1:
                    if backoff_s > 0:
                        time.sleep(min(backoff_s, 5.0))
                    continue

                detail = (stderr_text.strip() or envelope_err or f"exit_code={rc}")[:500]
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
                    duration_s=elapsed,
                    usage=usage,
                    error_detail=detail,
                )
        finally:
            if owns_exec_dir:
                shutil.rmtree(exec_dir, ignore_errors=True)


class AgoraAdapter:
    """Loopback health probe and metadata-only outbox bridge for AGORA (D16)."""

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
        self.enabled = bool(agora_cfg.get("enabled", False))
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
            note_err = f"Invalid non-127.0.0.1 loopback URL rejected: {exc}"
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
            "notes": "127.0.0.1 health OK" if healthy else (note_err or "127.0.0.1 health unreachable"),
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
        notice_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        return notice_path


class SingleAgentFallback:
    """Sequential role-separated single-family fallback counting strictly as 1 voice (D18)."""

    def __init__(self, backing_adapter: _BaseCliAdapter) -> None:
        self.backing_adapter = backing_adapter

    @property
    def voice_count(self) -> int:
        return 1

    @property
    def family(self) -> str:
        probe_info = self.backing_adapter.probe()
        return str(probe_info.get("verified_family", self.backing_adapter.default_family))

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
            duration_s=res.duration_s,
            cost_usd=res.cost_usd,
            usage=dict(res.usage),
            error_detail=res.error_detail,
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

    def probe_all(self, config: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
        """Run non-billable availability, consent, and family verification probe across all adapters."""
        if config is not None:
            self.config = dict(config)
            for adapter in self._adapters.values():
                adapter.update_config(self.config, self.workspace_root)
            self.agora.update_config(self.config, self.workspace_root)

        report: dict[str, dict[str, Any]] = {}
        seen_verified_families: set[str] = set()

        for name in self.DISCOVERY_PROVIDERS:
            info = self._adapters[name].probe()
            tripped = self._circuit_breakers.get(name)
            if tripped:
                info["availability"] = tripped
                info["circuit_open"] = True
                info["voice_count"] = 0

            fam = str(info.get("verified_family", "UNVERIFIED"))
            if info["availability"] == Availability.AVAILABLE.value and fam in {"gemini", "claude", "codex"}:
                if fam in seen_verified_families:
                    info["voice_count"] = 0
                else:
                    seen_verified_families.add(fam)
                    info["voice_count"] = 1
            else:
                info["voice_count"] = 0
            report[name] = info

        report["agora"] = self.agora.probe()
        self._last_probe = report
        return report

    def get_voice_count(self) -> int:
        """Return count of distinct verified model families currently AVAILABLE (D18)."""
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
                )
            result = adapter.run_task(task)

        if result.status in {Availability.QUOTA_EXHAUSTED.value, Availability.AUTH_REQUIRED.value}:
            self._circuit_breakers[key] = result.status
            if key in self._last_probe:
                self._last_probe[key]["availability"] = result.status
                self._last_probe[key]["circuit_open"] = True
                self._last_probe[key]["voice_count"] = 0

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
        meta_path = pkt_dir / f"{task_id}.meta.json"
        bound_sha = packet_sha256
        bound_rep = replication_id

        if meta_path.is_file():
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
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
            except json.JSONDecodeError:
                pass
        elif require_pending_packet:
            raise ValueError(f"No pending host-bridge packet metadata found for task_id '{task_id}'.")

        resp_dir = self.workspace_root / "_internal" / "host_bridge" / "responses"
        resp_dir.mkdir(parents=True, exist_ok=True)
        resp_path = resp_dir / f"{task_id}.json"
        payload = {
            "task_id": task_id,
            "output_text": output_text,
            "reported_model": reported_model,
            "verified_family": verify_gemini_model_family(reported_model),
            "context_kind": context_kind,
            "packet_sha256": bound_sha,
            "replication_id": bound_rep,
            "submitted_utc": utc_now_iso(),
        }
        resp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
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
            meta["packet_relpath"] = (pkt_dir / f"{tid}.md").relative_to(self.workspace_root).as_posix()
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


def _parse_codex_jsonl(
    raw_stdout: str,
) -> tuple[str | None, dict[str, Any], list[str], str | None]:
    reported_model: str | None = None
    usage: dict[str, Any] = {}
    errors: list[str] = []
    last_text: str | None = None

    for line in raw_stdout.splitlines():
        cand = line.strip()
        if not (cand.startswith("{") and cand.endswith("}")):
            continue
        try:
            evt = json.loads(cand)
        except json.JSONDecodeError:
            continue
        if not isinstance(evt, dict):
            continue
        if evt.get("model") and not reported_model:
            reported_model = str(evt["model"])
        if isinstance(evt.get("usage"), dict):
            usage = dict(evt["usage"])
        etype = str(evt.get("type", "")).lower()
        if etype in {"error", "turn.failed"} or evt.get("is_error") is True:
            msg = evt.get("message") or evt.get("error")
            if isinstance(msg, dict):
                msg = msg.get("message") or json.dumps(msg, ensure_ascii=False)
            errors.append(str(msg or "codex_error_event"))
        elif "result" in evt and isinstance(evt.get("result"), str):
            last_text = evt["result"]
        elif "text" in evt and isinstance(evt.get("text"), str):
            last_text = evt["text"]
        elif isinstance(evt.get("item"), dict) and isinstance(evt["item"].get("text"), str):
            last_text = evt["item"]["text"]

    return reported_model, usage, errors, last_text
