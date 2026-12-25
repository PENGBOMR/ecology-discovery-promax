"""Workspace directory layout, tiered raw-asset fingerprinting, safe staging & holdout splits."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import random
import re
import secrets
import shutil
import sys
import tempfile
import time
import unicodedata
from pathlib import Path
from typing import Any

from .ledgers import LedgerStore
from .models import (
    HoldoutStatus,
    HoldoutViolationError,
    OrchestrationError,
    WORKSPACE_DIRS,
    sha256_bytes,
    sha256_text,
    utc_now_iso,
)
from .state import atomic_write_bytes, atomic_write_json

FULL_HASH_LIMIT_BYTES = 64 * 1024 * 1024  # 64 MB
SAMPLE_WINDOW_BYTES = 1024 * 1024  # 1 MB
_UNICODE_SLUG_RE = re.compile(r"[^\w.-]+", re.UNICODE)
_ASCII_SAFE_PREFIX_RE = re.compile(r"[^A-Za-z0-9._-]+")
_STRICT_SAFE_STAGE_PATH_RE = re.compile(r"^[A-Za-z0-9_:\\/.-]+$")
_INTEGRAL_FLOAT_RE = re.compile(r"^([+-]?\d+)(?:\.0+)?$")
_DECIMAL_FLOAT_RE = re.compile(r"^([+-]?)0*(\d+)\.(\d*?[1-9])0*$")
_LEADING_ZERO_INT_RUN_RE = re.compile(r"(?<![.\d])0+(\d+)")

_IGNORED_TRANSIENT_FILENAMES: frozenset[str] = frozenset(
    {"thumbs.db", "desktop.ini", ".ds_store"}
)

_MISSING_UNIT_TOKENS = {
    "",
    "na",
    "n/a",
    "#n/a",
    "nan",
    "null",
    "none",
    ".",
    "nodata",
    "missing",
    "-",
    "--",
}


def _is_transient_os_or_office_file(fname: str) -> bool:
    """Ignore Excel/LibreOffice lock files (~$*, .~lock.*) and OS metadata files (A-P1-9)."""
    low = fname.lower()
    if low in _IGNORED_TRANSIENT_FILENAMES:
        return True
    if fname.startswith("~$") or fname.startswith(".~lock."):
        return True
    return False


def _is_equal_or_inside(candidate: Path, root: Path) -> bool:
    try:
        candidate.resolve().relative_to(root.resolve())
        return True
    except ValueError:
        return False


def _validate_safe_relpath(raw_rel: Any, *, base_dir: Path | None = None) -> str:
    """Validate a strict relative POSIX path without drive letters, UNC roots, '..', or symlink escapes (NEW-B-P0-01)."""
    if not isinstance(raw_rel, str) or not raw_rel.strip() or "\x00" in raw_rel:
        raise HoldoutViolationError(f"Unsafe or empty relative path rejected: {raw_rel!r}")
    s = raw_rel.strip()
    if (
        ":" in s
        or s.startswith(("/", "\\"))
        or Path(s).is_absolute()
        or bool(Path(s).drive)
    ):
        raise HoldoutViolationError(f"Absolute, drive-prefixed, or UNC path rejected: '{raw_rel}'")
    parts = re.split(r"[\\/]", s)
    if not parts or any(seg in {"", ".", ".."} for seg in parts):
        raise HoldoutViolationError(f"Path traversal or empty segment rejected: '{raw_rel}'")
    rel_posix = "/".join(parts)
    if base_dir is not None:
        base_res = Path(base_dir).resolve()
        cur = base_res
        for seg in parts:
            cur = cur / seg
            if cur.exists() and cur.is_symlink():
                raise HoldoutViolationError(f"Symlink component forbidden in tabular path '{raw_rel}'.")
        cand_res = (base_res / rel_posix).resolve()
        if cand_res == base_res or not _is_equal_or_inside(cand_res, base_res):
            raise HoldoutViolationError(
                f"Path '{raw_rel}' escapes base directory containment."
            )
    return rel_posix


def _parse_join_spec(
    raw_spec: Any,
    *,
    data_dir: Path | None = None,
) -> tuple[str, str | None, str]:
    """Parse join_key_map specification into (child_col_fold, parent_table_posix_or_none, parent_col_fold) (B-P0-01)."""
    if isinstance(raw_spec, dict):
        c_raw = raw_spec.get("child_column") or raw_spec.get("fk_column") or raw_spec.get("column")
        p_col_raw = raw_spec.get("parent_column") or c_raw
        p_tbl_raw = raw_spec.get("parent_table")
        c_col = str(c_raw or "").strip().casefold()
        p_col = str(p_col_raw or "").strip().casefold()
        if not c_col or not p_col:
            raise HoldoutViolationError(f"Invalid join_key_map mapping specification: {raw_spec!r}")
        p_tbl = (
            _validate_safe_relpath(str(p_tbl_raw), base_dir=data_dir)
            if p_tbl_raw is not None and str(p_tbl_raw).strip()
            else None
        )
        return c_col, p_tbl, p_col
    s = str(raw_spec or "").strip()
    if not s:
        raise HoldoutViolationError("Empty join_key_map column specification.")
    if "->" in s:
        lhs, rhs = s.split("->", 1)
        c_col = lhs.strip().casefold()
        rhs_s = rhs.strip()
        if ":" in rhs_s:
            p_tbl_s, p_col_s = rhs_s.rsplit(":", 1)
            p_tbl = _validate_safe_relpath(p_tbl_s.strip(), base_dir=data_dir)
            p_col = p_col_s.strip().casefold()
        else:
            p_tbl = None
            p_col = rhs_s.casefold()
        if not c_col or not p_col:
            raise HoldoutViolationError(f"Malformed join_key_map specification '{s}'.")
        return c_col, p_tbl, p_col
    if ":" in s:
        lhs_c, rhs_c = s.split(":", 1)
        c_col = lhs_c.strip().casefold()
        p_col = rhs_c.strip().casefold()
        if not c_col or not p_col:
            raise HoldoutViolationError(f"Malformed join_key_map specification '{s}'.")
        return c_col, None, p_col
    folded = s.casefold()
    return folded, None, folded


def _canonicalize_unit_id(raw: str) -> str:
    """Canonicalize unit IDs across linked tables (NFKC, trim, casefold, 01/1/1.0 -> 1, S01/S1 -> s1) (A-P0-5, B3)."""
    norm = unicodedata.normalize("NFKC", str(raw or "")).strip()
    if not norm or norm.casefold() in _MISSING_UNIT_TOKENS:
        return ""
    m_int = _INTEGRAL_FLOAT_RE.match(norm)
    if m_int:
        return str(int(m_int.group(1)))
    m_dec = _DECIMAL_FLOAT_RE.match(norm)
    if m_dec:
        sign = "-" if m_dec.group(1) == "-" else ""
        int_part = m_dec.group(2) or "0"
        frac_part = m_dec.group(3)
        if int_part == "0" and not frac_part:
            return "0"
        return f"{sign}{int_part}.{frac_part}"
    folded = norm.casefold()
    return _LEADING_ZERO_INT_RUN_RE.sub(r"\1", folded)


def resolve_default_workspace(data_dir: Path) -> Path:
    """Resolve collision-free default workspace preserving Unicode names (D05, B-P2-03)."""
    resolved = Path(data_dir).resolve()
    raw_dir_name = resolved.name or "root_data"
    base_name = unicodedata.normalize("NFKC", raw_dir_name)
    safe_name = _UNICODE_SLUG_RE.sub("_", base_name).strip("_.") or "project"
    # Compare against original unnormalized directory name so NFKC-equivalent folders never collide (B-P2-03)
    if safe_name != raw_dir_name:
        safe_name = f"{safe_name}_{sha256_text(str(resolved))[:8]}"
    parent = resolved.parent if resolved.parent != resolved else resolved
    return parent / f"{safe_name}__discovery" / "_RESEARCH_DISCOVERY"


def _compute_file_digest(path: Path, size: int, max_attempts: int = 4) -> tuple[str, str]:
    """Compute full SHA-256 (<=64MB) or 3-window sampled SHA-256 (>64MB) with lock retry (D23, A-P1-9)."""
    last_exc: OSError | None = None
    for attempt in range(max_attempts):
        try:
            h = hashlib.sha256()
            if size <= FULL_HASH_LIMIT_BYTES:
                with path.open("rb") as fh:
                    while chunk := fh.read(1024 * 1024):
                        h.update(chunk)
                return "full_sha256", h.hexdigest()

            h.update(f"size:{size}:".encode("utf-8"))
            mid_offset = max(0, (size // 2) - (SAMPLE_WINDOW_BYTES // 2))
            tail_offset = max(0, size - SAMPLE_WINDOW_BYTES)
            with path.open("rb") as fh:
                for offset in (0, mid_offset, tail_offset):
                    fh.seek(offset)
                    h.update(fh.read(SAMPLE_WINDOW_BYTES))
            return "sampled_3window_1mb_sha256", h.hexdigest()
        except PermissionError as exc:
            last_exc = exc
            if attempt < max_attempts - 1:
                time.sleep(0.05 * (2**attempt))
    assert last_exc is not None
    raise OrchestrationError(
        f"Raw data file '{path.name}' is locked by another application; close it and retry."
    ) from last_exc


_ALLOCATED_STAGING_DIRS: dict[Path, tuple[Path, Path]] = {}


class WorkspaceManager:
    """Manages _RESEARCH_DISCOVERY/ directories, read-only raw fingerprints, and staging."""

    def __init__(self, data_dir: Path, workspace_dir: Path | None = None) -> None:
        self.data_dir = Path(data_dir).resolve()
        self.workspace_root = (
            Path(workspace_dir).resolve()
            if workspace_dir is not None
            else resolve_default_workspace(self.data_dir)
        )

    def ensure_base(self) -> Path:
        """Create base 00_PROJECT and _internal structures and verify data-root binding (A-P0-14, B-P2-03)."""
        (self.workspace_root / WORKSPACE_DIRS["project"]).mkdir(parents=True, exist_ok=True)
        internal_dir = self.workspace_root / WORKSPACE_DIRS["internal"]
        internal_dir.mkdir(parents=True, exist_ok=True)

        binding_file = internal_dir / "workspace_binding.json"
        expected_hash = sha256_text(str(self.data_dir))
        if binding_file.is_file():
            try:
                existing = json.loads(binding_file.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise OrchestrationError(
                    "Existing workspace_binding.json is corrupted or unreadable; refusing to reuse workspace "
                    "with unverified ownership. Pass a clean --workspace path."
                ) from exc
            if not isinstance(existing, dict) or not existing.get("data_dir_sha256"):
                raise OrchestrationError(
                    "Existing workspace_binding.json lacks valid data_dir_sha256 ownership metadata."
                )
            bound_hash = str(existing["data_dir_sha256"])
            if bound_hash != expected_hash:
                raise OrchestrationError(
                    "Workspace collision detected: this _RESEARCH_DISCOVERY directory is bound "
                    "to a different raw data directory. Pass a distinct --workspace path."
                )
        else:
            atomic_write_json(
                binding_file,
                {"data_dir_sha256": expected_hash, "bound_utc": utc_now_iso()},
            )
        return self.workspace_root

    def ensure_dirs(self, *keys_or_relpaths: str) -> list[Path]:
        created: list[Path] = []
        for item in keys_or_relpaths:
            rel = WORKSPACE_DIRS.get(item, item)
            target = self.workspace_root / rel
            target.mkdir(parents=True, exist_ok=True)
            created.append(target)
        return created

    def phase_dir(self, key_or_relpath: str, create: bool = True) -> Path:
        rel = WORKSPACE_DIRS.get(key_or_relpath, key_or_relpath)
        target = self.workspace_root / rel
        if create:
            target.mkdir(parents=True, exist_ok=True)
        return target

    def _is_inside_workspace(self, candidate: Path) -> bool:
        return _is_equal_or_inside(candidate, self.workspace_root)

    def iter_raw_files(self) -> list[Path]:
        if not self.data_dir.is_dir():
            raise FileNotFoundError(f"Raw data directory does not exist: {self.data_dir}")
        files: list[Path] = []
        for root_str, dirnames, filenames in os.walk(self.data_dir):
            root_path = Path(root_str)
            dirnames[:] = sorted(
                d
                for d in dirnames
                if d not in {"_RESEARCH_DISCOVERY", ".git", "__pycache__"}
                and not self._is_inside_workspace(root_path / d)
            )
            if self._is_inside_workspace(root_path):
                continue
            for fname in sorted(filenames):
                if _is_transient_os_or_office_file(fname):
                    continue
                fpath = root_path / fname
                if not self._is_inside_workspace(fpath) and fpath.is_file():
                    files.append(fpath)
        return files

    def fingerprint_raw_assets(
        self,
        previous_manifest: dict[str, Any] | None = None,
        *,
        force_rehash: bool = False,
        version_index: int = 1,
    ) -> dict[str, Any]:
        """Snapshot raw assets using metadata-first comparison + tiered hashing (D23)."""
        prev_files: dict[str, dict[str, Any]] = {
            rel: meta
            for rel, meta in (
                dict(previous_manifest.get("files", {})) if isinstance(previous_manifest, dict) else {}
            ).items()
            if not _is_transient_os_or_office_file(Path(rel).name)
        }
        curr_files: dict[str, dict[str, Any]] = {}
        total_bytes = 0

        for fpath in self.iter_raw_files():
            rel_posix = fpath.relative_to(self.data_dir).as_posix()
            st = fpath.stat()
            size = int(st.st_size)
            mtime_ns = int(st.st_mtime_ns)
            total_bytes += size

            prev_entry = prev_files.get(rel_posix)
            if (
                not force_rehash
                and prev_entry is not None
                and int(prev_entry.get("size", -1)) == size
                and int(prev_entry.get("mtime_ns", -1)) == mtime_ns
                and prev_entry.get("sha256")
            ):
                hash_mode = str(prev_entry["hash_mode"])
                digest = str(prev_entry["sha256"])
            else:
                hash_mode, digest = _compute_file_digest(fpath, size)

            curr_files[rel_posix] = {
                "size": size,
                "mtime_ns": mtime_ns,
                "hash_mode": hash_mode,
                "sha256": digest,
            }

        added = sorted(set(curr_files) - set(prev_files))
        removed = sorted(set(prev_files) - set(curr_files))
        modified = sorted(
            rel
            for rel in (set(curr_files) & set(prev_files))
            if curr_files[rel]["sha256"] != prev_files[rel].get("sha256")
            or curr_files[rel]["size"] != prev_files[rel].get("size")
        )
        mtime_touched_only = sorted(
            rel
            for rel in (set(curr_files) & set(prev_files))
            if rel not in modified and curr_files[rel]["mtime_ns"] != prev_files[rel].get("mtime_ns")
        )

        canonical_items = [
            f"{rel}:{meta['size']}:{meta['hash_mode']}:{meta['sha256']}"
            for rel, meta in sorted(curr_files.items())
        ]
        manifest_sha = sha256_text("\n".join(canonical_items))
        return {
            "version_id": f"dv_{version_index:03d}",
            "recorded_utc": utc_now_iso(),
            "file_count": len(curr_files),
            "total_bytes": total_bytes,
            "manifest_sha256": manifest_sha,
            "files": curr_files,
            "added_files": added,
            "removed_files": removed,
            "modified_files": modified,
            "mtime_touched_only": mtime_touched_only,
        }

    def verify_raw_assets_untouched(
        self,
        baseline_manifest: dict[str, Any],
        *,
        force_rehash: bool = False,
        reject_added_files: bool = False,
    ) -> tuple[bool, list[str]]:
        """Return (untouched_ok, changed_or_removed_relpaths). Pure mtime touches update baseline (D23, B-P2-02)."""
        latest = self.fingerprint_raw_assets(
            baseline_manifest,
            force_rehash=force_rehash,
            version_index=1,
        )
        violation_set = set(latest["modified_files"]) | set(latest["removed_files"])
        if reject_added_files:
            violation_set |= set(latest["added_files"])
        violations = sorted(violation_set)
        if not violations and isinstance(baseline_manifest, dict):
            if latest["added_files"]:
                baseline_manifest["detected_added_files"] = list(latest["added_files"])
            if latest["mtime_touched_only"] and isinstance(baseline_manifest.get("files"), dict):
                for rel in latest["mtime_touched_only"]:
                    if rel in baseline_manifest["files"] and rel in latest["files"]:
                        baseline_manifest["files"][rel]["mtime_ns"] = latest["files"][rel]["mtime_ns"]
                mpath = self.workspace_root / "_internal" / "raw_asset_manifest.json"
                if mpath.is_file():
                    try:
                        disk_m = json.loads(mpath.read_text(encoding="utf-8"))
                        if isinstance(disk_m, dict) and disk_m.get("manifest_sha256") == baseline_manifest.get(
                            "manifest_sha256"
                        ):
                            disk_files = disk_m.get("files")
                            if isinstance(disk_files, dict):
                                for rel in latest["mtime_touched_only"]:
                                    if rel in disk_files and rel in latest["files"]:
                                        disk_files[rel]["mtime_ns"] = latest["files"][rel]["mtime_ns"]
                                atomic_write_json(mpath, disk_m)
                    except (OSError, json.JSONDecodeError):
                        pass
        return (len(violations) == 0), violations

    # --- Safe External Staging & Canary ---

    def create_external_staging_dir(self, prefix: str = "eco_task_") -> Path:
        """Create a fresh, empty, strict ASCII-safe temp staging dir outside data_dir & workspace_root (D09, B-P1-05)."""
        clean_prefix = _ASCII_SAFE_PREFIX_RE.sub("_", prefix) or "eco_task_"
        if not clean_prefix.startswith("eco_"):
            clean_prefix = f"eco_{clean_prefix}"

        candidate_bases: list[Path | None] = [None]
        if os.name == "nt":
            sys_drive = os.environ.get("SystemDrive", "C:")
            candidate_bases.append(Path(f"{sys_drive}\\Temp"))
            pub = os.environ.get("PUBLIC")
            if pub:
                candidate_bases.append(Path(pub) / "Temp")
        else:
            candidate_bases.append(Path("/tmp"))
            candidate_bases.append(Path("/var/tmp"))

        for base in candidate_bases:
            if base is not None:
                if _is_equal_or_inside(base, self.data_dir) or _is_equal_or_inside(base, self.workspace_root):
                    continue
                if not base.is_dir():
                    try:
                        base.mkdir(parents=True, exist_ok=True)
                    except OSError:
                        continue
            try:
                created = Path(
                    tempfile.mkdtemp(prefix=clean_prefix, dir=str(base) if base is not None else None)
                ).resolve()
            except OSError:
                continue

            if (
                _is_equal_or_inside(created, self.data_dir)
                or _is_equal_or_inside(created, self.workspace_root)
                or not _STRICT_SAFE_STAGE_PATH_RE.fullmatch(str(created))
                or any(created.iterdir())
            ):
                shutil.rmtree(created, ignore_errors=True)
                continue
            _ALLOCATED_STAGING_DIRS[created] = (self.data_dir, self.workspace_root)
            return created

        raise OrchestrationError(
            "Unable to allocate an empty, strict ASCII-safe temporary staging directory outside raw data "
            "and workspace roots; set TMPDIR/TEMP to a clean ASCII directory path."
        )

    @staticmethod
    def cleanup_staging_dir(staging_dir: Path) -> None:
        """Delete ONLY staging directories explicitly allocated by create_external_staging_dir (NEW-R5-B1-P0-03)."""
        raw_p = Path(staging_dir)
        if raw_p.is_symlink():
            raise OrchestrationError(f"Refusing to remove symlink staging path '{raw_p}' (NEW-R5-B1-P0-03).")
        try:
            p = raw_p.resolve()
        except OSError as exc:
            raise OrchestrationError(f"Invalid staging path '{raw_p}': {exc}") from exc
        owner_roots = _ALLOCATED_STAGING_DIRS.get(p)
        if owner_roots is None or not p.name.startswith("eco_"):
            raise OrchestrationError(
                f"Refusing to delete unowned or unrecognized staging directory '{p}' (NEW-R5-B1-P0-03)."
            )
        for protected_root in owner_roots:
            if _is_equal_or_inside(p, protected_root) or _is_equal_or_inside(protected_root, p):
                raise OrchestrationError(
                    f"Refusing to delete staging directory '{p}' overlapping protected root '{protected_root}' (NEW-R5-B1-P0-03)."
                )
        _ALLOCATED_STAGING_DIRS.pop(p, None)
        if p.exists() and p.is_dir():
            shutil.rmtree(p, ignore_errors=False)

    def plant_and_get_canary(self) -> str:
        """Plant or read the workspace canary token used to detect unauthorized file reads (D18)."""
        canary_file = self.workspace_root / "_internal" / "canary_trap" / "WORKSPACE_CANARY.txt"
        if canary_file.is_file():
            token = canary_file.read_text(encoding="utf-8").strip()
            if token.startswith("CANARY_"):
                return token
        token = f"CANARY_{secrets.token_hex(12).upper()}"
        atomic_write_bytes(canary_file, (token + "\n").encode("utf-8"))
        return token

    # --- Linked-Table Independent-Unit Holdout Partitioning (D24, B-P0-01, B-P0-02, B-P0-03) ---

    @staticmethod
    def _decode_csv_text(raw: bytes) -> tuple[str, str]:
        for enc in ("utf-8-sig", "utf-8", "gb18030", "cp1252", "latin-1"):
            try:
                return raw.decode(enc), enc
            except UnicodeDecodeError:
                continue
        raise ValueError("Unable to decode tabular text file.")

    @staticmethod
    def _sniff_delimiter(sample_text: str, suffix: str) -> str:
        try:
            return csv.Sniffer().sniff(sample_text[:8192], delimiters=",;\t|").delimiter
        except csv.Error:
            return "\t" if suffix.lower() == ".tsv" else ","

    @staticmethod
    def _read_xlsx_rows_for_split(fpath: Path) -> tuple[list[str], list[list[str]]] | None:
        """Read first visible worksheet without value-summary profiling so .xlsx projects can split (A-P1-12)."""
        scripts_dir = Path(__file__).resolve().parent.parent
        if str(scripts_dir) not in sys.path:
            sys.path.insert(0, str(scripts_dir))
        try:
            import profile_tabular_data as ptd  # noqa: PLC0415

            _sheet, _sheets_meta, headers, data_rows, _formulas, _warns = ptd._read_xlsx(
                fpath, target_sheet=None, header_row=None
            )
            if headers and data_rows:
                return headers, data_rows
        except Exception:  # noqa: BLE001
            return None
        return None

    @staticmethod
    def _split_spec_signature(
        *,
        tabular_relpaths: list[str],
        unit_column: str,
        join_key_map: dict[str, Any] | None,
        unit_column_aliases: dict[str, str] | None,
        raw_manifest_sha256: str,
        holdout_fraction: float,
        min_total_units: int,
        min_holdout_units: int,
        seed: int,
    ) -> str:
        norm_joins: dict[str, str] = {}
        for k, v in sorted((join_key_map or {}).items()):
            if v is None or (isinstance(v, str) and not v.strip()):
                continue
            k_norm = _validate_safe_relpath(k)
            c_col, p_tbl, p_col = _parse_join_spec(v)
            norm_joins[k_norm] = f"{c_col}->{p_tbl or '*'}:{p_col}"
        norm_aliases: dict[str, str] = {}
        for k, v in sorted((unit_column_aliases or {}).items()):
            if str(v or "").strip():
                norm_aliases[_validate_safe_relpath(k)] = str(v).strip().casefold()
        payload = {
            "tabular_relpaths": sorted({_validate_safe_relpath(r) for r in tabular_relpaths}),
            "unit_column": unit_column.strip().casefold(),
            "join_key_map": norm_joins,
            "unit_column_aliases": norm_aliases,
            "raw_manifest_sha256": str(raw_manifest_sha256),
            "holdout_fraction": round(float(holdout_fraction), 6),
            "min_total_units": int(min_total_units),
            "min_holdout_units": int(min_holdout_units),
            "seed": int(seed),
        }
        return sha256_text(json.dumps(payload, sort_keys=True))

    def verify_discovery_partition_manifest(self) -> dict[str, Any]:
        """Verify on-disk discovery partition files & digests against sealed manifest + holdout ledger (B-P0-03, C-P0-07)."""
        part_root = (self.workspace_root / "_internal" / "partitions" / "discovery").resolve()
        manifest_path = self.workspace_root / "_internal" / "partitions" / "discovery_manifest.json"
        sealed_path = self.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"

        ledger_hold = LedgerStore(self.workspace_root).derive_holdout_state()
        ledger_hold_status = str(ledger_hold.get("status") or HoldoutStatus.NONE.value)
        expected_manifest_sha = str(ledger_hold.get("discovery_manifest_sha256") or "").strip()

        manifest_obj: dict[str, Any] | None = None
        if manifest_path.is_file():
            try:
                loaded = json.loads(manifest_path.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    manifest_obj = loaded
            except (OSError, json.JSONDecodeError) as exc:
                raise HoldoutViolationError(f"Corrupted discovery_manifest.json: {exc}") from exc
        elif sealed_path.is_file():
            try:
                s_loaded = json.loads(sealed_path.read_text(encoding="utf-8"))
                if isinstance(s_loaded, dict) and isinstance(s_loaded.get("discovery_files_manifest"), dict):
                    manifest_obj = {
                        "discovery_manifest_sha256": s_loaded.get("discovery_manifest_sha256"),
                        "files": s_loaded["discovery_files_manifest"],
                        "materialized_relpath_map": s_loaded.get("materialized_relpath_map") or {},
                    }
            except (OSError, json.JSONDecodeError) as exc:
                raise HoldoutViolationError(f"Corrupted holdout_sealed.json: {exc}") from exc

        if manifest_obj is None or not isinstance(manifest_obj.get("files"), dict) or not manifest_obj["files"]:
            raise HoldoutViolationError(
                "Sealed discovery_manifest.json is missing or invalid; refusing unverified discovery access (B-P0-03)."
            )

        sealed_sha = str(manifest_obj.get("discovery_manifest_sha256") or "").strip()
        if not sealed_sha:
            raise HoldoutViolationError(
                "Sealed discovery_manifest_sha256 is missing or empty; refusing unverified discovery partition (B-P0-03)."
            )
        if ledger_hold_status not in {
            HoldoutStatus.LOCKED.value,
            HoldoutStatus.OPENED.value,
            HoldoutStatus.SPENT.value,
        } or not expected_manifest_sha:
            raise HoldoutViolationError(
                f"Authoritative holdout ledger registration is '{ledger_hold_status}' without a sealed discovery_manifest_sha256; "
                "locally reconstructed or unregistered discovery manifests are forbidden (B-P0-03)."
            )
        if sealed_sha != expected_manifest_sha:
            raise HoldoutViolationError(
                f"Discovery manifest SHA-256 ('{sealed_sha}') mismatches holdout ledger ('{expected_manifest_sha}')."
            )
        if not sealed_path.is_file():
            raise HoldoutViolationError(
                "holdout_sealed.json is missing on disk; refusing incomplete or unregistered discovery partition (B-P0-03)."
            )
        try:
            s_obj = json.loads(sealed_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise HoldoutViolationError(f"Unable to verify holdout_sealed.json: {exc}") from exc
        if not isinstance(s_obj, dict):
            raise HoldoutViolationError("Corrupted holdout_sealed.json: expected JSON object.")
        sealed_file_sha = str(s_obj.get("discovery_manifest_sha256") or "").strip()
        if not sealed_file_sha or sealed_file_sha != sealed_sha:
            raise HoldoutViolationError("discovery_manifest.json diverges from holdout_sealed.json.")

        if not part_root.is_dir():
            raise HoldoutViolationError("Discovery partition directory is missing on disk.")

        raw_files_map: dict[str, Any] = manifest_obj["files"]
        files_map: dict[str, dict[str, Any]] = {}
        for raw_out_rel, fmeta in raw_files_map.items():
            safe_out_rel = _validate_safe_relpath(raw_out_rel, base_dir=part_root)
            if not isinstance(fmeta, dict) or not str(fmeta.get("sha256") or "").strip():
                raise HoldoutViolationError(
                    f"Malformed file entry '{raw_out_rel}' in discovery_manifest.json (B-P0-03)."
                )
            files_map[safe_out_rel] = fmeta

        actual_disk_rels: set[str] = set()
        for disk_item in sorted(part_root.rglob("*")):
            if disk_item.is_symlink():
                raise HoldoutViolationError(f"Symlink '{disk_item.name}' forbidden inside discovery partition.")
            if disk_item.is_file():
                resolved_item = disk_item.resolve()
                if not _is_equal_or_inside(resolved_item, part_root):
                    raise HoldoutViolationError(f"Discovery file '{disk_item}' escapes partition root.")
                actual_disk_rels.add(disk_item.relative_to(part_root).as_posix())

        expected_rels = set(files_map.keys())
        unexpected = sorted(actual_disk_rels - expected_rels)
        missing = sorted(expected_rels - actual_disk_rels)
        if unexpected:
            raise HoldoutViolationError(
                f"Unauthorized unsealed file(s) found in discovery partition: {unexpected} (B-P0-03 / C-P0-07)."
            )
        if missing:
            raise HoldoutViolationError(
                f"Sealed discovery partition file(s) missing on disk: {missing} (B-P0-03)."
            )

        recomputed_entries: list[str] = []
        for out_rel in sorted(expected_rels):
            fmeta = files_map[out_rel]
            fpath = part_root / out_rel
            raw_b = fpath.read_bytes()
            actual_sha = sha256_bytes(raw_b)
            if actual_sha != str(fmeta.get("sha256") or "").strip():
                raise HoldoutViolationError(
                    f"Discovery partition file '{out_rel}' failed SHA-256 verification against sealed manifest."
                )
            recomputed_entries.append(f"{out_rel}:{actual_sha}")

        recomputed_manifest_sha = sha256_text("\n".join(recomputed_entries))
        if recomputed_manifest_sha != sealed_sha:
            raise HoldoutViolationError(
                "Recomputed discovery partition manifest digest does not match sealed discovery_manifest_sha256."
            )
        return manifest_obj

    def plan_and_materialize_holdout_split(
        self,
        *,
        tabular_relpaths: list[str],
        unit_column: str,
        join_key_map: dict[str, Any] | None = None,
        unit_column_aliases: dict[str, str] | None = None,
        holdout_fraction: float = 0.25,
        min_total_units: int = 8,
        min_holdout_units: int = 2,
        seed: int = 20260101,
        allow_new_data_version_reinit: bool = False,
    ) -> dict[str, Any]:
        """Split linked CSV/TSV/XLSX tables by propagating authoritative primary-unit assignments across joins (D24, B-P0-01..03)."""
        norm_relpaths: list[str] = []
        seen_norm_rels: set[str] = set()
        for raw_rel in tabular_relpaths:
            safe_rel = _validate_safe_relpath(raw_rel, base_dir=self.data_dir)
            if safe_rel not in seen_norm_rels:
                seen_norm_rels.add(safe_rel)
                norm_relpaths.append(safe_rel)

        explicit_aliases: dict[str, str] = {}
        for k, v in (unit_column_aliases or {}).items():
            safe_k = _validate_safe_relpath(k, base_dir=self.data_dir)
            if str(v or "").strip():
                explicit_aliases[safe_k] = str(v).strip().casefold()

        parsed_join_specs: dict[str, tuple[str, str | None, str]] = {}
        for k, v in (join_key_map or {}).items():
            if v is None or (isinstance(v, str) and not v.strip()):
                continue
            safe_k = _validate_safe_relpath(k, base_dir=self.data_dir)
            parsed_join_specs[safe_k] = _parse_join_spec(v, data_dir=self.data_dir)

        ledgers = LedgerStore(self.workspace_root)
        ledger_hold = ledgers.derive_holdout_state()
        cur_hold_status = ledger_hold["status"]
        sealed_holdout_path = self.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
        manifest_path = self.workspace_root / "_internal" / "partitions" / "discovery_manifest.json"

        raw_fp = self.fingerprint_raw_assets(force_rehash=False)
        raw_manifest_sha = str(raw_fp["manifest_sha256"])

        req_sig = self._split_spec_signature(
            tabular_relpaths=norm_relpaths,
            unit_column=unit_column,
            join_key_map=join_key_map,
            unit_column_aliases=unit_column_aliases,
            raw_manifest_sha256=raw_manifest_sha,
            holdout_fraction=holdout_fraction,
            min_total_units=min_total_units,
            min_holdout_units=min_holdout_units,
            seed=seed,
        )

        # B-P0-02: Never overwrite or re-seed an OPENED, SPENT, LOCKED, or already-exposed partition!
        if cur_hold_status in {HoldoutStatus.OPENED.value, HoldoutStatus.SPENT.value}:
            raise HoldoutViolationError(
                f"Holdout is already '{cur_hold_status}' and cannot be repartitioned or overwritten (B-P0-02 / INV-06)."
            )

        existing_sealed: dict[str, Any] | None = None
        if sealed_holdout_path.is_file():
            try:
                loaded_sealed = json.loads(sealed_holdout_path.read_text(encoding="utf-8"))
                if not isinstance(loaded_sealed, dict):
                    raise HoldoutViolationError("Existing holdout_sealed.json must be a JSON object.")
                existing_sealed = loaded_sealed
            except (OSError, json.JSONDecodeError) as exc:
                raise HoldoutViolationError(f"Existing holdout_sealed.json is corrupted: {exc}") from exc

        has_prior_visible_looks = any(
            bool(lk.get("result_visible", True))
            and str(lk.get("kind") or "") != "INHERITED_PRIOR_PROJECT_LOOK"
            for lk in ledgers.get_effective_looks()
        )
        # B-P0-02 / INV-06: Validate permitted ledger transition BEFORE replacing any published partition files!
        if cur_hold_status == HoldoutStatus.LOCKED.value:
            if (
                not allow_new_data_version_reinit
                and existing_sealed is not None
                and existing_sealed.get("split_spec_signature") == req_sig
                and isinstance(existing_sealed.get("split_meta_snapshot"), dict)
            ):
                self.verify_discovery_partition_manifest()
                return dict(existing_sealed["split_meta_snapshot"])
            raise HoldoutViolationError(
                "Holdout ledger is already 'LOCKED'; replacing or repartitioning an authoritative locked partition is forbidden (B-P0-02 / INV-06)."
            )

        if not allow_new_data_version_reinit and existing_sealed is not None:
            if (
                existing_sealed.get("split_spec_signature") == req_sig
                and isinstance(existing_sealed.get("split_meta_snapshot"), dict)
            ):
                self.verify_discovery_partition_manifest()
                return dict(existing_sealed["split_meta_snapshot"])
            raise HoldoutViolationError(
                "A sealed holdout partition already exists; re-seeding or overwriting the partition is forbidden (B-P0-02 / INV-06)."
            )
        if has_prior_visible_looks and not allow_new_data_version_reinit:
            raise HoldoutViolationError(
                "Visible outcome looks are already recorded in looks.jsonl; creating a post-exposure holdout split is forbidden (B-P0-02)."
            )

        prev_disc_canon_locked: set[str] = set()
        prev_hold_canon_locked: set[str] = set()
        if allow_new_data_version_reinit:
            prev_ledger_unit = str(ledger_hold.get("unit_column") or "").strip()
            if prev_ledger_unit and prev_ledger_unit.casefold() != unit_column.strip().casefold():
                raise HoldoutViolationError(
                    f"Cannot change independent unit_column from '{prev_ledger_unit}' to '{unit_column}' during reinitialization (B-P0-02)."
                )
            if existing_sealed is not None:
                prev_sealed_unit = str(existing_sealed.get("unit_column") or "").strip()
                if prev_sealed_unit and prev_sealed_unit.casefold() != unit_column.strip().casefold():
                    raise HoldoutViolationError(
                        f"Cannot change independent unit_column from '{prev_sealed_unit}' to '{unit_column}' after prior partition seal (B-P0-02)."
                    )
                prev_aliases = existing_sealed.get("unit_column_aliases")
                if isinstance(prev_aliases, dict):
                    for pk, pv in prev_aliases.items():
                        if pk in explicit_aliases and explicit_aliases[pk] != str(pv).strip().casefold():
                            raise HoldoutViolationError(
                                f"Cannot change unit_column_aliases for '{pk}' during reinitialization (B-P0-02)."
                            )
                prev_raw_sha = str(existing_sealed.get("raw_manifest_sha256") or "")
                if not prev_raw_sha or prev_raw_sha == raw_manifest_sha:
                    raise HoldoutViolationError(
                        "allow_new_data_version_reinit requires genuinely changed raw data assets; "
                        "raw manifest SHA-256 matches the existing sealed partition (B-P0-02)."
                    )
                prev_snap = existing_sealed.get("split_meta_snapshot") or {}
                if isinstance(prev_snap, dict):
                    prev_disc_canon_locked = {str(u) for u in (prev_snap.get("discovery_canon_units") or []) if u}
                prev_hold_canon_locked = {str(u) for u in (existing_sealed.get("holdout_canon_units") or []) if u}
            elif has_prior_visible_looks:
                raise HoldoutViolationError(
                    "Cannot reinitialize holdout split after discovery exposure without a verified sealed baseline (B-P0-02)."
                )

        # Step 1: Parse all raw tabular files into memory
        raw_tables: dict[str, tuple[str, list[str], list[list[str]], str]] = {}
        unsplittable_relpaths: list[str] = []
        materialized_relpath_map: dict[str, str] = {}
        claimed_out_rels_fold: set[str] = {
            r.casefold() for r in norm_relpaths if Path(r).suffix.lower() in {".csv", ".tsv"}
        }

        for rel in sorted(norm_relpaths):
            fpath = self.data_dir / rel
            ext = fpath.suffix.lower()
            if not fpath.is_file() or ext not in {".csv", ".tsv", ".xlsx"}:
                unsplittable_relpaths.append(rel)
                continue

            if ext in {".csv", ".tsv"}:
                text, _ = self._decode_csv_text(fpath.read_bytes())
                delim = self._sniff_delimiter(text, fpath.suffix)
                rows = [
                    r for r in csv.reader(io.StringIO(text), delimiter=delim) if any(c.strip() for c in r)
                ]
                if len(rows) < 2:
                    unsplittable_relpaths.append(rel)
                    continue
                headers = [h.strip() for h in rows[0]]
                data_rows = rows[1:]
                out_rel = rel
            else:
                xlsx_res = self._read_xlsx_rows_for_split(fpath)
                if xlsx_res is None:
                    unsplittable_relpaths.append(rel)
                    continue
                headers, data_rows = xlsx_res
                delim = ","
                candidate_out = Path(rel).with_suffix(".csv").as_posix()
                if candidate_out.casefold() in claimed_out_rels_fold:
                    stem_posix = Path(rel).with_suffix("").as_posix()
                    candidate_out = f"{stem_posix}__xlsx.csv"
                    suffix_idx = 2
                    while candidate_out.casefold() in claimed_out_rels_fold:
                        candidate_out = f"{stem_posix}__xlsx_{suffix_idx}.csv"
                        suffix_idx += 1
                claimed_out_rels_fold.add(candidate_out.casefold())
                out_rel = candidate_out

            raw_tables[rel] = (delim, headers, data_rows, out_rel)

        # Step 2: Distinguish authoritative primary-unit tables from foreign-key linked tables
        # using acyclic explicit-parent checks + monotone candidate-set propagation (B-P0-01, R3-B-P0-01).
        u_col_fold = unit_column.strip().casefold()

        # Verify explicit directional parent dependencies in join_key_map form a strict DAG
        explicit_parent_edges: dict[str, str] = {}
        for c_rel, (c_fk_f, t_parent_rel, _p_fk_f) in parsed_join_specs.items():
            if t_parent_rel is not None:
                if t_parent_rel == c_rel:
                    raise HoldoutViolationError(
                        f"Self-referential explicit join_key_map on '{c_rel}' is forbidden (R3-B-P0-01)."
                    )
                explicit_parent_edges[c_rel] = t_parent_rel

        for start_rel in sorted(explicit_parent_edges):
            seen_chain: set[str] = set()
            cur_rel: str | None = start_rel
            while cur_rel is not None and cur_rel in explicit_parent_edges:
                if cur_rel in seen_chain:
                    raise HoldoutViolationError(
                        f"Cyclic explicit join_key_map dependency detected involving '{cur_rel}' (R3-B-P0-01)."
                    )
                seen_chain.add(cur_rel)
                cur_rel = explicit_parent_edges.get(cur_rel)

        # row_unit_candidates[rel][row_i] holds monotonically non-shrinking set of candidate primary units:
        # - empty set() => missing or orphan
        # - singleton {u} => uniquely resolved to primary unit u
        # - size >= 2 => permanently ambiguous/conflicting (withheld from materialization)
        row_unit_candidates: dict[str, list[set[str]]] = {}
        direct_row_claims: dict[str, list[set[str]]] = {}
        effective_join_key_map: dict[str, str] = {}
        fk_to_primary_by_table: dict[str, dict[str, str]] = {}
        fk_link_meta: dict[str, tuple[int, str | None, str]] = {}
        dropped_missing_unit_rows: dict[str, int] = {}
        withheld_ambiguous_or_orphan_rows: dict[str, int] = {}
        canonical_merges: dict[str, dict[str, list[str]]] = {}
        global_raw_forms: dict[str, set[str]] = {}
        authoritative_primary_units: set[str] = set()

        # Pass 2a: Authoritative primary-unit tables (excluding subordinate tables with explicit non-primary join_spec!)
        for rel, (_delim, headers, data_rows, _out_rel) in sorted(raw_tables.items()):
            u_idx = next(
                (idx for idx, h in enumerate(headers) if h.strip().casefold() == u_col_fold),
                None,
            )
            alias_idx: int | None = None
            if rel in explicit_aliases:
                alias_fold = explicit_aliases[rel]
                alias_idx = next(
                    (idx for idx, h in enumerate(headers) if h.strip().casefold() == alias_fold),
                    None,
                )

            join_spec_for_rel = parsed_join_specs.get(rel)
            is_subordinate_fk_table = False
            if join_spec_for_rel is not None:
                j_child_fold, j_parent_rel, j_parent_fold = join_spec_for_rel
                if (
                    j_parent_rel is not None
                    or j_child_fold != j_parent_fold
                    or (j_child_fold != u_col_fold and j_child_fold != explicit_aliases.get(rel, ""))
                ):
                    is_subordinate_fk_table = True

            if u_idx is None and alias_idx is None:
                continue

            # Collect direct unit claims per row (checking agreement if BOTH unit_column and alias exist on same table!)
            per_row_direct: list[set[str]] = []
            per_row_raw_pairs: list[list[tuple[str, str]]] = []
            for r in data_rows:
                claims: set[str] = set()
                raw_pairs: list[tuple[str, str]] = []
                for cand_idx in (u_idx, alias_idx):
                    if cand_idx is None:
                        continue
                    raw_val = r[cand_idx].strip() if cand_idx < len(r) else ""
                    canon_val = _canonicalize_unit_id(raw_val)
                    if canon_val:
                        claims.add(canon_val)
                        raw_pairs.append((canon_val, raw_val))
                per_row_direct.append(claims)
                per_row_raw_pairs.append(raw_pairs)

            if is_subordinate_fk_table:
                # B-P0-01: Do NOT skip explicit parent relationship! Save direct claims from NON-FK unit/alias columns
                # solely to verify consistency against parent (excluding j_child_fold itself when j_child_fold != j_parent_fold!).
                fk_fold_here = join_spec_for_rel[0] if join_spec_for_rel is not None else ""
                non_fk_direct: list[set[str]] = []
                for r in data_rows:
                    nf_claims: set[str] = set()
                    for cand_idx in (u_idx, alias_idx):
                        if cand_idx is None:
                            continue
                        if headers[cand_idx].strip().casefold() == fk_fold_here:
                            continue
                        raw_val = r[cand_idx].strip() if cand_idx < len(r) else ""
                        canon_val = _canonicalize_unit_id(raw_val)
                        if canon_val:
                            nf_claims.add(canon_val)
                    non_fk_direct.append(nf_claims)
                if any(non_fk_direct):
                    direct_row_claims[rel] = non_fk_direct
                continue

            chosen_idx = u_idx if u_idx is not None else alias_idx
            assert chosen_idx is not None
            effective_join_key_map[rel] = headers[chosen_idx].strip()
            raw_forms_by_canon: dict[str, set[str]] = {}
            missing_cnt = 0
            ambig_cnt = 0
            for claims, raw_pairs in zip(per_row_direct, per_row_raw_pairs):
                if not claims:
                    missing_cnt += 1
                elif len(claims) > 1:
                    ambig_cnt += 1
                else:
                    only_u = next(iter(claims))
                    authoritative_primary_units.add(only_u)
                    for c_v, r_v in raw_pairs:
                        if c_v == only_u:
                            global_raw_forms.setdefault(c_v, set()).add(r_v)
                            raw_forms_by_canon.setdefault(c_v, set()).add(r_v)

            row_unit_candidates[rel] = per_row_direct
            dropped_missing_unit_rows[rel] = missing_cnt
            if ambig_cnt > 0:
                withheld_ambiguous_or_orphan_rows[rel] = ambig_cnt
            merged_in_table = {
                c: sorted(forms) for c, forms in raw_forms_by_canon.items() if len(forms) > 1
            }
            if merged_in_table:
                canonical_merges[rel] = merged_in_table

        def _build_parent_fk_map_monotone(
            target_parent_rel: str | None,
            parent_col_fold: str,
            *,
            exclude_rel: str,
        ) -> tuple[bool, dict[str, set[str]]]:
            pfk_map: dict[str, set[str]] = {}
            found_parent = False
            candidate_parents = (
                [target_parent_rel]
                if target_parent_rel is not None
                else sorted(row_unit_candidates.keys())
            )
            for p_rel in candidate_parents:
                if p_rel is None or p_rel == exclude_rel or p_rel not in row_unit_candidates:
                    continue
                p_cand_sets = row_unit_candidates[p_rel]
                _p_delim, p_headers, p_rows, _p_out = raw_tables[p_rel]
                p_fk_idx = next(
                    (idx for idx, h in enumerate(p_headers) if h.strip().casefold() == parent_col_fold),
                    None,
                )
                if p_fk_idx is None:
                    continue
                found_parent = True
                for row_i, p_row in enumerate(p_rows):
                    p_units_set = p_cand_sets[row_i]
                    if not p_units_set:
                        continue
                    p_fk_raw = p_row[p_fk_idx].strip() if p_fk_idx < len(p_row) else ""
                    p_fk_canon = _canonicalize_unit_id(p_fk_raw)
                    if p_fk_canon:
                        # Monotone union: EVERY candidate unit (including ambiguous >=2 sets!) propagates forward,
                        # guaranteeing sets only grow and never oscillate (R3-B-P0-01)!
                        pfk_map.setdefault(p_fk_canon, set()).update(p_units_set)
            return found_parent, pfk_map

        # Pass 2b: Monotone fixed-point foreign-key propagation across explicit & inferred joins.
        # Inferred tables reconsider ALL currently resolved candidate join columns on EVERY pass
        # so filename ordering never hides a later-discovered conflicting FK (B-P0-01, R3-B-P0-01, NEW-R5-B1-P0-01).
        inferred_cols_seen: dict[str, set[str]] = {}
        changed = True
        while changed:
            changed = False
            for rel, (_delim, headers, data_rows, _out_rel) in sorted(raw_tables.items()):
                if rel in row_unit_candidates and rel not in fk_link_meta:
                    # Authoritative root table from Pass 2a
                    continue

                join_spec = parsed_join_specs.get(rel)
                candidate_joins: list[tuple[int, str | None, str]] = []
                if join_spec is not None:
                    child_fk_fold, target_parent_rel, parent_fk_fold = join_spec
                    c_fk_idx_exp = next(
                        (idx for idx, h in enumerate(headers) if h.strip().casefold() == child_fk_fold),
                        None,
                    )
                    if c_fk_idx_exp is not None:
                        candidate_joins.append((c_fk_idx_exp, target_parent_rel, parent_fk_fold))
                else:
                    child_hdr_folds = {h.strip().casefold() for h in headers if h.strip()}
                    shared_id_cols: set[str] = set()
                    for p_rel in sorted(row_unit_candidates):
                        if p_rel == rel:
                            continue
                        p_hdrs = {h.strip().casefold() for h in raw_tables[p_rel][1] if h.strip()}
                        for sh in child_hdr_folds & p_hdrs:
                            if (
                                sh.endswith("_id")
                                or sh.endswith("_code")
                                or sh in {"plot", "subplot", "block", "site", "station", "transect", "chamber", "core"}
                            ):
                                shared_id_cols.add(sh)
                    for sh_col in sorted(shared_id_cols):
                        c_fk_idx_inf = next(
                            (idx for idx, h in enumerate(headers) if h.strip().casefold() == sh_col),
                            None,
                        )
                        if c_fk_idx_inf is not None:
                            candidate_joins.append((c_fk_idx_inf, None, sh_col))
                            inferred_cols_seen.setdefault(rel, set()).add(sh_col)

                if not candidate_joins:
                    continue

                first_bind = rel not in row_unit_candidates
                cur_row_sets = row_unit_candidates.get(rel) or [set() for _ in data_rows]
                direct_claims_for_rel = direct_row_claims.get(rel)
                any_bridge_found = False
                table_changed = False
                primary_chosen_meta: tuple[int, str | None, str] | None = fk_link_meta.get(rel)

                for c_fk_idx, target_parent_rel, parent_fk_fold in candidate_joins:
                    found_bridge_parent, parent_fk_map = _build_parent_fk_map_monotone(
                        target_parent_rel,
                        parent_fk_fold,
                        exclude_rel=rel,
                    )
                    if not found_bridge_parent:
                        continue
                    any_bridge_found = True
                    if primary_chosen_meta is None:
                        primary_chosen_meta = (c_fk_idx, target_parent_rel, parent_fk_fold)
                    for row_i, r in enumerate(data_rows):
                        raw_fk = r[c_fk_idx].strip() if c_fk_idx < len(r) else ""
                        canon_fk = _canonicalize_unit_id(raw_fk)
                        if not canon_fk:
                            continue
                        mapped_parents = parent_fk_map.get(canon_fk, set())
                        if not mapped_parents:
                            continue
                        prev_set = cur_row_sets[row_i]
                        new_set = set(prev_set) | set(mapped_parents)
                        # B-P0-01: Cross-check any direct unit/alias annotation on child row; conflict yields len(new_set)>=2 -> withheld!
                        if direct_claims_for_rel is not None and direct_claims_for_rel[row_i]:
                            new_set |= direct_claims_for_rel[row_i]
                        if new_set != prev_set:
                            cur_row_sets[row_i] = new_set
                            table_changed = True

                if any_bridge_found and (first_bind or table_changed):
                    row_unit_candidates[rel] = cur_row_sets
                    assert primary_chosen_meta is not None
                    effective_join_key_map[rel] = headers[primary_chosen_meta[0]].strip()
                    fk_link_meta[rel] = primary_chosen_meta
                    changed = True

        # Project converged monotone candidate sets to final resolved unit strings ("" when empty or ambiguous >=2)
        row_resolved_units: dict[str, list[str]] = {}
        for rel, cand_sets in sorted(row_unit_candidates.items()):
            _delim, _headers, data_rows, _out_rel = raw_tables[rel]
            resolved_col: list[str] = []
            if rel in fk_link_meta:
                c_fk_idx, _tp_rel, _pf_fold = fk_link_meta[rel]
                missing_cnt = 0
                ambig_or_orphan_cnt = 0
                clean_fk_map: dict[str, str] = {}
                fk_conflict_keys: set[str] = set()
                for row_i, r in enumerate(data_rows):
                    raw_fk = r[c_fk_idx].strip() if c_fk_idx < len(r) else ""
                    canon_fk = _canonicalize_unit_id(raw_fk)
                    cset = cand_sets[row_i]
                    if not canon_fk:
                        missing_cnt += 1
                        resolved_col.append("")
                    elif len(cset) != 1:
                        ambig_or_orphan_cnt += 1
                        if canon_fk:
                            fk_conflict_keys.add(canon_fk)
                            clean_fk_map.pop(canon_fk, None)
                        resolved_col.append("")
                    else:
                        only_u = next(iter(cset))
                        if canon_fk not in fk_conflict_keys:
                            if canon_fk in clean_fk_map and clean_fk_map[canon_fk] != only_u:
                                fk_conflict_keys.add(canon_fk)
                                clean_fk_map.pop(canon_fk, None)
                            else:
                                clean_fk_map[canon_fk] = only_u
                        resolved_col.append(only_u)
                fk_to_primary_by_table[rel] = clean_fk_map
                dropped_missing_unit_rows[rel] = missing_cnt
                if ambig_or_orphan_cnt > 0:
                    withheld_ambiguous_or_orphan_rows[rel] = ambig_or_orphan_cnt
                else:
                    withheld_ambiguous_or_orphan_rows.pop(rel, None)
            else:
                for cset in cand_sets:
                    resolved_col.append(next(iter(cset)) if len(cset) == 1 else "")
            row_resolved_units[rel] = resolved_col

        # Any remaining raw_tables not in row_resolved_units could not be safely linked -> withhold as unsplittable!
        for rel, (_delim, _headers, _data_rows, out_rel) in sorted(raw_tables.items()):
            if rel not in row_resolved_units:
                unsplittable_relpaths.append(rel)
            else:
                materialized_relpath_map[rel] = out_rel

        cross_table_merges = {
            c: sorted(forms) for c, forms in sorted(global_raw_forms.items()) if len(forms) > 1
        }
        if cross_table_merges:
            canonical_merges.setdefault("__cross_table__", cross_table_merges)

        sorted_units = sorted(authoritative_primary_units)
        effective_min_total = max(min_total_units, min_holdout_units + 2)
        if not materialized_relpath_map or len(sorted_units) < effective_min_total:
            nf_reason = (
                f"Found {len(sorted_units)} canonical distinct units for '{unit_column}' "
                f"(minimum required for valid split: {effective_min_total}); confirmation requires external data."
            )
            if cur_hold_status == HoldoutStatus.NONE.value:
                ledgers.append_holdout_event(
                    action="INIT_SPLIT",
                    status=HoldoutStatus.NOT_FEASIBLE.value,
                    unit_column=unit_column,
                    data_version_id=f"raw_{raw_manifest_sha[:12]}",
                    note=nf_reason,
                )
            return {
                "status": HoldoutStatus.NOT_FEASIBLE.value,
                "unit_column": unit_column,
                "total_units": len(sorted_units),
                "discovery_unit_count": len(sorted_units),
                "holdout_unit_count": 0,
                "discovery_manifest_sha256": None,
                "holdout_units_sha256": None,
                "materialized_discovery_files": [],
                "materialized_relpath_map": {},
                "unsplittable_files": sorted(set(unsplittable_relpaths)),
                "dropped_missing_unit_rows": dropped_missing_unit_rows,
                "withheld_ambiguous_or_orphan_rows": withheld_ambiguous_or_orphan_rows,
                "canonical_unit_merges": canonical_merges,
                "cross_table_canonical_merges": cross_table_merges,
                "reason": nf_reason,
            }

        rng = random.Random(seed)
        if allow_new_data_version_reinit and (prev_disc_canon_locked or prev_hold_canon_locked):
            # Never move previously exposed discovery units into holdout on data-version reinit (B-P0-02)
            current_unit_set = set(sorted_units)
            locked_disc = current_unit_set & prev_disc_canon_locked
            locked_hold = (current_unit_set & prev_hold_canon_locked) - locked_disc
            fresh_units = sorted(current_unit_set - locked_disc - locked_hold)
            rng.shuffle(fresh_units)
            target_hold = max(min_holdout_units, int(round(len(sorted_units) * holdout_fraction)))
            target_hold = min(target_hold, len(sorted_units) - max(2, len(locked_disc)))
            add_hold = max(0, min(len(fresh_units), target_hold - len(locked_hold)))
            holdout_canon_units = set(locked_hold) | set(fresh_units[:add_hold])
            discovery_canon_units = set(locked_disc) | set(fresh_units[add_hold:])
        else:
            shuffled = list(sorted_units)
            rng.shuffle(shuffled)
            n_hold = max(min_holdout_units, int(round(len(shuffled) * holdout_fraction)))
            n_hold = min(n_hold, len(shuffled) - 2)
            holdout_canon_units = set(sorted(shuffled[:n_hold]))
            discovery_canon_units = set(sorted(shuffled[n_hold:]))

        if len(holdout_canon_units) < min_holdout_units or len(discovery_canon_units) < 2:
            nf_reason = "Insufficient units after enforcing minimum discovery and holdout partition sizes."
            if cur_hold_status == HoldoutStatus.NONE.value:
                ledgers.append_holdout_event(
                    action="INIT_SPLIT",
                    status=HoldoutStatus.NOT_FEASIBLE.value,
                    unit_column=unit_column,
                    data_version_id=f"raw_{raw_manifest_sha[:12]}",
                    note=nf_reason,
                )
            return {
                "status": HoldoutStatus.NOT_FEASIBLE.value,
                "unit_column": unit_column,
                "total_units": len(sorted_units),
                "discovery_unit_count": len(sorted_units),
                "holdout_unit_count": 0,
                "discovery_manifest_sha256": None,
                "holdout_units_sha256": None,
                "materialized_discovery_files": [],
                "materialized_relpath_map": {},
                "unsplittable_files": sorted(set(unsplittable_relpaths)),
                "dropped_missing_unit_rows": dropped_missing_unit_rows,
                "withheld_ambiguous_or_orphan_rows": withheld_ambiguous_or_orphan_rows,
                "canonical_unit_merges": canonical_merges,
                "cross_table_canonical_merges": cross_table_merges,
                "reason": nf_reason,
            }
        if not holdout_canon_units.isdisjoint(discovery_canon_units):
            raise HoldoutViolationError("Internal partition invariant failed: discovery and holdout unit sets overlap.")

        holdout_raw_units = sorted(
            raw_u for c_u in holdout_canon_units for raw_u in global_raw_forms.get(c_u, {c_u})
        )
        discovery_raw_units = sorted(
            raw_u for c_u in discovery_canon_units for raw_u in global_raw_forms.get(c_u, {c_u})
        )

        # Build replacement discovery partition in a temporary directory first, then swap atomically (B-P0-02)
        partitions_parent = self.workspace_root / "_internal" / "partitions"
        partitions_parent.mkdir(parents=True, exist_ok=True)
        part_root = partitions_parent / "discovery"
        tmp_part_root = Path(tempfile.mkdtemp(prefix=".tmp_disc_", dir=str(partitions_parent)))

        discovery_files_manifest: dict[str, dict[str, Any]] = {}
        seen_out_rels_fold: set[str] = set()
        table_holdout_key_values: dict[str, list[str]] = {}

        try:
            for rel in sorted(materialized_relpath_map):
                delim, headers, data_rows, raw_out_rel = raw_tables[rel]
                out_rel = _validate_safe_relpath(raw_out_rel, base_dir=tmp_part_root)
                if out_rel in discovery_files_manifest or out_rel.casefold() in seen_out_rels_fold:
                    raise HoldoutViolationError(
                        f"Duplicate materialized discovery output path collision: '{out_rel}' (NEW-B-P1-01)."
                    )
                seen_out_rels_fold.add(out_rel.casefold())
                materialized_relpath_map[rel] = out_rel
                resolved_units_for_rows = row_resolved_units[rel]
                key_col_name = effective_join_key_map[rel]
                key_idx = next(
                    i for i, h in enumerate(headers) if h.strip().casefold() == key_col_name.casefold()
                )

                buf = io.StringIO()
                writer = csv.writer(buf, delimiter=delim, lineterminator="\n")
                writer.writerow(headers)
                kept = 0
                disc_resolved_seen: set[str] = set()
                hold_resolved_seen: set[str] = set()
                hold_key_vals_for_table: set[str] = set()

                for row_i, r in enumerate(data_rows):
                    res_u = resolved_units_for_rows[row_i]
                    if not res_u:
                        continue
                    raw_key_v = r[key_idx].strip() if key_idx < len(r) else ""
                    canon_key_v = _canonicalize_unit_id(raw_key_v)
                    if res_u in discovery_canon_units:
                        writer.writerow(r)
                        kept += 1
                        disc_resolved_seen.add(res_u)
                    elif res_u in holdout_canon_units:
                        hold_resolved_seen.add(res_u)
                        if canon_key_v:
                            hold_key_vals_for_table.add(canon_key_v)

                # B-P0-01 hard disjointness assertion across every linked table
                if not disc_resolved_seen.isdisjoint(holdout_canon_units) or not disc_resolved_seen.isdisjoint(
                    hold_resolved_seen
                ):
                    raise HoldoutViolationError(
                        f"Linked-table holdout leakage detected in '{rel}': resolved discovery and holdout units overlap."
                    )

                table_holdout_key_values[rel] = sorted(hold_key_vals_for_table)
                raw_bytes = buf.getvalue().encode("utf-8")
                out_path = tmp_part_root / out_rel
                file_sha = atomic_write_bytes(out_path, raw_bytes)
                discovery_files_manifest[out_rel] = {
                    "sha256": file_sha,
                    "size": len(raw_bytes),
                    "kept_rows": kept,
                    "source_relpath": rel,
                    "join_key_column": key_col_name,
                }

            if part_root.exists():
                shutil.rmtree(part_root)
            os.replace(str(tmp_part_root), str(part_root))
        finally:
            if tmp_part_root.exists():
                shutil.rmtree(tmp_part_root, ignore_errors=True)

        # Sort strictly by materialized out_rel to match verify_discovery_partition_manifest() & pilot_runner D-P1-05 (NEW-B-P1-01)
        materialized = sorted(discovery_files_manifest.keys())
        disc_hashes = [
            f"{out_rel}:{discovery_files_manifest[out_rel]['sha256']}"
            for out_rel in materialized
        ]
        disc_manifest_sha = sha256_text("\n".join(disc_hashes))
        hold_units_sha = sha256_text("\n".join(sorted(holdout_canon_units)))
        split_meta = {
            "status": HoldoutStatus.LOCKED.value,
            "unit_column": unit_column,
            "total_units": len(sorted_units),
            "discovery_unit_count": len(discovery_canon_units),
            "holdout_unit_count": len(holdout_canon_units),
            "discovery_units": discovery_raw_units,
            "holdout_canon_units": sorted(holdout_canon_units),
            "discovery_canon_units": sorted(discovery_canon_units),
            "holdout_units_sha256": hold_units_sha,
            "discovery_manifest_sha256": disc_manifest_sha,
            "materialized_discovery_files": materialized,
            "materialized_relpath_map": materialized_relpath_map,
            "unsplittable_files": sorted(set(unsplittable_relpaths)),
            "dropped_missing_unit_rows": dropped_missing_unit_rows,
            "withheld_ambiguous_or_orphan_rows": withheld_ambiguous_or_orphan_rows,
            "canonical_unit_merges": canonical_merges,
            "cross_table_canonical_merges": cross_table_merges,
        }

        atomic_write_json(
            manifest_path,
            {
                "unit_column": unit_column,
                "discovery_manifest_sha256": disc_manifest_sha,
                "holdout_units_sha256": hold_units_sha,
                "materialized_relpath_map": materialized_relpath_map,
                "files": discovery_files_manifest,
                "sealed_utc": utc_now_iso(),
            },
        )
        atomic_write_json(
            sealed_holdout_path,
            {
                "unit_column": unit_column,
                "unit_column_aliases": explicit_aliases,
                "join_key_map": effective_join_key_map,
                "fk_to_primary_unit": fk_to_primary_by_table,
                "table_holdout_key_values": table_holdout_key_values,
                "materialized_relpath_map": materialized_relpath_map,
                "discovery_units": discovery_raw_units,
                "discovery_canon_units": sorted(discovery_canon_units),
                "holdout_units": holdout_raw_units,
                "holdout_canon_units": sorted(holdout_canon_units),
                "holdout_units_sha256": hold_units_sha,
                "discovery_manifest_sha256": disc_manifest_sha,
                "discovery_files_manifest": discovery_files_manifest,
                "raw_manifest_sha256": raw_manifest_sha,
                "split_spec_signature": req_sig,
                "split_meta_snapshot": split_meta,
            },
        )
        # B-P0-02 & B-P0-03: Atomically register LOCKED partition digests in holdout.jsonl on initial publication!
        ledgers.append_holdout_event(
            action=(
                "REINIT_NEW_DATA_VERSION"
                if cur_hold_status == HoldoutStatus.NOT_FEASIBLE.value
                else "LOCK_HOLDOUT"
            ),
            status=HoldoutStatus.LOCKED.value,
            unit_column=unit_column,
            discovery_manifest_sha256=disc_manifest_sha,
            holdout_units_sha256=hold_units_sha,
            data_version_id=f"raw_{raw_manifest_sha[:12]}",
            note=f"Sealed discovery/holdout partition ({len(holdout_canon_units)} holdout units).",
        )
        return split_meta

    def materialize_discovery_partition(self, split_spec: dict[str, Any]) -> Path:
        """Layer-1 contract wrapper: seal discovery/holdout split, verify manifest, and return discovery partition Path (NEW-R4-B1-P1-03)."""
        if not isinstance(split_spec, dict):
            raise HoldoutViolationError("split_spec must be a dict mapping partition configuration fields.")
        unit_col = str(split_spec.get("unit_column") or "").strip()
        if not unit_col:
            raise HoldoutViolationError("split_spec requires a non-empty 'unit_column'.")
        raw_tab_rels = split_spec.get("tabular_relpaths")
        if raw_tab_rels is None:
            tab_rels = [
                p.relative_to(self.data_dir).as_posix()
                for p in self.iter_raw_files()
                if p.suffix.lower() in {".csv", ".tsv", ".xlsx"}
            ]
        elif isinstance(raw_tab_rels, list) and all(isinstance(x, str) and x.strip() for x in raw_tab_rels):
            tab_rels = [str(x).strip() for x in raw_tab_rels]
        else:
            raise HoldoutViolationError("split_spec['tabular_relpaths'] must be a list of non-empty relative path strings.")

        split_meta = self.plan_and_materialize_holdout_split(
            tabular_relpaths=tab_rels,
            unit_column=unit_col,
            join_key_map=split_spec.get("join_key_map") if isinstance(split_spec.get("join_key_map"), dict) else None,
            unit_column_aliases=(
                split_spec.get("unit_column_aliases")
                if isinstance(split_spec.get("unit_column_aliases"), dict)
                else None
            ),
            holdout_fraction=float(split_spec.get("holdout_fraction", 0.25)),
            min_total_units=int(split_spec.get("min_total_units", 8)),
            min_holdout_units=int(split_spec.get("min_holdout_units", 2)),
            seed=int(split_spec.get("seed", 20260101)),
            allow_new_data_version_reinit=bool(split_spec.get("allow_new_data_version_reinit", False)),
        )
        if split_meta.get("status") != HoldoutStatus.LOCKED.value:
            raise HoldoutViolationError(
                f"materialize_discovery_partition failed to lock a valid discovery partition "
                f"(status={split_meta.get('status')!r}: {split_meta.get('reason', 'unknown')})."
            )
        self.verify_discovery_partition_manifest()
        return (self.workspace_root / "_internal" / "partitions" / "discovery").resolve()

    def stage_discovery_only_files(
        self, target_staging_dir: Path, allow_raw_when_no_holdout: bool = False
    ) -> list[str]:
        """Verify sealed discovery manifest & SHA-256 digests before staging discovery-only files (B-P0-03)."""
        target = Path(target_staging_dir).resolve()
        if _is_equal_or_inside(target, self.data_dir) or _is_equal_or_inside(target, self.workspace_root):
            raise HoldoutViolationError(
                "Staging destination must be outside raw data and workspace directories."
            )
        target.mkdir(parents=True, exist_ok=True)
        existing_items = [p.name for p in target.iterdir()]
        if existing_items:
            raise HoldoutViolationError(
                f"Discovery staging requires a completely empty destination directory; found pre-existing items {existing_items}."
            )

        ledger_hold = LedgerStore(self.workspace_root).derive_holdout_state()
        ledger_hold_status = ledger_hold["status"]
        sealed_path = self.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
        manifest_path = self.workspace_root / "_internal" / "partitions" / "discovery_manifest.json"
        part_root = self.workspace_root / "_internal" / "partitions" / "discovery"
        holdout_active = (
            ledger_hold_status
            in {
                HoldoutStatus.LOCKED.value,
                HoldoutStatus.OPENED.value,
                HoldoutStatus.SPENT.value,
            }
            or sealed_path.is_file()
            or manifest_path.is_file()
            or part_root.exists()
        )

        staged: list[str] = []
        if holdout_active:
            verified_manifest = self.verify_discovery_partition_manifest()
            files_map: dict[str, dict[str, Any]] = verified_manifest["files"]
            for raw_out_rel in sorted(files_map):
                out_rel = _validate_safe_relpath(raw_out_rel, base_dir=target)
                expected_sha = str(files_map[raw_out_rel]["sha256"])
                src = part_root / out_rel
                dst = target / out_rel
                dst.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(src, dst)
                copied_sha = sha256_bytes(dst.read_bytes())
                if copied_sha != expected_sha:
                    raise HoldoutViolationError(
                        f"Staged discovery copy '{out_rel}' failed post-copy SHA-256 verification."
                    )
                staged.append(out_rel)
            return staged

        if allow_raw_when_no_holdout:
            if ledger_hold_status != HoldoutStatus.NOT_FEASIBLE.value:
                raise HoldoutViolationError(
                    f"Raw-file discovery staging requires authoritative holdout status 'NOT_FEASIBLE' in holdout.jsonl "
                    f"(found '{ledger_hold_status}'; B-P0-03)."
                )
            for src in self.iter_raw_files():
                if src.suffix.lower() in {".csv", ".tsv", ".xlsx"}:
                    rel_posix = _validate_safe_relpath(src.relative_to(self.data_dir).as_posix(), base_dir=target)
                    dst = target / rel_posix
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, dst)
                    staged.append(rel_posix)
        return staged
