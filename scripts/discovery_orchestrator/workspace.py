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
    sha256_text,
    utc_now_iso,
)
from .state import atomic_write_bytes, atomic_write_json

FULL_HASH_LIMIT_BYTES = 64 * 1024 * 1024  # 64 MB
SAMPLE_WINDOW_BYTES = 1024 * 1024  # 1 MB
_UNICODE_SLUG_RE = re.compile(r"[^\w.-]+", re.UNICODE)
_ASCII_SAFE_PREFIX_RE = re.compile(r"[^A-Za-z0-9._-]+")
_STRICT_SAFE_STAGE_PATH_RE = re.compile(r"^[A-Za-z0-9_:\\/.-]+$")
_UNSAFE_CMD_CHARS_RE = re.compile(r"[&|;`$<>\"']")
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
    """Resolve collision-free default workspace preserving Unicode names (D05, A-P0-14)."""
    resolved = Path(data_dir).resolve()
    base_name = unicodedata.normalize("NFKC", resolved.name or "root_data")
    safe_name = _UNICODE_SLUG_RE.sub("_", base_name).strip("_.") or "project"
    # If punctuation stripping altered base_name, disambiguate with deterministic path hash
    if safe_name != base_name:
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
        """Create base 00_PROJECT and _internal structures and verify data-root binding (A-P0-14)."""
        (self.workspace_root / WORKSPACE_DIRS["project"]).mkdir(parents=True, exist_ok=True)
        internal_dir = self.workspace_root / WORKSPACE_DIRS["internal"]
        internal_dir.mkdir(parents=True, exist_ok=True)

        binding_file = internal_dir / "workspace_binding.json"
        expected_hash = sha256_text(str(self.data_dir))
        if binding_file.is_file():
            try:
                existing = json.loads(binding_file.read_text(encoding="utf-8"))
                bound_hash = existing.get("data_dir_sha256")
                if bound_hash and bound_hash != expected_hash:
                    raise OrchestrationError(
                        "Workspace collision detected: this _RESEARCH_DISCOVERY directory is bound "
                        "to a different raw data directory. Pass a distinct --workspace path."
                    )
            except json.JSONDecodeError:
                pass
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
        try:
            candidate.resolve().relative_to(self.workspace_root)
            return True
        except ValueError:
            return False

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
        self, baseline_manifest: dict[str, Any], *, force_rehash: bool = False
    ) -> tuple[bool, list[str]]:
        """Return (untouched_ok, changed_or_removed_relpaths). Pure mtime touches pass."""
        latest = self.fingerprint_raw_assets(
            baseline_manifest,
            force_rehash=force_rehash,
            version_index=1,
        )
        violations = sorted(set(latest["modified_files"]) | set(latest["removed_files"]))
        return (len(violations) == 0), violations

    # --- Safe External Staging & Canary ---

    def create_external_staging_dir(self, prefix: str = "eco_task_") -> Path:
        """Create an ASCII/cmd-safe temp staging directory outside data_dir and workspace_root (D09, A-P2-10)."""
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

        # Pass 1: Prefer strictly ASCII whitespace-free path
        fallback_cmd_safe: Path | None = None
        for base in candidate_bases:
            if base is not None and not base.is_dir():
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
            created_str = str(created)
            if _STRICT_SAFE_STAGE_PATH_RE.fullmatch(created_str):
                if fallback_cmd_safe is not None and fallback_cmd_safe != created:
                    shutil.rmtree(fallback_cmd_safe, ignore_errors=True)
                return created
            if not _UNSAFE_CMD_CHARS_RE.search(created_str) and fallback_cmd_safe is None:
                fallback_cmd_safe = created
            else:
                shutil.rmtree(created, ignore_errors=True)

        if fallback_cmd_safe is not None and fallback_cmd_safe.is_dir():
            return fallback_cmd_safe

        raise OrchestrationError(
            "Unable to allocate a shell-metacharacter-free temporary staging directory; "
            "set TMPDIR/TEMP to a clean ASCII directory path."
        )

    @staticmethod
    def cleanup_staging_dir(staging_dir: Path) -> None:
        p = Path(staging_dir)
        if p.exists() and p.is_dir():
            shutil.rmtree(p, ignore_errors=True)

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

    # --- Linked-Table Independent-Unit Holdout Partitioning (D24, A-P0-5, A-P1-12, A-P2-12/13) ---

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

    def plan_and_materialize_holdout_split(
        self,
        *,
        tabular_relpaths: list[str],
        unit_column: str,
        join_key_map: dict[str, str] | None = None,
        holdout_fraction: float = 0.25,
        min_total_units: int = 8,
        min_holdout_units: int = 2,
        seed: int = 20260101,
    ) -> dict[str, Any]:
        """Split linked CSV/TSV/XLSX tables along canonicalized unit IDs BEFORE outcome profiling."""
        part_root = self.workspace_root / "_internal" / "partitions" / "discovery"
        all_canon_units: set[str] = set()
        global_raw_forms: dict[str, set[str]] = {}
        parsed_tables: dict[str, tuple[str, list[str], list[list[str]], int, str]] = {}
        unsplittable_relpaths: list[str] = []
        dropped_missing_unit_rows: dict[str, int] = {}
        canonical_merges: dict[str, dict[str, list[str]]] = {}
        materialized_relpath_map: dict[str, str] = {}
        claimed_out_rels: set[str] = {
            Path(r).as_posix()
            for r in tabular_relpaths
            if Path(r).suffix.lower() in {".csv", ".tsv"}
        }

        for rel in sorted(tabular_relpaths):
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
                out_rel = Path(rel).as_posix()
            else:
                xlsx_res = self._read_xlsx_rows_for_split(fpath)
                if xlsx_res is None:
                    unsplittable_relpaths.append(rel)
                    continue
                headers, data_rows = xlsx_res
                delim = ","
                candidate_out = Path(rel).with_suffix(".csv").as_posix()
                if candidate_out in claimed_out_rels:
                    stem_posix = Path(rel).with_suffix("").as_posix()
                    candidate_out = f"{stem_posix}__xlsx.csv"
                    suffix_idx = 2
                    while candidate_out in claimed_out_rels:
                        candidate_out = f"{stem_posix}__xlsx_{suffix_idx}.csv"
                        suffix_idx += 1
                claimed_out_rels.add(candidate_out)
                out_rel = candidate_out

            target_key = (join_key_map or {}).get(rel, unit_column).strip().casefold()
            u_idx = next(
                (idx for idx, h in enumerate(headers) if h.strip().casefold() == target_key),
                None,
            )
            if u_idx is None:
                unsplittable_relpaths.append(rel)
                continue

            raw_forms_by_canon: dict[str, set[str]] = {}
            missing_cnt = 0
            for r in data_rows:
                raw_val = r[u_idx].strip() if u_idx < len(r) else ""
                canon_val = _canonicalize_unit_id(raw_val)
                if not canon_val:
                    missing_cnt += 1
                    continue
                all_canon_units.add(canon_val)
                global_raw_forms.setdefault(canon_val, set()).add(raw_val)
                raw_forms_by_canon.setdefault(canon_val, set()).add(raw_val)

            dropped_missing_unit_rows[rel] = missing_cnt
            merged_in_table = {
                c: sorted(forms) for c, forms in raw_forms_by_canon.items() if len(forms) > 1
            }
            if merged_in_table:
                canonical_merges[rel] = merged_in_table

            parsed_tables[rel] = (delim, headers, data_rows, u_idx, out_rel)
            materialized_relpath_map[rel] = out_rel

        cross_table_merges = {
            c: sorted(forms) for c, forms in sorted(global_raw_forms.items()) if len(forms) > 1
        }
        if cross_table_merges:
            canonical_merges.setdefault("__cross_table__", cross_table_merges)

        sorted_units = sorted(all_canon_units)
        effective_min_total = max(min_total_units, min_holdout_units + 2)
        if not parsed_tables or len(sorted_units) < effective_min_total:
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
                "canonical_unit_merges": canonical_merges,
                "cross_table_canonical_merges": cross_table_merges,
                "reason": (
                    f"Found {len(sorted_units)} canonical distinct units for '{unit_column}' "
                    f"(minimum required for valid split: {effective_min_total}); confirmation requires external data."
                ),
            }

        rng = random.Random(seed)
        shuffled = list(sorted_units)
        rng.shuffle(shuffled)
        n_hold = max(min_holdout_units, int(round(len(shuffled) * holdout_fraction)))
        n_hold = min(n_hold, len(shuffled) - 2)
        if n_hold < min_holdout_units or (len(shuffled) - n_hold) < 2:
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
                "canonical_unit_merges": canonical_merges,
                "cross_table_canonical_merges": cross_table_merges,
                "reason": "Insufficient units after enforcing minimum discovery and holdout partition sizes.",
            }

        holdout_canon_units = set(sorted(shuffled[:n_hold]))
        discovery_canon_units = set(sorted(shuffled[n_hold:]))
        holdout_raw_units = sorted(
            raw_u for c_u in holdout_canon_units for raw_u in global_raw_forms.get(c_u, {c_u})
        )
        discovery_raw_units = sorted(
            raw_u for c_u in discovery_canon_units for raw_u in global_raw_forms.get(c_u, {c_u})
        )

        if part_root.exists():
            shutil.rmtree(part_root)
        part_root.mkdir(parents=True, exist_ok=True)

        materialized: list[str] = []
        disc_hashes: list[str] = []
        for _rel, (delim, headers, data_rows, u_idx, out_rel) in sorted(parsed_tables.items()):
            buf = io.StringIO()
            writer = csv.writer(buf, delimiter=delim, lineterminator="\n")
            writer.writerow(headers)
            kept = 0
            for r in data_rows:
                raw_val = r[u_idx].strip() if u_idx < len(r) else ""
                if _canonicalize_unit_id(raw_val) in discovery_canon_units:
                    writer.writerow(r)
                    kept += 1
            raw_bytes = buf.getvalue().encode("utf-8")
            out_path = part_root / out_rel
            file_sha = atomic_write_bytes(out_path, raw_bytes)
            materialized.append(out_rel)
            disc_hashes.append(f"{out_rel}:{kept}:{file_sha}")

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
            "canonical_unit_merges": canonical_merges,
            "cross_table_canonical_merges": cross_table_merges,
        }
        sealed_holdout_path = self.workspace_root / "_internal" / "partitions" / "holdout_sealed.json"
        atomic_write_json(
            sealed_holdout_path,
            {
                "unit_column": unit_column,
                "join_key_map": dict(join_key_map or {}),
                "materialized_relpath_map": materialized_relpath_map,
                "holdout_units": holdout_raw_units,
                "holdout_canon_units": sorted(holdout_canon_units),
                "holdout_units_sha256": hold_units_sha,
                "discovery_manifest_sha256": disc_manifest_sha,
            },
        )
        return split_meta

    def stage_discovery_only_files(
        self, target_staging_dir: Path, allow_raw_when_no_holdout: bool = False
    ) -> list[str]:
        """Copy ONLY discovery-partition files into staging; refuse raw fallback if holdout exists (A-P1-13)."""
        part_root = self.workspace_root / "_internal" / "partitions" / "discovery"
        staged: list[str] = []
        target = Path(target_staging_dir)
        target.mkdir(parents=True, exist_ok=True)
        if part_root.is_dir():
            for src in sorted(part_root.rglob("*")):
                if src.is_file():
                    rel = src.relative_to(part_root)
                    dst = target / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, dst)
                    staged.append(rel.as_posix())
            if staged:
                return staged

        # Guard against missing partition folder when holdout ledger is LOCKED/OPENED/SPENT (A-P1-13)
        ledger_hold_status = LedgerStore(self.workspace_root).derive_holdout_state()["status"]
        if ledger_hold_status in {
            HoldoutStatus.LOCKED.value,
            HoldoutStatus.OPENED.value,
            HoldoutStatus.SPENT.value,
        }:
            raise HoldoutViolationError(
                f"Holdout status is '{ledger_hold_status}', so raw files cannot be staged when "
                "discovery partition files are missing."
            )

        if allow_raw_when_no_holdout:
            for src in self.iter_raw_files():
                if src.suffix.lower() in {".csv", ".tsv", ".xlsx"}:
                    rel = src.relative_to(self.data_dir)
                    dst = target / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, dst)
                    staged.append(rel.as_posix())
        return staged
