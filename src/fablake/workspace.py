"""Company workspaces: registry, uploads and on-disk layout for user-supplied datasets.

Every company is isolated in its own folder; nothing is shared between companies::

    <root>/<company-slug>/
        company.json                     company name and creation time
        datasets/<dataset_id>.json       upload metadata and processing status
        landing/<dataset_id>/<file>      the original upload, byte for byte
        lakehouse/                       Parquet tables, same layout as the fab pipeline
            bronze/<dataset_id>          raw records + lineage columns
            silver/<dataset_id>          typed, validated, de-duplicated
            quarantine/<dataset_id>      rows that broke an error rule
            gold/<dataset_id>__*         profile, categories, histograms, correlation, trend, summary
            ops/                         processing_runs, dq_results, reconciliation

The root defaults to ``data/companies`` (git-ignored) and can be moved with ``FABLAKE_WORKSPACE``.
This module only inspects files and manages metadata; Spark processing lives in ``profiling.py``.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import re
import shutil
import unicodedata
from dataclasses import asdict, dataclass, field, fields
from datetime import datetime, timezone
from pathlib import Path

SUPPORTED = {".csv": "csv", ".xlsx": "xlsx", ".parquet": "parquet"}
MAX_COMPANY_NAME = 60
LOCK_MINUTES = 30
_SLUG = re.compile(r"^[a-z0-9][a-z0-9-]{0,47}$")
_DSID = re.compile(r"^ds_[0-9a-f]{12}$")


class WorkspaceError(ValueError):
    """A user-facing problem with a company, upload or dataset (message is safe to display)."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, default=str))
    os.replace(tmp, path)  # atomic: a reader never sees a half-written file


def slugify(name: str) -> str:
    s = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    s = re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")
    return s[:48].strip("-")


def safe_filename(name: str) -> str:
    base = os.path.basename(name or "upload")
    stem, ext = os.path.splitext(base)
    stem = re.sub(r"[^A-Za-z0-9._ -]+", "_", stem).strip(" .") or "upload"
    return f"{stem[:100]}{ext.lower()}"


@dataclass
class Company:
    slug: str
    name: str
    created_at: str


@dataclass
class DatasetMeta:
    dataset_id: str
    company: str
    filename: str
    kind: str                      # csv | xlsx | parquet
    size_bytes: int
    rows: int                      # data rows found at upload (header excluded)
    columns: int
    column_names: list[str]
    sha256: str
    uploaded_at: str
    sheet: str | None = None       # xlsx only
    delimiter: str | None = None   # csv only
    encoding: str | None = None    # csv only
    ragged_rows: int = 0           # csv/xlsx rows whose field count differs from the header
    status: str = "uploaded"       # uploaded | processing | processed | failed
    processing_started: str | None = None
    processed_at: str | None = None
    last_run_id: str | None = None
    profile_version: str | None = None
    silver_rows: int | None = None
    quality_score: float | None = None
    error: str | None = None
    notes: list[str] = field(default_factory=list)

    @property
    def label(self) -> str:
        return f"{self.filename} › {self.sheet}" if self.sheet else self.filename

    @classmethod
    def from_dict(cls, d: dict) -> DatasetMeta:
        known = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in d.items() if k in known})


# ---------------------------------------------------------------- file inspection

@dataclass
class FileInfo:
    sheet: str | None
    rows: int
    columns: int
    column_names: list[str]
    delimiter: str | None = None
    encoding: str | None = None
    ragged_rows: int = 0


def _kind(filename: str) -> str:
    ext = os.path.splitext(filename.lower())[1]
    if ext not in SUPPORTED:
        raise WorkspaceError(f"Unsupported file type '{ext or 'none'}'. Upload CSV, XLSX or Parquet.")
    return SUPPORTED[ext]


def _decode_sample(data: bytes) -> tuple[str, str]:
    """Detect the text encoding from the first 1 MB: UTF-8 (with or without BOM), else Windows-1252."""
    sample = data[: 1 << 20]
    try:
        return sample.decode("utf-8-sig"), "utf-8-sig"
    except UnicodeDecodeError as exc:
        # a multi-byte character cut at the 1 MB sample boundary is not an encoding problem
        if len(data) > len(sample) and exc.start >= len(sample) - 4:
            return sample[: exc.start].decode("utf-8-sig"), "utf-8-sig"
    try:
        return sample.decode("cp1252"), "cp1252"
    except UnicodeDecodeError:
        return sample.decode("latin-1"), "latin-1"


def inspect_csv(data: bytes) -> FileInfo:
    if not data.strip():
        raise WorkspaceError("The file is empty.")
    text, enc = _decode_sample(data)
    if "\x00" in text[:4096]:
        raise WorkspaceError("This does not look like a text CSV file (binary content found).")
    try:
        delim = csv.Sniffer().sniff(text[:65536], delimiters=",;\t|").delimiter
    except csv.Error:  # sniffing fails on tiny or irregular files: use the header line instead
        head = text.splitlines()[0] if text else ""
        delim = max(",;\t|", key=head.count) if any(d in head for d in ",;\t|") else ","
    stream = io.TextIOWrapper(io.BytesIO(data), encoding=enc, newline="", errors="replace")
    reader = csv.reader(stream, delimiter=delim)
    header = next(reader, None)
    if not header or not any(h.strip() for h in header):
        raise WorkspaceError("The first row (header) is empty, so column names cannot be read.")
    rows = ragged = 0
    for r in reader:
        if not r:  # Spark skips blank lines too; a row of empty fields is kept (and quarantined later)
            continue
        rows += 1
        if len(r) != len(header):
            ragged += 1
    if rows == 0:
        raise WorkspaceError("The file has a header but no data rows.")
    return FileInfo(None, rows, len(header), [h.strip() for h in header], delim,
                    "utf-8" if enc == "utf-8-sig" else enc, ragged)


def inspect_xlsx(data: bytes) -> list[FileInfo]:
    if data[:2] != b"PK":
        raise WorkspaceError("This is not a valid .xlsx workbook.")
    try:
        from openpyxl import load_workbook
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise WorkspaceError("Excel support needs the 'openpyxl' package.") from exc
    try:
        wb = load_workbook(io.BytesIO(data), read_only=True, data_only=True)
    except Exception as exc:
        raise WorkspaceError(f"The workbook could not be opened: {exc}") from exc
    out = []
    for ws in wb.worksheets:
        header, rows, ragged = None, 0, 0
        for values in ws.iter_rows(values_only=True):
            filled = [v for v in values if v not in (None, "")]
            if not filled:
                continue
            if header is None:
                vals = list(values)
                while vals and vals[-1] in (None, ""):
                    vals.pop()
                header = ["" if v is None else str(v).strip() for v in vals]
                continue
            rows += 1
            last = max(i for i, v in enumerate(values) if v not in (None, ""))
            if last + 1 > len(header):
                ragged += 1
        if header and rows:
            out.append(FileInfo(ws.title, rows, len(header), header, ragged_rows=ragged))
    wb.close()
    if not out:
        raise WorkspaceError("No sheet in this workbook has a header row and data rows.")
    return out


def inspect_parquet(data: bytes) -> FileInfo:
    if data[:4] != b"PAR1" or data[-4:] != b"PAR1":
        raise WorkspaceError("This is not a valid Parquet file.")
    import pyarrow.parquet as pq
    try:
        meta = pq.ParquetFile(io.BytesIO(data)).metadata
    except Exception as exc:
        raise WorkspaceError(f"The Parquet file could not be read: {exc}") from exc
    if meta.num_rows == 0:
        raise WorkspaceError("The Parquet file contains no rows.")
    names = meta.schema.to_arrow_schema().names
    return FileInfo(None, meta.num_rows, len(names), names)


def inspect_file(filename: str, data: bytes) -> list[FileInfo]:
    kind = _kind(filename)
    if not data:
        raise WorkspaceError("The file is empty.")
    if kind == "csv":
        return [inspect_csv(data)]
    if kind == "xlsx":
        return inspect_xlsx(data)
    return [inspect_parquet(data)]


# ---------------------------------------------------------------- workspace

@dataclass
class UploadResult:
    added: list[DatasetMeta]
    skipped: list[tuple[str, str]]   # (label, reason)


class Workspace:
    def __init__(self, root: str | Path | None = None, lake_root: str | None = None):
        """``root`` holds the registry and original uploads (local). The per-company lakehouse tables
        live under ``root/<company>/lakehouse`` unless ``lake_root`` / ``FABLAKE_WORKSPACE_LAKE`` points
        them elsewhere, e.g. ``abfss://lake@<account>.dfs.core.windows.net/companies`` (see azure.py)."""
        self.root = Path(root or os.environ.get("FABLAKE_WORKSPACE", "data/companies")).resolve()
        self.lake_root = lake_root or os.environ.get("FABLAKE_WORKSPACE_LAKE") or None
        if self.lake_root:
            from .azure import is_azure, parse

            if is_azure(self.lake_root):
                parse(self.lake_root)  # fail early on a malformed URI

    # ---- companies ----
    def _company_dir(self, slug: str) -> Path:
        if not _SLUG.match(slug or ""):
            raise WorkspaceError(f"Invalid company id: {slug!r}")
        d = (self.root / slug).resolve()
        if d.parent != self.root:  # defence in depth against path traversal
            raise WorkspaceError("Invalid company path.")
        return d

    def companies(self) -> list[Company]:
        if not self.root.is_dir():
            return []
        out = []
        for d in sorted(self.root.iterdir()):
            f = d / "company.json"
            if d.is_dir() and f.is_file() and _SLUG.match(d.name):
                try:
                    out.append(Company(**json.loads(f.read_text())))
                except (ValueError, TypeError):
                    continue
        return sorted(out, key=lambda c: c.name.lower())

    def company(self, slug: str) -> Company:
        f = self._company_dir(slug) / "company.json"
        if not f.is_file():
            raise WorkspaceError(f"Company '{slug}' does not exist.")
        return Company(**json.loads(f.read_text()))

    def add_company(self, name: str) -> Company:
        name = " ".join((name or "").split())
        if not name:
            raise WorkspaceError("Enter a company name.")
        if len(name) > MAX_COMPANY_NAME:
            raise WorkspaceError(f"Company name must be at most {MAX_COMPANY_NAME} characters.")
        slug = slugify(name)
        if not slug:
            raise WorkspaceError("The company name needs at least one letter or digit.")
        if any(c.slug == slug or c.name.lower() == name.lower() for c in self.companies()):
            raise WorkspaceError(f"A company named '{name}' already exists.")
        c = Company(slug, name, _now())
        _write_json(self._company_dir(slug) / "company.json", asdict(c))
        return c

    def lakehouse_path(self, slug: str) -> Path:
        return self._company_dir(slug) / "lakehouse"

    def lakehouse_uri(self, slug: str) -> str:
        """Where the company's Bronze/Silver/Gold/Ops tables live: a local folder or an abfss:// URI."""
        if not self.lake_root:
            return str(self.lakehouse_path(slug))
        self._company_dir(slug)  # validates the slug
        return f"{self.lake_root.rstrip('/')}/{slug}/lakehouse"

    # ---- datasets ----
    def _meta_path(self, slug: str, dataset_id: str) -> Path:
        if not _DSID.match(dataset_id or ""):
            raise WorkspaceError(f"Invalid dataset id: {dataset_id!r}")
        return self._company_dir(slug) / "datasets" / f"{dataset_id}.json"

    def datasets(self, slug: str) -> list[DatasetMeta]:
        d = self._company_dir(slug) / "datasets"
        if not d.is_dir():
            return []
        out = []
        for f in d.glob("ds_*.json"):
            try:
                out.append(DatasetMeta.from_dict(json.loads(f.read_text())))
            except (ValueError, TypeError):
                continue
        return sorted(out, key=lambda m: m.uploaded_at, reverse=True)

    def dataset(self, slug: str, dataset_id: str) -> DatasetMeta:
        f = self._meta_path(slug, dataset_id)
        if not f.is_file():
            raise WorkspaceError("This dataset no longer exists.")
        return DatasetMeta.from_dict(json.loads(f.read_text()))

    def save(self, meta: DatasetMeta) -> None:
        _write_json(self._meta_path(meta.company, meta.dataset_id), asdict(meta))

    def source_path(self, meta: DatasetMeta) -> Path:
        d = self._company_dir(meta.company) / "landing" / meta.dataset_id
        files = [p for p in d.iterdir() if p.is_file()] if d.is_dir() else []
        if not files:
            raise WorkspaceError("The original upload for this dataset is missing.")
        return files[0]

    def add_upload(self, slug: str, filename: str, data: bytes) -> UploadResult:
        """Inspect and store one uploaded file. A workbook becomes one dataset per non-empty sheet."""
        self.company(slug)  # must exist
        kind = _kind(filename)
        infos = inspect_file(filename, data)
        digest = hashlib.sha256(data).hexdigest()
        existing = {(m.sha256, m.sheet): m for m in self.datasets(slug)}
        fname = safe_filename(filename)
        res = UploadResult([], [])
        for info in infos:
            label = f"{fname} › {info.sheet}" if info.sheet else fname
            if (digest, info.sheet) in existing:
                res.skipped.append((label, f"already uploaded as '{existing[(digest, info.sheet)].label}'"))
                continue
            ds_id = "ds_" + hashlib.sha256(f"{digest}:{info.sheet or ''}".encode()).hexdigest()[:12]
            landing = self._company_dir(slug) / "landing" / ds_id
            landing.mkdir(parents=True, exist_ok=True)
            (landing / fname).write_bytes(data)
            meta = DatasetMeta(
                dataset_id=ds_id, company=slug, filename=fname, kind=kind, size_bytes=len(data),
                rows=info.rows, columns=info.columns, column_names=info.column_names, sha256=digest,
                uploaded_at=_now(), sheet=info.sheet, delimiter=info.delimiter, encoding=info.encoding,
                ragged_rows=info.ragged_rows)
            self.save(meta)
            res.added.append(meta)
        return res

    def remove_dataset(self, slug: str, dataset_id: str) -> None:
        meta = self.dataset(slug, dataset_id)
        if self.is_locked(meta):
            raise WorkspaceError("This dataset is being processed; try again when processing finishes.")
        if self.lake_root:
            self._remove_tables(self.lakehouse_uri(slug), dataset_id)
            targets = []
        else:
            lake = self.lakehouse_path(slug)
            targets = [lake / layer / dataset_id for layer in ("bronze", "silver", "quarantine")]
            gold = lake / "gold"
            if gold.is_dir():
                targets += [p for p in gold.iterdir() if p.name.startswith(f"{dataset_id}__")]
        targets.append(self._company_dir(slug) / "landing" / dataset_id)
        for t in targets:
            if t.is_dir():
                shutil.rmtree(t)
        self._meta_path(slug, dataset_id).unlink(missing_ok=True)

    @staticmethod
    def _remove_tables(lake_uri: str, dataset_id: str) -> None:
        """Delete a dataset's tables from a non-local lake (ADLS) through pyarrow's filesystem API."""
        from pyarrow import fs as pafs

        from .azure import arrow_fs

        f, base = arrow_fs(lake_uri)
        dirs = [f"{base}/{layer}/{dataset_id}" for layer in ("bronze", "silver", "quarantine")]
        for info in f.get_file_info(pafs.FileSelector(f"{base}/gold", allow_not_found=True)):
            if info.type == pafs.FileType.Directory and info.base_name.startswith(f"{dataset_id}__"):
                dirs.append(info.path)
        for d in dirs:
            if f.get_file_info(d).type == pafs.FileType.Directory:
                f.delete_dir(d)

    # ---- processing lock ----
    @staticmethod
    def is_locked(meta: DatasetMeta) -> bool:
        if meta.status != "processing" or not meta.processing_started:
            return False
        started = datetime.fromisoformat(meta.processing_started)
        return (datetime.now(timezone.utc) - started).total_seconds() < LOCK_MINUTES * 60
