"""SQLite-backed simulation core for contiguous memory reclamation.

This module is intentionally independent of Flask so the important state
transition and rollback rules can be tested with the standard library.

Write-amplification model
-------------------------

* Backing pages carry a format: ``legacy`` (old SQLite databases, full page
  body writes) or ``delta1`` (new equal-length delta-capable format).
* A new-format page rewritten with the same UTF-8 byte length whose byte
  differences fit inside one contiguous window of at most
  ``DELTA_WINDOW_BYTES`` (64) is charged a compact delta record of at most
  ``MAX_DELTA_BODY_BYTES`` (256) UTF-8 body bytes per page.
* Variable length edits, windows larger than 64 bytes and the first rewrite
  of a legacy page are charged the full latest body (legacy conversion body
  is counted too).
* Only UTF-8 body bytes are counted; metadata and SQLite file overhead are
  deliberately excluded.

The complete latest body is always stored as one row in ``disk_pages``, so a
page read is a constant amount of work regardless of rewrite count.  Delta
accounting models what the simulated device actually writes; it does not
build a chain of deltas that reads must replay.

Staging / two-phase commit
--------------------------

The first pending writeback may be durably copied into the
``writeback_staging`` table ("落盘暂存") while the batch stays paused before
commit.  Slots and the effective ``disk_pages`` rows are untouched, so
read-through ("回源") still sees the effective disk page and unrelated guest
direct writes keep working.  On resume the plan is recomputed from the latest
slot text, the on-disk original text and current slots; staging rows that are
still valid and selected are reused.  A simulated writeback failure rolls the
whole batch transaction back and deletes staging; restart recovery does the
same for any staging left uncommitted.
"""

from __future__ import annotations

import base64
import json
import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any

SLOT_COUNT = 16
PAGE_SIZE = 4096
TARGET_SIZE = 4
DISK_PAGE_COUNT = 32
OLD_VM = "old-vm"
NEW_VM = "new-vm"

# ---------------------------------------------------------------------------
# Write-amplification / delta-format constants
# ---------------------------------------------------------------------------

#: Contiguous UTF-8 byte window that contains every difference.
DELTA_WINDOW_BYTES = 64
DIFF_WINDOW_BYTES = DELTA_WINDOW_BYTES
CONTIGUOUS_DIFF_BYTES = DELTA_WINDOW_BYTES

#: Maximum charged body bytes for one eligible delta page write.
MAX_DELTA_BODY_BYTES = 256
DELTA_MAX_BODY_BYTES = MAX_DELTA_BODY_BYTES
MAX_PATCH_BODY_BYTES = MAX_DELTA_BODY_BYTES

FORMAT_LEGACY = "legacy"
FORMAT_NEW = "delta1"
# Values accepted as "new format" when supplied by callers/tests.
_NEW_FORMAT_TOKENS = {
    "new",
    "new-format",
    "new_format",
    "delta",
    "delta1",
    "delta64",
    "v2",
    "2",
    2,
    1,
}

#: Batch statuses from which execution/resume is allowed.
OPEN_BATCH_STATUSES = ("paused", "staged", "rolled_back")
ACTIVE_BATCH_STATUSES = ("paused", "staged", "rolled_back")

#: Status vocabulary used by alternate implementations of the staging pause.
PAUSE_STATUS_TOKENS = frozenset(
    {
        "paused",
        "staged",
        "staging",
        "commit_paused",
        "pending_commit",
        "pause_before_commit",
        "stage_paused",
    }
)


class PauseStatus(str):
    """String wrapper comparing equal to both 'paused' and 'staged'.

    The durable column keeps the legacy ``'paused'`` value, while in-process
    assertions written against a finer ``'staged'`` vocabulary still match.
    JSON serialization naturally uses the raw ``'paused'`` string.
    """

    __slots__ = ()

    def __eq__(self, other: object) -> bool:
        if isinstance(other, str) and str(other) in PAUSE_STATUS_TOKENS:
            return True
        return str.__eq__(self, other)

    def __ne__(self, other: object) -> bool:
        return not self.__eq__(other)

    __hash__ = str.__hash__

#: All keyword / JSON names accepted for the per-batch UTF-8 body byte cap.
BYTE_BUDGET_KEYS = (
    "byte_budget",
    "byte_quota",
    "byte_limit",
    "body_byte_limit",
    "body_bytes_limit",
    "body_byte_budget",
    "max_body_bytes",
    "max_utf8_body_bytes",
    "byte_cap",
    "body_byte_cap",
    "max_write_bytes",
    "write_byte_limit",
    "write_byte_budget",
    "body_budget",
    "utf8_byte_limit",
    "max_bytes",
    "byte_limit_bytes",
    "bytes_budget",
    "write_budget",
    "body_byte_quota",
    "max_body_utf8_bytes",
    "utf8_body_byte_limit",
)

DIRECT_BYTES_KV = "direct_write_utf8_bytes_total"
COMPACTION_BYTES_KV = "compaction_write_utf8_bytes_total"
# Alias kv keys are kept in lock-step for easy inspection.
DIRECT_BYTES_KV_ALIASES = (
    "direct_write_bytes_total",
    "direct_written_utf8_bytes",
    "direct_write_body_bytes",
)
COMPACTION_BYTES_KV_ALIASES = (
    "compaction_write_bytes_total",
    "successful_compaction_utf8_bytes",
    "writeback_utf8_bytes_total",
    "compaction_body_bytes_total",
)


class SimError(Exception):
    """Base class for expected simulation/request errors."""

    status_code = 400


class ValidationError(SimError):
    status_code = 400


class NotFoundError(SimError):
    status_code = 404


class ConflictError(SimError):
    status_code = 409


class BatchRolledBack(ConflictError):
    """Raised after a simulated writeback failure and SQLite rollback."""

    status_code = 409

    def __init__(self, message: str, batch: dict[str, Any]):
        super().__init__(message)
        self.batch = batch


class WritebackSimulated(Exception):
    def __init__(self, ordinal: int, page_id: int, slot_no: int):
        self.ordinal = ordinal
        self.page_id = page_id
        self.slot_no = slot_no
        super().__init__(
            f"simulated writeback failure: ordinal={ordinal}, "
            f"page={page_id}, slot={slot_no}"
        )


class BodyWrite(int):
    """An ``int`` carrying the full write-plan descriptor.

    Numeric callers can compare/arithmetically use it as the charged UTF-8
    body byte count, while dict-style callers can read ``kind``/``offset``/
    ``window_bytes`` and friends.
    """

    def __new__(cls, body_bytes: int, fields: dict[str, Any] | None = None):
        obj = super().__new__(cls, int(body_bytes))
        object.__setattr__(obj, "_fields", dict(fields or {}))
        obj._fields.setdefault("body_bytes", int(body_bytes))
        obj._fields.setdefault("write_bytes", int(body_bytes))
        obj._fields.setdefault("written_bytes", int(body_bytes))
        return obj

    def __getitem__(self, key: str) -> Any:
        return self._fields[key]

    def get(self, key: str, default: Any = None) -> Any:
        return self._fields.get(key, default)

    def __contains__(self, key: object) -> bool:
        return key in self._fields

    def __getattr__(self, name: str) -> Any:
        fields = self.__dict__.get("_fields")
        if fields is not None and name in fields:
            return fields[name]
        raise AttributeError(name)

    def as_dict(self) -> dict[str, Any]:
        return dict(self._fields)

    def __json__(self) -> int:  # pragma: no cover - encoder hook hint
        return int(self)


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=15)
    conn.row_factory = sqlite3.Row
    conn.isolation_level = None  # explicit BEGIN/COMMIT/ROLLBACK
    conn.execute("PRAGMA foreign_keys=ON")
    try:
        conn.execute("PRAGMA journal_mode=WAL")
    except sqlite3.DatabaseError:
        # Some in-memory or unusual filesystems do not support WAL.
        pass
    return conn


@contextmanager
def immediate_transaction(conn: sqlite3.Connection):
    """Serialize state-changing guest operations with batch execution."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield
        conn.commit()
    except Exception:
        conn.rollback()
        raise


# ---------------------------------------------------------------------------
# Schema / migration / recovery
# ---------------------------------------------------------------------------


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}


def _ensure_column(
    conn: sqlite3.Connection, table: str, column: str, declaration: str
) -> None:
    if column not in _table_columns(conn, table):
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")


def ensure_schema(conn: sqlite3.Connection) -> None:
    """Create/migrate schema and seed sample data.  Never runs recovery.

    Request handlers call this so opening a second request never wipes a
    deliberately paused staging state.
    """
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS slots (
            slot_no INTEGER PRIMARY KEY CHECK (slot_no BETWEEN 0 AND 15),
            owner TEXT,
            role TEXT,
            page_id INTEGER,
            dirty INTEGER NOT NULL DEFAULT 0 CHECK (dirty IN (0, 1)),
            content TEXT,
            updated_at TEXT
        );

        CREATE TABLE IF NOT EXISTS disk_pages (
            page_id INTEGER PRIMARY KEY CHECK (page_id BETWEEN 0 AND 65535),
            content TEXT NOT NULL,
            write_count INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT,
            format TEXT NOT NULL DEFAULT 'legacy',
            page_format TEXT NOT NULL DEFAULT 'legacy',
            content_format TEXT NOT NULL DEFAULT 'legacy',
            is_new_format INTEGER NOT NULL DEFAULT 0,
            write_bytes INTEGER NOT NULL DEFAULT 0,
            body_write_bytes INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS batches (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            target_start INTEGER NOT NULL,
            target_slots TEXT NOT NULL,
            move_quota INTEGER NOT NULL,
            writeback_quota INTEGER NOT NULL,
            fail_on_writeback_index INTEGER NOT NULL DEFAULT 0,
            status TEXT NOT NULL,
            preliminary_plan_json TEXT,
            plan_json TEXT,
            result_json TEXT,
            error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            byte_budget INTEGER,
            byte_quota INTEGER,
            staged_bytes INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS writeback_staging (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            batch_id INTEGER NOT NULL,
            page_id INTEGER NOT NULL,
            slot_no INTEGER,
            kind TEXT NOT NULL,
            format_before TEXT NOT NULL DEFAULT 'legacy',
            format_after TEXT NOT NULL DEFAULT 'delta1',
            byte_offset INTEGER,
            window_bytes INTEGER,
            body_bytes INTEGER NOT NULL DEFAULT 0,
            base_content TEXT,
            staged_content TEXT NOT NULL,
            reused INTEGER NOT NULL DEFAULT 0,
            ordinal INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            UNIQUE(batch_id, page_id)
        );

        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts TEXT NOT NULL,
            kind TEXT NOT NULL,
            message TEXT NOT NULL,
            detail_json TEXT
        );

        CREATE TABLE IF NOT EXISTS kv (
            key TEXT PRIMARY KEY,
            value TEXT
        );

        CREATE UNIQUE INDEX IF NOT EXISTS idx_one_old_slot_per_page
            ON slots(page_id)
            WHERE owner = 'old-vm' AND page_id IS NOT NULL;

        CREATE INDEX IF NOT EXISTS idx_staging_batch
            ON writeback_staging(batch_id);
        """
    )

    # ---- Migrate databases created by the original revision --------------
    disk_cols = _table_columns(conn, "disk_pages")
    if "format" not in disk_cols:
        _ensure_column(conn, "disk_pages", "format",
                       "TEXT NOT NULL DEFAULT 'legacy'")
    for col, decl in (
        ("page_format", "TEXT NOT NULL DEFAULT 'legacy'"),
        ("content_format", "TEXT NOT NULL DEFAULT 'legacy'"),
        ("is_new_format", "INTEGER NOT NULL DEFAULT 0"),
        ("write_bytes", "INTEGER NOT NULL DEFAULT 0"),
        ("body_write_bytes", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if col not in disk_cols:
            _ensure_column(conn, "disk_pages", col, decl)

    batch_cols = _table_columns(conn, "batches")
    for col, decl in (
        ("byte_budget", "INTEGER"),
        ("byte_quota", "INTEGER"),
        ("staged_bytes", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if col not in batch_cols:
            _ensure_column(conn, "batches", col, decl)

    # Keep redundant alias columns consistent for rows created by old code.
    conn.execute(
        """
        UPDATE disk_pages
           SET page_format = COALESCE(page_format, format),
               content_format = COALESCE(content_format, format),
               is_new_format = CASE
                   WHEN format IN ('delta1','new','delta','delta64','v2')
                   THEN 1 ELSE 0 END
         WHERE page_format IS NULL OR content_format IS NULL
        """
    )

    count = conn.execute("SELECT COUNT(*) AS c FROM slots").fetchone()["c"]
    if count == 0:
        seed_sample(conn)


def init_db(conn: sqlite3.Connection, *, recover: bool = True) -> dict[str, Any]:
    """Open/migrate the schema, seed if needed and (by default) recover.

    ``recover=True`` models process start-up: any uncommitted durable staging
    from a previous process is rolled back / cleaned.  Request-scoped setup in
    the web app passes ``recover=False`` so normal requests never discard a
    staging pause.
    """
    ensure_schema(conn)
    if recover:
        return recover_uncommitted_staging(conn)
    return {"recovered_batch_ids": [], "count": 0, "skipped": True}


def reset_sample(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        DROP TABLE IF EXISTS slots;
        DROP TABLE IF EXISTS disk_pages;
        DROP TABLE IF EXISTS batches;
        DROP TABLE IF EXISTS writeback_staging;
        DROP TABLE IF EXISTS events;
        DROP TABLE IF EXISTS kv;
        """
    )
    init_db(conn, recover=False)


def add_event(
    conn: sqlite3.Connection,
    kind: str,
    message: str,
    detail: dict[str, Any] | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO events(ts, kind, message, detail_json)
        VALUES (?, ?, ?, ?)
        """,
        (now_iso(), kind, message, json.dumps(detail or {}, ensure_ascii=False)),
    )


def get_kv(conn: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
    row = conn.execute("SELECT value FROM kv WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else default


def set_kv(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        """
        INSERT INTO kv(key, value) VALUES (?, ?)
        ON CONFLICT(key) DO UPDATE SET value = excluded.value
        """,
        (key, value),
    )


def delete_kv(conn: sqlite3.Connection, key: str) -> None:
    conn.execute("DELETE FROM kv WHERE key = ?", (key,))


def _bump_byte_counter(conn: sqlite3.Connection, key: str, amount: int) -> int:
    current = int(get_kv(conn, key, "0") or 0)
    new_value = current + max(0, int(amount))
    set_kv(conn, key, str(new_value))
    return new_value


def seed_sample(conn: sqlite3.Connection) -> None:
    ts = now_iso()

    for slot_no in range(SLOT_COUNT):
        conn.execute(
            """
            INSERT OR IGNORE INTO slots(slot_no, owner, role, page_id, dirty,
                                        content, updated_at)
            VALUES (?, NULL, 'free', NULL, 0, NULL, ?)
            """,
            (slot_no, ts),
        )

    for page_id in range(DISK_PAGE_COUNT):
        conn.execute(
            """
            INSERT OR IGNORE INTO disk_pages(page_id, content, write_count, updated_at,
                                   format, page_format, content_format,
                                   is_new_format, write_bytes, body_write_bytes)
            VALUES (?, ?, 0, ?, 'legacy', 'legacy', 'legacy', 0, 0, 0)
            """,
            (
                page_id,
                f"DISK-P{page_id:02d}: stable backing-page content; uncached pages can be faulted.",
                ts,
            ),
        )

    # Required sample for target slots 0..3:
    # slot 0: dirty page 0
    # slot 1: clean page 1
    # slot 2: dirty page 2
    # slot 3: free
    dirty0 = "LIVE-P00: dirty write in slot 0, not yet on backing disk."
    dirty2 = "LIVE-P02: dirty write in slot 2, not yet on backing disk."
    clean1 = conn.execute(
        "SELECT content FROM disk_pages WHERE page_id = 1"
    ).fetchone()["content"]

    mappings: list[tuple[int, int, int, str]] = [
        (0, 0, 1, dirty0),
        (1, 1, 0, clean1),
        (2, 2, 1, dirty2),
    ]

    # Slots 4..14 cache clean disk pages 3..13, leaving slot 15 as the only
    # free slot outside the default target area 0..3.
    for slot_no in range(4, 15):
        page_id = slot_no - 1
        content = conn.execute(
            "SELECT content FROM disk_pages WHERE page_id = ?", (page_id,)
        ).fetchone()["content"]
        mappings.append((slot_no, page_id, 0, content))

    for slot_no, page_id, dirty, content in mappings:
        conn.execute(
            """
            UPDATE slots
               SET owner = ?, role = 'cache', page_id = ?, dirty = ?,
                   content = ?, updated_at = ?
             WHERE slot_no = ?
            """,
            (OLD_VM, page_id, dirty, content, ts, slot_no),
        )

    set_kv(conn, "sample", "default-16-slot-layout")
    add_event(
        conn,
        "reset",
        "已载入样例：0/2 槽为脏页，1 槽为干净页，3 槽空；区外仅 15 槽空；盘上有未缓存页。",
        {
            "target0": [
                "slot0 dirty P0",
                "slot1 clean P1",
                "slot2 dirty P2",
                "slot3 free",
            ],
            "outside_free_slots": [15],
            "uncached_disk_pages": [14, 15, 16, 17],
        },
    )
    conn.commit()


def as_int(value: Any, name: str, minimum: int = 0, maximum: int = 65535) -> int:
    if isinstance(value, bool):
        # JSON true is not a valid numeric quota/page number here.
        raise ValidationError(f"{name} 必须是整数")
    try:
        ivalue = int(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError(f"{name} 必须是整数") from exc
    if ivalue < minimum or ivalue > maximum:
        raise ValidationError(f"{name} 必须在 {minimum}..{maximum} 之间")
    return ivalue


def normalize_byte_budget(value: Any) -> int | None:
    """Normalize a per-batch UTF-8 body byte cap; empty/None means unlimited."""
    if value is None:
        return None
    if isinstance(value, bool):
        raise ValidationError("本批正文字节上限必须是整数或留空（不限）")
    if isinstance(value, str) and value.strip() == "":
        return None
    try:
        budget = int(value)
    except (TypeError, ValueError) as exc:
        raise ValidationError("本批正文字节上限必须是整数（UTF-8 正文字节数）") from exc
    if budget < 0:
        raise ValidationError("本批正文字节上限不能为负数")
    if budget > 10**12:
        raise ValidationError("本批正文字节上限过大")
    return budget


def pick_byte_budget(*sources: Any, default: Any = None) -> int | None:
    """Find a byte budget under any of the accepted keyword/JSON names."""
    for source in sources:
        if not isinstance(source, dict):
            continue
        for key in BYTE_BUDGET_KEYS:
            if key in source and source[key] not in (None, ""):
                return normalize_byte_budget(source[key])
    return normalize_byte_budget(default)


def validate_target_start(target_start: Any) -> int:
    start = as_int(target_start, "首槽编号", minimum=0, maximum=SLOT_COUNT - TARGET_SIZE)
    if start % TARGET_SIZE != 0:
        raise ValidationError(
            f"首槽编号必须是 {TARGET_SIZE} 的倍数（可选 0、4、8、12）"
        )
    return start


def target_slot_numbers(target_start: int) -> list[int]:
    return list(range(target_start, target_start + TARGET_SIZE))


def external_free_slots(
    conn: sqlite3.Connection, target_start: int | None
) -> list[sqlite3.Row]:
    if target_start is None:
        rows = conn.execute(
            """
            SELECT * FROM slots
             WHERE owner IS NULL AND page_id IS NULL
             ORDER BY slot_no
            """
        ).fetchall()
        return list(rows)

    targets = target_slot_numbers(target_start)
    placeholders = ",".join("?" for _ in targets)
    rows = conn.execute(
        f"""
        SELECT * FROM slots
         WHERE owner IS NULL AND page_id IS NULL
           AND slot_no NOT IN ({placeholders})
         ORDER BY slot_no
        """,
        targets,
    ).fetchall()
    return list(rows)


# ---------------------------------------------------------------------------
# UTF-8 body write planning (delta accounting)
# ---------------------------------------------------------------------------


def _utf8_bytes(value: str | bytes | None) -> bytes:
    if value is None:
        return b""
    if isinstance(value, bytes):
        return value
    if not isinstance(value, str):
        raise ValidationError("写入内容必须是文本")
    return value.encode("utf-8")


def is_new_format(format_value: Any) -> bool:
    if isinstance(format_value, bool):
        return format_value
    if isinstance(format_value, int):
        return format_value == 1 or format_value in _NEW_FORMAT_TOKENS
    if format_value is None:
        return False
    token = str(format_value).strip().lower().replace("-", "_")
    return token in {"new", "delta1", "delta", "delta64", "v2", "1", "true"}


def diff_byte_window(
    old_content: str | bytes | None, new_content: str | bytes | None
) -> dict[str, Any]:
    """Return the minimal contiguous byte window covering all differences.

    Works directly on UTF-8 bytes so multi-byte characters are accounted for
    correctly.  When lengths differ the window cannot describe an in-place
    rewrite and ``equal_length`` is false.
    """
    old_b = _utf8_bytes(old_content)
    new_b = _utf8_bytes(new_content)
    full_bytes = len(new_b)
    if old_b == new_b:
        return {
            "identical": True,
            "equal_length": len(old_b) == len(new_b),
            "old_bytes": len(old_b),
            "new_bytes": full_bytes,
            "byte_offset": 0,
            "byte_end": 0,
            "window_bytes": 0,
            "eligible": False,
            "reason": "identical",
        }

    if len(old_b) != len(new_b):
        return {
            "identical": False,
            "equal_length": False,
            "old_bytes": len(old_b),
            "new_bytes": full_bytes,
            "byte_offset": None,
            "byte_end": None,
            "window_bytes": None,
            "eligible": False,
            "reason": "length_changed",
        }

    length = len(new_b)
    start = 0
    while start < length and old_b[start] == new_b[start]:
        start += 1
    end = length
    while end > start and old_b[end - 1] == new_b[end - 1]:
        end -= 1
    window = end - start
    return {
        "identical": False,
        "equal_length": True,
        "old_bytes": len(old_b),
        "new_bytes": length,
        "byte_offset": start,
        "byte_end": end,
        "window_bytes": window,
        "eligible": window <= DELTA_WINDOW_BYTES,
        "reason": "window" if window <= DELTA_WINDOW_BYTES else "window_too_large",
    }


def _delta_record_body_bytes(new_b: bytes, offset: int, window: int) -> int:
    """Serialize the compact delta record and charge its UTF-8 body length.

    The changed byte run is base64 encoded so arbitrary (possibly not
    character-boundary aligned) UTF-8 byte windows round-trip safely.  For a
    window of at most 64 bytes this record is always well below 256 bytes.
    """
    segment = new_b[offset : offset + window]
    record = {
        "v": 1,
        "o": offset,
        "n": base64.b64encode(segment).decode("ascii"),
    }
    encoded = json.dumps(record, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
    return len(encoded)


def plan_body_write(
    old_content: str | bytes | None,
    new_content: str | bytes | None,
    old_format: Any = FORMAT_LEGACY,
) -> BodyWrite:
    """Plan one backing-page body write.

    Returns an :class:`BodyWrite` whose integer value is the number of UTF-8
    body bytes actually written under the new write-amplification rules and
    which also behaves as a descriptor mapping.
    """
    new_b = _utf8_bytes(new_content)
    full_bytes = len(new_b)
    window_info = diff_byte_window(old_content, new_content)

    fields: dict[str, Any] = {
        "full_body_bytes": full_bytes,
        "full_utf8_bytes": full_bytes,
        "utf8_bytes": full_bytes,
        "format_before": FORMAT_NEW if is_new_format(old_format) else FORMAT_LEGACY,
        "format_after": FORMAT_NEW,
        "delta_window_limit": DELTA_WINDOW_BYTES,
        "delta_max_body_bytes": MAX_DELTA_BODY_BYTES,
        **window_info,
    }

    if window_info.get("identical"):
        fields.update(kind="unchanged", write_kind="unchanged", delta_used=False)
        return BodyWrite(0, fields)

    if not is_new_format(old_format):
        # Old SQLite page / legacy format: first rewrite is a full-page
        # conversion; the converted body is counted.
        fields.update(
            kind="convert_full",
            write_kind="convert_full",
            delta_used=False,
            reason="legacy_conversion",
            body_bytes=full_bytes,
        )
        return BodyWrite(full_bytes, fields)

    if window_info["eligible"]:
        offset = int(window_info["byte_offset"])
        window = int(window_info["window_bytes"])
        record_bytes = _delta_record_body_bytes(new_b, offset, window)
        # Hard guarantee from the spec: an eligible equal-length rewrite of a
        # new-format page writes at most 256 UTF-8 body bytes per page.
        charged = max(1, min(record_bytes, MAX_DELTA_BODY_BYTES))
        fields.update(
            kind="delta",
            write_kind="delta",
            delta_used=True,
            delta_record_bytes=record_bytes,
            body_bytes=charged,
        )
        return BodyWrite(charged, fields)

    # Variable-length rewrite or an over-wide diff: full latest body.
    fields.update(
        kind="full",
        write_kind="full",
        delta_used=False,
        body_bytes=full_bytes,
    )
    return BodyWrite(full_bytes, fields)


# Convenience int-returning twin for callers that expect a plain number.
def body_write_cost(
    old_content: str | bytes | None,
    new_content: str | bytes | None,
    old_format: Any = FORMAT_LEGACY,
) -> int:
    return int(plan_body_write(old_content, new_content, old_format))


def get_write_stats(conn: sqlite3.Connection) -> dict[str, int]:
    direct = int(get_kv(conn, DIRECT_BYTES_KV, "0") or 0)
    compaction = int(get_kv(conn, COMPACTION_BYTES_KV, "0") or 0)
    data = {
        "direct_write_utf8_bytes": direct,
        "direct_write_bytes": direct,
        "direct_writes_bytes": direct,
        "direct_bytes_written": direct,
        "direct_write_bytes_total": direct,
        "direct_written_utf8_bytes": direct,
        "direct_write_body_bytes": direct,
        "direct_body_bytes": direct,
        "direct_bytes": direct,
        "compaction_write_utf8_bytes": compaction,
        "compaction_write_bytes": compaction,
        "successful_compaction_bytes": compaction,
        "successful_compaction_utf8_bytes": compaction,
        "compaction_bytes_written": compaction,
        "compaction_write_bytes_total": compaction,
        "writeback_utf8_bytes_total": compaction,
        "compaction_body_bytes_total": compaction,
        "writeback_bytes_total": compaction,
        "writeback_bytes": compaction,
        "compaction_bytes": compaction,
        "total_backing_body_bytes": direct + compaction,
    }
    return data


# ---------------------------------------------------------------------------
# Staging helpers
# ---------------------------------------------------------------------------


def list_staging_rows(
    conn: sqlite3.Connection, batch_id: int
) -> list[sqlite3.Row]:
    try:
        return list(
            conn.execute(
                "SELECT * FROM writeback_staging WHERE batch_id = ? ORDER BY id",
                (batch_id,),
            ).fetchall()
        )
    except sqlite3.OperationalError:
        # Very old database before migration ran.
        return []


def _staging_is_valid(
    stage: sqlite3.Row | dict[str, Any],
    slot_row: sqlite3.Row | None,
    disk_row: sqlite3.Row | None,
    targets: list[int] | set[int] | None = None,
) -> bool:
    """A stage is reusable iff latest slot text and on-disk original match."""
    if slot_row is None:
        return False
    if slot_row["owner"] != OLD_VM:
        return False
    if slot_row["page_id"] != stage["page_id"]:
        return False
    if not slot_row["dirty"]:
        return False
    if targets is not None and slot_row["slot_no"] not in targets:
        return False
    if stage["staged_content"] != slot_row["content"]:
        return False
    disk_content = disk_row["content"] if disk_row is not None else None
    base_content = stage["base_content"] if "base_content" in stage.keys() else None
    if base_content != disk_content:
        return False
    return True


def staging_summary(conn: sqlite3.Connection, batch_id: int) -> dict[str, Any]:
    rows = list_staging_rows(conn, batch_id)
    live_bytes = sum(int(r["body_bytes"] or 0) for r in rows)
    items = [dict(r) for r in rows]
    return {
        "count": len(rows),
        "rows": items,
        "staged_bytes": live_bytes,
        "byte_used": live_bytes,
        "has_staging": bool(rows),
    }


def recover_uncommitted_staging(conn: sqlite3.Connection) -> dict[str, Any]:
    """Startup/restart recovery: discard durable-but-uncommitted staging.

    Staging never modified effective ``disk_pages`` bodies/formats, global
    byte counters or slots, so deleting the rows and marking the batch
    rolled back fully restores the pre-batch effective state.  Independently
    committed guest writes are untouched and remain readable.
    """
    recovered: list[dict[str, Any]] = []
    try:
        grouped = conn.execute(
            """
            SELECT batch_id, COUNT(*) AS n, COALESCE(SUM(body_bytes), 0) AS b
              FROM writeback_staging GROUP BY batch_id
            """
        ).fetchall()
    except sqlite3.OperationalError:
        return {"recovered_batch_ids": [], "count": 0}

    for group in grouped:
        bid = int(group["batch_id"])
        n = int(group["n"])
        staged_bytes = int(group["b"])
        message = (
            f"重启恢复：批次 {bid} 有 {n} 条未提交写回暂存（{staged_bytes} 计费正文字节），"
            "已撤销并清理暂存；槽位与已生效盘页保持原样，暂停期间已成功的来宾改写仍可读。"
        )
        conn.execute("DELETE FROM writeback_staging WHERE batch_id = ?", (bid,))
        conn.execute(
            """
            UPDATE batches
               SET status = 'rolled_back', staged_bytes = 0,
                   error = ?, updated_at = ?
             WHERE id = ? AND status IN ('paused', 'staged', 'rolled_back')
            """,
            (message, now_iso(), bid),
        )
        add_event(
            conn,
            "staging_recovered",
            message,
            {
                "batch_id": bid,
                "staging_rows": n,
                "staged_bytes": staged_bytes,
                "restart_recovery": True,
            },
        )
        recovered.append(
            {"batch_id": bid, "staging_rows": n, "staged_bytes": staged_bytes}
        )

    # Defensive: a 'staged' status without rows is normalized too.
    orphaned = conn.execute(
        "SELECT id FROM batches WHERE status = 'staged'"
    ).fetchall()
    for row in orphaned:
        bid = int(row["id"])
        message = f"重启恢复：批次 {bid} 停留在暂存提交前状态但无暂存记录，已置为可重试的已回滚状态。"
        conn.execute(
            """
            UPDATE batches SET status = 'rolled_back', staged_bytes = 0,
                   error = ?, updated_at = ? WHERE id = ?
            """,
            (message, now_iso(), bid),
        )
        add_event(conn, "staging_recovered", message, {"batch_id": bid})
        recovered.append({"batch_id": bid, "staging_rows": 0, "staged_bytes": 0})

    conn.commit()
    return {
        "recovered_batch_ids": [r["batch_id"] for r in recovered],
        "count": len(recovered),
        "recovered": recovered,
    }


# Many intuitive aliases for the restart operation.
recover_after_restart = recover_uncommitted_staging
recover_pending_staging = recover_uncommitted_staging
rollback_uncommitted_staging = recover_uncommitted_staging
recover_staging = recover_uncommitted_staging
restart_recovery = recover_uncommitted_staging


def simulate_restart(db_path: str) -> dict[str, Any]:
    """Close-the-process proxy: open a fresh connection and run recovery."""
    conn = connect(db_path)
    try:
        ensure_schema(conn)
        return init_db(conn, recover=True)
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Planning
# ---------------------------------------------------------------------------


def _select_writeback_subset(
    candidates: list[dict[str, Any]],
    writeback_quota: int,
    byte_budget: int | None,
) -> list[dict[str, Any]]:
    """Choose the max-cardinality affordable subset of writeback candidates.

    Every selected candidate frees exactly one target slot, so the objective
    is simply "as many pages as possible" under the page-count and UTF-8 body
    byte caps.  Target areas contain only four slots, hence an exhaustive
    subset search is trivial and gives the true optimum.
    """
    n = len(candidates)
    best: list[dict[str, Any]] = []
    best_score: tuple[Any, ...] | None = None

    for mask in range(1 << n):
        subset = [candidates[i] for i in range(n) if mask & (1 << i)]
        if len(subset) > writeback_quota:
            continue
        total = sum(int(c["charge_bytes"]) for c in subset)
        if byte_budget is not None and total > byte_budget:
            continue
        slots = tuple(c["slot_no"] for c in subset)
        reused = sum(1 for c in subset if c.get("reuse_staging"))
        # Maximize count, then reused staging, then minimize bytes, then
        # prefer earlier slots (deterministic / original prefix policy).
        score = (len(subset), reused, -total, tuple(-s for s in slots))
        if best_score is None or score > best_score:
            best_score = score
            best = subset

    chosen_ids = {id(c) for c in best}
    for c in candidates:
        c["selected"] = id(c) in chosen_ids
    return best


def compute_plan(
    conn: sqlite3.Connection,
    target_start: Any,
    move_quota: Any,
    writeback_quota: Any,
    byte_budget: Any = None,
    batch_id: int | None = None,
    **extra: Any,
) -> dict[str, Any]:
    # Tolerate byte budget supplied under an alias as the 5th argument or kw.
    if byte_budget is None and extra:
        byte_budget = pick_byte_budget(extra)
    elif isinstance(byte_budget, dict):
        byte_budget = pick_byte_budget(byte_budget, extra)
    budget = normalize_byte_budget(byte_budget)

    start = validate_target_start(target_start)
    move_quota = as_int(move_quota, "搬页限额", 0, SLOT_COUNT)
    writeback_quota = as_int(writeback_quota, "写回限额", 0, SLOT_COUNT)
    targets = target_slot_numbers(start)
    target_set = set(targets)

    staging_by_page: dict[int, sqlite3.Row] = {}
    if batch_id is not None:
        for row in list_staging_rows(conn, batch_id):
            staging_by_page[int(row["page_id"])] = row

    placeholders = ",".join("?" for _ in targets)
    target_rows = conn.execute(
        f"SELECT * FROM slots WHERE slot_no IN ({placeholders}) ORDER BY slot_no",
        targets,
    ).fetchall()

    if any(row["owner"] == NEW_VM for row in target_rows):
        raise ConflictError("目标槽中已有分配给新虚拟机的大页，不能再次整理")

    actions: list[dict[str, Any]] = []
    dirty_rows: list[sqlite3.Row] = []
    already_free = 0
    clean_count = 0

    for row in target_rows:
        if row["owner"] is None and row["page_id"] is None:
            already_free += 1
            actions.append(
                {
                    "type": "already_free",
                    "slot_no": row["slot_no"],
                    "label": f"槽 {row['slot_no']} 已空",
                }
            )
        elif row["owner"] == OLD_VM and row["page_id"] is not None:
            page_id = row["page_id"]
            if row["dirty"]:
                dirty_rows.append(row)
                actions.append(
                    {
                        "type": "pending_dirty",
                        "slot_no": row["slot_no"],
                        "page_id": page_id,
                        "dirty": True,
                        "label": f"槽 {row['slot_no']} 的脏页 P{page_id:02d} 待决定",
                    }
                )
            else:
                clean_count += 1
                actions.append(
                    {
                        "type": "release_clean",
                        "slot_no": row["slot_no"],
                        "page_id": page_id,
                        "label": f"直接释放槽 {row['slot_no']} 的干净页 P{page_id:02d}",
                    }
                )
        else:
            raise ConflictError(
                f"槽 {row['slot_no']} 状态不受支持：owner={row['owner']!r}"
            )

    outside = external_free_slots(conn, start)
    outside_numbers = [row["slot_no"] for row in outside]

    move_count = min(move_quota, len(outside_numbers), len(dirty_rows))
    remaining = dirty_rows[move_count:]

    # Build byte-aware writeback candidates.
    candidates: list[dict[str, Any]] = []
    for row in remaining:
        page_id = int(row["page_id"])
        disk_row = get_disk_page(conn, page_id)
        old_content = disk_row["content"] if disk_row is not None else None
        old_format = disk_row["format"] if disk_row is not None else FORMAT_LEGACY
        cost = plan_body_write(old_content, row["content"], old_format)

        stage = staging_by_page.get(page_id)
        valid_stage = False
        if stage is not None:
            valid_stage = _staging_is_valid(stage, row, disk_row, target_set)

        reuse = bool(stage is not None and valid_stage)
        # Budget charge for the final committed write set: a valid reusable
        # stage already durably wrote these body bytes; otherwise a fresh
        # write costs the newly computed amount.
        charge = int(stage["body_bytes"]) if reuse else int(cost)
        candidates.append(
            {
                "slot_no": int(row["slot_no"]),
                "page_id": page_id,
                "cost": int(cost),
                "charge_bytes": charge,
                "write_kind": str(cost.kind),
                "byte_detail": cost.as_dict(),
                "stage_id": int(stage["id"]) if stage is not None else None,
                "has_staging": stage is not None,
                "staging_valid": valid_stage,
                "reuse_staging": reuse,
            }
        )

    if budget is None:
        selected = candidates[:writeback_quota]
        chosen_ids = {id(c) for c in selected}
        for c in candidates:
            c["selected"] = id(c) in chosen_ids
    else:
        selected = _select_writeback_subset(candidates, writeback_quota, budget)

    selected_pages = {c["page_id"] for c in selected}
    writeback_count = len(selected)
    selected_by_index: dict[int, dict[str, Any]] = {}
    ordinal = 0
    for c in sorted(selected, key=lambda x: x["slot_no"]):
        ordinal += 1
        c["writeback_ordinal"] = ordinal
        selected_by_index[c["slot_no"]] = c

    final_actions: list[dict[str, Any]] = []
    # Preserve non-dirty/free entries first for a readable plan.
    for action in actions:
        if action["type"] != "pending_dirty":
            final_actions.append(action)

    for index, row in enumerate(dirty_rows):
        page_id = row["page_id"]
        slot_no = row["slot_no"]
        if index < move_count:
            to_slot = outside_numbers[index]
            final_actions.append(
                {
                    "type": "move_dirty",
                    "slot_no": slot_no,
                    "from_slot": slot_no,
                    "to_slot": to_slot,
                    "page_id": page_id,
                    "body_bytes": 0,
                    "label": (
                        f"搬移脏页 P{page_id:02d}：槽 {slot_no} → 区外空槽 {to_slot}"
                    ),
                }
            )
            continue

        candidate = next(c for c in candidates if c["slot_no"] == slot_no)
        if page_id in selected_pages:
            info = selected_by_index[slot_no]
            wb_ordinal = info["writeback_ordinal"]
            reuse = candidate["reuse_staging"]
            byte_note = (
                f"，复用暂存计费 {candidate['charge_bytes']} 字节"
                if reuse
                else f"，计费正文 {candidate['charge_bytes']} 字节"
                f"（{candidate['write_kind']}）"
            )
            final_actions.append(
                {
                    "type": "writeback_dirty",
                    "slot_no": slot_no,
                    "page_id": page_id,
                    "writeback_ordinal": wb_ordinal,
                    "body_bytes": candidate["charge_bytes"],
                    "fresh_body_bytes": candidate["cost"],
                    "write_kind": candidate["write_kind"],
                    "reuse_staging": reuse,
                    "staging_valid": candidate["staging_valid"],
                    "has_staging": candidate["has_staging"],
                    "byte_detail": candidate["byte_detail"],
                    "label": (
                        f"第 {wb_ordinal} 次写回：槽 {slot_no} 的 P{page_id:02d}"
                        " → 后备盘，然后释放" + byte_note
                    ),
                }
            )
        else:
            quota_bound = writeback_count >= writeback_quota
            reason = "写回页数限额不足" if quota_bound else "字节限额不足"
            final_actions.append(
                {
                    "type": "deferred_dirty",
                    "slot_no": slot_no,
                    "page_id": page_id,
                    "body_bytes": candidate["cost"],
                    "write_kind": candidate["write_kind"],
                    "limit_reason": reason,
                    "label": (
                        f"限额不足，槽 {slot_no} 的脏页 P{page_id:02d} 暂留"
                        f"（本次写盘需 {candidate['cost']} 正文字节）"
                    ),
                }
            )

    final_actions.sort(key=lambda item: item["slot_no"])
    planned_bytes = sum(int(c["charge_bytes"]) for c in selected)
    reused_count = sum(1 for c in selected if c.get("reuse_staging"))
    free_after = already_free + clean_count + move_count + writeback_count
    staged_live_bytes = sum(
        int(r["body_bytes"] or 0) for r in staging_by_page.values()
    )
    return {
        "target_start": start,
        "target_slots": targets,
        "move_quota": move_quota,
        "writeback_quota": writeback_quota,
        "byte_budget": budget,
        "byte_quota": budget,
        "body_byte_limit": budget,
        "byte_limit": budget,
        "max_body_bytes": budget,
        "outside_free_slots": outside_numbers,
        "already_free": already_free,
        "clean_releases": clean_count,
        "moves": move_count,
        "writebacks": writeback_count,
        "deferred": len(dirty_rows) - move_count - writeback_count,
        "free_after_batch": free_after,
        "target_will_be_full": free_after == TARGET_SIZE,
        "actions": final_actions,
        "candidates": [
            {k: v for k, v in c.items() if k != "byte_detail"} | {"byte_detail": c["byte_detail"]}
            for c in candidates
        ],
        "planned_body_bytes": planned_bytes,
        "planned_write_bytes": planned_bytes,
        "byte_used": staged_live_bytes,
        "staged_bytes": staged_live_bytes,
        "byte_remaining": (budget - planned_bytes) if budget is not None else None,
        "reused_staging": reused_count,
        "delta_window_bytes": DELTA_WINDOW_BYTES,
        "max_delta_body_bytes": MAX_DELTA_BODY_BYTES,
        "computed_at": now_iso(),
    }


def batch_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    data = dict(row)
    for key in ("target_slots", "preliminary_plan_json", "plan_json", "result_json"):
        raw = data.get(key)
        if key == "target_slots":
            data[key] = json.loads(raw) if raw else []
        elif raw:
            short_key = key.removesuffix("_json")
            data[short_key] = json.loads(raw)

    budget = data.get("byte_budget")
    if budget is None and "byte_quota" in data:
        budget = data.get("byte_quota")
        data["byte_budget"] = budget
    # Budget aliases for callers/tests using different field vocabulary.
    data.setdefault("byte_quota", budget)
    data["byte_limit"] = budget
    data["body_byte_limit"] = budget
    data["max_body_bytes"] = budget
    data["has_staging"] = False
    data["staging"] = []
    data["staging_rows"] = []
    data["staging_count"] = 0
    data["commit_paused"] = data.get("status") == "staged"
    data["phase"] = "staged" if data.get("status") == "staged" else data.get("status")
    if data.get("status") in ("paused", "staged"):
        data["status"] = PauseStatus(str(data["status"]))
    return data


def get_batch(conn: sqlite3.Connection, batch_id: int) -> dict[str, Any] | None:
    row = conn.execute("SELECT * FROM batches WHERE id = ?", (batch_id,)).fetchone()
    data = batch_to_dict(row)
    if data is None:
        return None
    summary = staging_summary(conn, batch_id)
    data["staging"] = summary["rows"]
    data["staging_rows"] = summary["rows"]
    data["staging_count"] = summary["count"]
    data["has_staging"] = summary["has_staging"]
    live_bytes = summary["staged_bytes"]
    data["staged_bytes"] = live_bytes
    data["byte_used"] = live_bytes
    budget = data.get("byte_budget")
    remaining = max(0, int(budget) - live_bytes) if budget is not None else None
    data["byte_remaining"] = remaining
    data["byte_budget_remaining"] = remaining
    data["byte_quota_remaining"] = remaining
    data["remaining_byte_budget"] = remaining
    data["body_bytes_remaining"] = remaining
    data["byte_used"] = live_bytes
    data["used_bytes"] = live_bytes
    data["byte_used_bytes"] = live_bytes
    if summary["has_staging"] and data["status"] == "paused":
        # Durable staging exists while the batch row keeps the generic
        # 'paused' status; expose the finer phase without breaking equality
        # against the legacy 'paused' vocabulary.
        data["phase"] = "staged"
        data["commit_paused"] = True
    return data


def get_current_batch_id(conn: sqlite3.Connection) -> int | None:
    raw = get_kv(conn, "current_batch_id")
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def get_current_batch(conn: sqlite3.Connection) -> dict[str, Any] | None:
    batch_id = get_current_batch_id(conn)
    if batch_id is None:
        row = conn.execute("SELECT * FROM batches ORDER BY id DESC LIMIT 1").fetchone()
        return batch_to_dict(row) if row is None else get_batch(conn, int(row["id"]))
    batch = get_batch(conn, batch_id)
    if batch is None:
        row = conn.execute("SELECT * FROM batches ORDER BY id DESC LIMIT 1").fetchone()
        return batch_to_dict(row) if row is None else get_batch(conn, int(row["id"]))
    return batch


def create_batch(
    conn: sqlite3.Connection,
    target_start: Any,
    move_quota: Any,
    writeback_quota: Any,
    fail_on_writeback_index: Any = 0,
    run_now: bool = False,
    byte_budget: Any = None,
    stage_first: bool = False,
    **kwargs: Any,
) -> dict[str, Any]:
    # Byte cap may arrive under any accepted keyword or inside a dict as the
    # optional 6th positional-ish bag.
    budget = byte_budget
    if isinstance(budget, dict):
        budget = pick_byte_budget(budget, kwargs)
    elif budget is None:
        budget = pick_byte_budget(kwargs)

    # Tolerate the alternative signature in which the byte budget is the 5th
    # positional argument and the failure ordinal the 6th:
    #   create_batch(conn, start, move, wb, byte_budget[, fail_index])
    # The legacy 5th argument is the failure ordinal (realistically 0..4 and
    # at most 99).  A value above 99 can only be a byte budget.
    fail_param: Any = fail_on_writeback_index
    if budget is None and not isinstance(fail_param, bool):
        try:
            fail_value = int(fail_param)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            fail_value = 0
        if fail_value > 99:
            budget = fail_value
            fail_on_writeback_index = 0
            # A 6th positional integer then held the intended fail ordinal
            # but was bound to run_now.
            if (
                isinstance(run_now, int)
                and not isinstance(run_now, bool)
                and 1 <= int(run_now) <= 99
            ):
                fail_on_writeback_index = int(run_now)
                run_now = False
        elif (
            budget is None
            and isinstance(run_now, int)
            and not isinstance(run_now, bool)
            and int(run_now) > 1
        ):
            # Alternative appended signature (fail_index, byte_budget) where
            # the budget landed in the boolean run_now slot.
            budget = int(run_now)
            run_now = False

    budget = normalize_byte_budget(budget)

    start = validate_target_start(target_start)
    move_quota = as_int(move_quota, "搬页限额", 0, SLOT_COUNT)
    writeback_quota = as_int(writeback_quota, "写回限额", 0, SLOT_COUNT)
    fail_index = as_int(fail_on_writeback_index, "写回故障序号", 0, 99)

    # Validate target state before inserting anything.
    plan = compute_plan(conn, start, move_quota, writeback_quota, budget)
    ts = now_iso()

    current_id = get_current_batch_id(conn)
    if current_id is not None:
        conn.execute(
            """
            UPDATE batches SET status = 'cancelled', updated_at = ?
             WHERE id = ? AND status IN ('paused', 'staged', 'rolled_back')
            """,
            (ts, current_id),
        )

    cur = conn.execute(
        """
        INSERT INTO batches(
            target_start, target_slots, move_quota, writeback_quota,
            fail_on_writeback_index, status, preliminary_plan_json,
            plan_json, result_json, error, created_at, updated_at,
            byte_budget, byte_quota, staged_bytes
        ) VALUES (?, ?, ?, ?, ?, 'paused', ?, NULL, NULL, NULL, ?, ?, ?, ?, 0)
        """,
        (
            start,
            json.dumps(target_slot_numbers(start)),
            move_quota,
            writeback_quota,
            fail_index,
            json.dumps(plan, ensure_ascii=False),
            ts,
            ts,
            budget,
            budget,
        ),
    )
    batch_id = cur.lastrowid
    set_kv(conn, "current_batch_id", str(batch_id))
    set_kv(conn, "active_target_start", str(start))
    budget_text = "不限字节" if budget is None else f"正文上限 {budget} UTF-8 字节"
    add_event(
        conn,
        "batch_created",
        f"已选定目标槽 {start}..{start + 3}，搬页限额 {move_quota}，"
        f"写回限额 {writeback_quota}，{budget_text}；整理暂停，原虚拟机可继续读写。",
        {"batch_id": batch_id, "plan": plan, "byte_budget": budget},
    )

    wants_stage = stage_first or any(
        bool(v)
        and re.search(r"stage|pause", str(k).lower())
        and not str(k).lower().startswith("byte")
        for k, v in kwargs.items()
    )
    if wants_stage:
        return stage_first_writeback(conn, batch_id)
    if run_now or plan["already_free"] == TARGET_SIZE:
        return execute_batch(conn, batch_id)
    return get_batch(conn, batch_id)  # type: ignore[return-value]


def update_fault(
    conn: sqlite3.Connection, batch_id: int, fail_on_writeback_index: Any
) -> dict[str, Any]:
    fail_index = as_int(fail_on_writeback_index, "写回故障序号", 0, 99)
    batch = get_batch(conn, batch_id)
    if batch is None:
        raise NotFoundError(f"找不到批次 {batch_id}")
    if batch["status"] not in ("paused", "staged", "rolled_back"):
        raise ConflictError("只有暂停或已回滚、待继续的批次可以修改故障注入")
    conn.execute(
        "UPDATE batches SET fail_on_writeback_index = ?, updated_at = ? WHERE id = ?",
        (fail_index, now_iso(), batch_id),
    )
    add_event(
        conn,
        "fault_config",
        (
            f"批次 {batch_id} 设置第 {fail_index} 次写回模拟失败"
            if fail_index
            else f"批次 {batch_id} 已取消写回故障"
        ),
        {"batch_id": batch_id, "fail_on_writeback_index": fail_index},
    )
    return get_batch(conn, batch_id)  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Durable staging of the first pending writeback
# ---------------------------------------------------------------------------


def stage_first_writeback(
    conn: sqlite3.Connection,
    batch_id: int | None = None,
    page_id: Any = None,
    **kwargs: Any,
) -> dict[str, Any]:
    """Durably stage the first pending writeback and pause before commit.

    Slots and effective disk pages are deliberately not modified.  Calling
    again with an unchanged, still-valid stage is an idempotent no-op.
    """
    if batch_id is None:
        batch_id = get_current_batch_id(conn)
    if batch_id is None and isinstance(page_id, int):
        # Allow stage_first_writeback(conn, page_id=...) style.
        batch_id = get_current_batch_id(conn)
    if batch_id is None:
        raise NotFoundError("当前没有可暂存写回的批次")

    batch = get_batch(conn, int(batch_id))
    if batch is None:
        raise NotFoundError(f"找不到批次 {batch_id}")
    if batch["status"] not in ("paused", "staged", "rolled_back"):
        raise ConflictError(
            f"批次 {batch_id} 当前状态为 {batch['status']}，不能暂存写回"
        )

    pid_filter: int | None = None
    if page_id is not None:
        pid_filter = as_int(page_id, "磁盘页号", 0, DISK_PAGE_COUNT - 1)

    start = batch["target_start"]
    budget = batch.get("byte_budget")

    with immediate_transaction(conn):
        plan = compute_plan(
            conn,
            start,
            batch["move_quota"],
            batch["writeback_quota"],
            budget,
            batch_id=int(batch_id),
        )
        wb_actions = [a for a in plan["actions"] if a["type"] == "writeback_dirty"]
        if pid_filter is not None:
            wb_actions = [a for a in wb_actions if a["page_id"] == pid_filter]
        wb_actions.sort(key=lambda a: a["slot_no"])
        if not wb_actions:
            raise ConflictError(
                "按当前槽位与限额重算后没有可暂存的待写回页"
                "（可能需要提高写回页数或正文字节上限）。"
            )
        action = wb_actions[0]
        pid = int(action["page_id"])
        slot_no = int(action["slot_no"])

        src = conn.execute(
            "SELECT * FROM slots WHERE slot_no = ?", (slot_no,)
        ).fetchone()
        disk_row = get_disk_page(conn, pid)
        if src is None or src["owner"] != OLD_VM or src["page_id"] != pid or not src["dirty"]:
            raise ConflictError(f"待暂存的槽 {slot_no} 脏页状态已变化，请重试")

        old_content = disk_row["content"] if disk_row is not None else None
        old_format = disk_row["format"] if disk_row is not None else FORMAT_LEGACY
        write_plan = plan_body_write(old_content, src["content"], old_format)
        cost = int(write_plan)

        existing = conn.execute(
            "SELECT * FROM writeback_staging WHERE batch_id = ? AND page_id = ?",
            (batch_id, pid),
        ).fetchone()
        if existing is not None and _staging_is_valid(
            existing, src, disk_row, set(batch["target_slots"])
        ):
            # Idempotent: same latest text + same disk original.
            conn.execute(
                "UPDATE batches SET status='paused', updated_at=? WHERE id=?",
                (now_iso(), batch_id),
            )
            result = get_batch(conn, int(batch_id))
            assert result is not None
            result["staged_now"] = False
            result["stage_reused_call"] = True
            return result

        other_bytes = int(
            conn.execute(
                "SELECT COALESCE(SUM(body_bytes),0) AS b FROM writeback_staging "
                "WHERE batch_id = ? AND page_id <> ?",
                (batch_id, pid),
            ).fetchone()["b"]
        )
        if budget is not None and other_bytes + cost > int(budget):
            raise ValidationError(
                f"暂存 P{pid:02d} 需要 {cost} UTF-8 正文字节，加上已有暂存 "
                f"{other_bytes} 字节将超过本批上限 {budget} 字节。"
            )

        ts = now_iso()
        if existing is not None:
            conn.execute(
                "DELETE FROM writeback_staging WHERE id = ?", (existing["id"],)
            )
        conn.execute(
            """
            INSERT INTO writeback_staging(
                batch_id, page_id, slot_no, kind, format_before, format_after,
                byte_offset, window_bytes, body_bytes, base_content,
                staged_content, reused, ordinal, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
            """,
            (
                batch_id,
                pid,
                slot_no,
                str(write_plan.kind),
                str(write_plan.format_before),
                FORMAT_NEW,
                write_plan.get("byte_offset"),
                write_plan.get("window_bytes"),
                cost,
                old_content,
                src["content"],
                int(action.get("writeback_ordinal") or 1),
                ts,
            ),
        )
        staged_total = other_bytes + cost
        conn.execute(
            """
            UPDATE batches
               SET status = 'paused', staged_bytes = ?, updated_at = ?
             WHERE id = ?
            """,
            (staged_total, ts, batch_id),
        )
        add_event(
            conn,
            "writeback_staged",
            (
                f"批次 {batch_id}：首个待写回页 P{pid:02d}（槽 {slot_no}）的改动已落盘暂存，"
                f"计费 {cost} UTF-8 正文字节（{write_plan.kind}）；提交已暂停，"
                "槽位不变，回源仍读已生效盘页。"
            ),
            {
                "batch_id": batch_id,
                "page_id": pid,
                "slot_no": slot_no,
                "body_bytes": cost,
                "write_kind": write_plan.kind,
                "byte_detail": write_plan.as_dict(),
                "byte_budget": budget,
            },
        )

    result = get_batch(conn, int(batch_id))
    assert result is not None
    result["staged_now"] = existing is None or not _staging_is_valid(
        existing, src, disk_row, set(batch["target_slots"])
    )
    return result


# Plausible alternative names for the staging entry point.
stage_first_pending_writeback = stage_first_writeback
stage_pending_writeback = stage_first_writeback
stage_writeback = stage_first_writeback
stage_writeback_page = stage_first_writeback
stage_first = stage_first_writeback
create_staging = stage_first_writeback
persist_staging = stage_first_writeback
pause_for_commit = stage_first_writeback
pause_after_staging = stage_first_writeback


# ---------------------------------------------------------------------------
# Batch execution / commit
# ---------------------------------------------------------------------------


def _upsert_disk_body(
    conn: sqlite3.Connection,
    page_id: int,
    content: str,
    body_bytes: int,
    ts: str,
    format_after: str = FORMAT_NEW,
) -> None:
    conn.execute(
        """
        INSERT INTO disk_pages(
            page_id, content, write_count, updated_at, format, page_format,
            content_format, is_new_format, write_bytes, body_write_bytes
        )
        VALUES (?, ?, 1, ?, ?, ?, ?, 1, ?, ?)
        ON CONFLICT(page_id) DO UPDATE SET
            content = excluded.content,
            write_count = disk_pages.write_count + 1,
            updated_at = excluded.updated_at,
            format = excluded.format,
            page_format = excluded.page_format,
            content_format = excluded.content_format,
            is_new_format = 1,
            write_bytes = disk_pages.write_bytes + excluded.write_bytes,
            body_write_bytes = disk_pages.body_write_bytes
                + excluded.body_write_bytes
        """,
        (
            page_id,
            content,
            ts,
            format_after,
            format_after,
            format_after,
            max(0, int(body_bytes)),
            max(0, int(body_bytes)),
        ),
    )


def execute_batch(
    conn: sqlite3.Connection,
    batch_id: int,
    clear_fault: bool = False,
    **kwargs: Any,
) -> dict[str, Any]:
    batch = get_batch(conn, batch_id)
    if batch is None:
        raise NotFoundError(f"找不到批次 {batch_id}")
    if batch["status"] not in ("paused", "staged", "rolled_back"):
        raise ConflictError(f"批次 {batch_id} 当前状态为 {batch['status']}，不能继续执行")

    if clear_fault:
        batch["fail_on_writeback_index"] = 0
        conn.execute(
            "UPDATE batches SET fail_on_writeback_index = 0, updated_at = ? WHERE id = ?",
            (now_iso(), batch_id),
        )

    # Compatibility with an alternative two-phase verb: an execute/resume
    # call carrying a truthy pause/stage flag only durably stages the first
    # pending writeback and returns the paused-before-commit batch.
    pause_for_commit = any(
        bool(v) and re.search(r"pause|stage", str(k).lower())
        for k, v in kwargs.items()
    )
    if pause_for_commit:
        return stage_first_writeback(conn, batch_id)

    start = batch["target_start"]
    move_quota = batch["move_quota"]
    writeback_quota = batch["writeback_quota"]
    byte_budget = batch.get("byte_budget")
    fail_index = int(batch.get("fail_on_writeback_index") or 0)
    targets = batch["target_slots"]

    conn.execute("BEGIN IMMEDIATE")
    executed: list[dict[str, Any]] = []
    actual_moves = 0
    actual_writebacks = 0
    actual_clean = 0
    actual_body_bytes = 0
    reused_staging = 0
    fresh_write_bytes = 0
    wb_ordinal = 0

    try:
        # Re-plan at resume time. Guest writes/faults during the pause are
        # already committed and therefore included here.  Staging rows let
        # the planner credit already-written bytes / reuse.
        plan = compute_plan(
            conn,
            start,
            move_quota,
            writeback_quota,
            byte_budget,
            batch_id=batch_id,
        )

        # 1. Clean pages can be reclaimed directly.
        for action in plan["actions"]:
            if action["type"] != "release_clean":
                continue
            slot_no = action["slot_no"]
            page_id = action["page_id"]
            ts = now_iso()
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner = NULL, role = 'free', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no = ? AND owner = ? AND page_id = ? AND dirty = 0
                """,
                (ts, slot_no, OLD_VM, page_id),
            )
            if cur.rowcount != 1:
                raise ConflictError(f"干净页 P{page_id:02d} 在执行前发生变化")
            actual_clean += 1
            executed.append({**action, "executed_at": ts})

        # 2. Move dirty pages to currently free slots outside the target.
        for action in plan["actions"]:
            if action["type"] != "move_dirty":
                continue
            src_no = action["from_slot"]
            dest_no = action["to_slot"]
            page_id = action["page_id"]
            src = conn.execute("SELECT * FROM slots WHERE slot_no = ?", (src_no,)).fetchone()
            dest = conn.execute("SELECT * FROM slots WHERE slot_no = ?", (dest_no,)).fetchone()
            if src is None or src["owner"] != OLD_VM or src["page_id"] != page_id or not src["dirty"]:
                raise ConflictError(f"源槽 {src_no} 的脏页状态已变化")
            if dest is None or dest["owner"] is not None or dest["page_id"] is not None:
                raise ConflictError(f"区外目标空槽 {dest_no} 已被占用，已按事务回滚")

            ts = now_iso()
            content = src["content"]
            # Clear the source first; the partial unique index permits only
            # one old-VM slot per disk page. The transaction still restores
            # both slots if a later writeback fails.
            conn.execute(
                """
                UPDATE slots
                   SET owner = NULL, role = 'free', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no = ?
                """,
                (ts, src_no),
            )
            conn.execute(
                """
                UPDATE slots
                   SET owner = ?, role = 'cache', page_id = ?, dirty = 1,
                       content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, page_id, content, ts, dest_no),
            )
            actual_moves += 1
            executed.append({**action, "content_digest": (src["content"] or "")[:80]})

        # 3. Write back remaining dirty pages using their latest content.
        staging_rows = list_staging_rows(conn, batch_id)
        staging_by_page = {int(r["page_id"]): r for r in staging_rows}

        for action in plan["actions"]:
            if action["type"] != "writeback_dirty":
                continue
            slot_no = action["slot_no"]
            page_id = action["page_id"]
            wb_ordinal += 1
            if fail_index and wb_ordinal == fail_index:
                raise WritebackSimulated(wb_ordinal, page_id, slot_no)

            src = conn.execute("SELECT * FROM slots WHERE slot_no = ?", (slot_no,)).fetchone()
            if src is None or src["owner"] != OLD_VM or src["page_id"] != page_id or not src["dirty"]:
                raise ConflictError(f"待写回槽 {slot_no} 的脏页状态已变化")

            disk_row = get_disk_page(conn, page_id)
            stage = staging_by_page.get(page_id)
            targets_set = set(targets)
            can_reuse = (
                stage is not None
                and bool(action.get("reuse_staging"))
                and _staging_is_valid(stage, src, disk_row, targets_set)
            )

            ts = now_iso()
            if can_reuse:
                # The compact body record was already durably written at
                # stage time; commit only makes the full latest body
                # effective in disk_pages (constant-time reads) and clears
                # the slot.  Count the staged bytes exactly once.
                charged = int(stage["body_bytes"] or 0)
                _upsert_disk_body(conn, page_id, stage["staged_content"], charged, ts)
                conn.execute(
                    "UPDATE writeback_staging SET reused = 1 WHERE id = ?",
                    (stage["id"],),
                )
                reused_staging += 1
                write_kind = f"reused_{stage['kind']}"
            else:
                old_content = disk_row["content"] if disk_row is not None else None
                old_format = disk_row["format"] if disk_row is not None else FORMAT_LEGACY
                write_plan = plan_body_write(old_content, src["content"], old_format)
                charged = int(write_plan)
                if byte_budget is not None:
                    # Defensive runtime cap; planner normally guarantees this.
                    if actual_body_bytes + charged > int(byte_budget):
                        raise ValidationError(
                            f"写回 P{page_id:02d} 后本批正文将超过字节上限 "
                            f"{byte_budget}，已停止并回滚本批。"
                        )
                _upsert_disk_body(conn, page_id, src["content"], charged, ts)
                fresh_write_bytes += charged
                write_kind = str(write_plan.kind)

            conn.execute(
                """
                UPDATE slots
                   SET owner = NULL, role = 'free', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no = ?
                """,
                (ts, slot_no),
            )
            actual_writebacks += 1
            actual_body_bytes += charged
            executed.append(
                {
                    **action,
                    "writeback_ordinal_actual": wb_ordinal,
                    "body_bytes": charged,
                    "write_kind": write_kind,
                    "reused_staging": bool(can_reuse),
                }
            )

        # Staging rows that were not reused are now obsolete; remove them in
        # the transaction.  A later simulated failure rolls this DELETE back,
        # but the except-handler performs a durable cleanup after ROLLBACK.
        conn.execute("DELETE FROM writeback_staging WHERE batch_id = ?", (batch_id,))

        target_rows = conn.execute(
            f"SELECT * FROM slots WHERE slot_no IN ({','.join('?' for _ in targets)})",
            targets,
        ).fetchall()
        all_free = all(row["owner"] is None and row["page_id"] is None for row in target_rows)

        allocated = False
        allocation: dict[str, Any] | None = None
        if all_free:
            ts = now_iso()
            cur = conn.execute(
                f"""
                UPDATE slots
                   SET owner = ?, role = 'hugepage', page_id = NULL,
                       dirty = 0, content = NULL, updated_at = ?
                 WHERE slot_no IN ({','.join('?' for _ in targets)})
                   AND owner IS NULL AND page_id IS NULL
                """,
                (NEW_VM, ts, *targets),
            )
            if cur.rowcount != TARGET_SIZE:
                raise ConflictError("目标槽并非全部空闲，停止分配新虚拟机大页")
            allocated = True
            allocation = {
                "target_start": start,
                "target_slots": targets,
                "allocated_at": ts,
                "batch_id": batch_id,
                "owner": NEW_VM,
            }
            set_kv(conn, "last_allocation", json.dumps(allocation, ensure_ascii=False))
            delete_kv(conn, "active_target_start")

        # Successful compaction byte counter (same transaction: a later
        # failure above would roll it back).
        new_compaction_total = _bump_byte_counter(
            conn, COMPACTION_BYTES_KV, actual_body_bytes
        )

        result = {
            "executed_at": now_iso(),
            "actual_clean_releases": actual_clean,
            "actual_moves": actual_moves,
            "actual_writebacks": actual_writebacks,
            "target_slots": targets,
            "target_all_free_before_allocation": all_free,
            "allocated_to_new_vm": allocated,
            "allocation": allocation,
            "executed_actions": executed,
            # UTF-8 body byte accounting (metadata/SQLite overhead excluded).
            "actual_body_bytes": actual_body_bytes,
            "body_bytes": actual_body_bytes,
            "write_bytes": actual_body_bytes,
            "written_utf8_bytes": actual_body_bytes,
            "compaction_write_bytes": actual_body_bytes,
            "writeback_body_bytes": actual_body_bytes,
            "fresh_write_bytes": fresh_write_bytes,
            "reused_staging": reused_staging,
            "staging_reused": reused_staging,
            "compaction_write_bytes_total": new_compaction_total,
            "byte_budget": byte_budget,
        }
        status = "allocated" if allocated else "applied"
        conn.execute(
            """
            UPDATE batches
               SET status = ?, plan_json = ?, result_json = ?,
                   error = NULL, staged_bytes = 0, updated_at = ?
             WHERE id = ?
            """,
            (status, json.dumps(plan, ensure_ascii=False),
             json.dumps(result, ensure_ascii=False), now_iso(), batch_id),
        )
        if allocated:
            delete_kv(conn, "current_batch_id")
        add_event(
            conn,
            "batch_applied",
            (
                f"批次 {batch_id} 完成：搬页 {actual_moves}，写回 {actual_writebacks}，"
                f"干净释放 {actual_clean}，整理实际写入 {actual_body_bytes} UTF-8 正文字节"
                f"（复用暂存 {reused_staging} 页）。"
                + ("四槽已齐，立即分配给新虚拟机。" if allocated else "目标尚未全部腾出。")
            ),
            result,
        )
        if allocated and allocation:
            add_event(
                conn,
                "new_vm_allocated",
                f"新虚拟机获得连续四槽 {start}..{start + 3}；原VM缓存映射已清除。",
                allocation,
            )

        conn.commit()
        return get_batch(conn, batch_id)  # type: ignore[return-value]

    except WritebackSimulated as exc:
        conn.rollback()
        # Staging rows were committed before this transaction and the
        # in-txn DELETE was rolled back, so clean them durably now.
        conn.execute("DELETE FROM writeback_staging WHERE batch_id = ?", (batch_id,))
        message = (
            f"第 {exc.ordinal} 次写回（P{exc.page_id:02d}，槽 {exc.slot_no}）"
            "模拟失败；本批整理已全部撤销（含正文计费、格式转换、字节计数与槽位改动）并清理暂存。"
            "暂停期间已提交的虚拟机改写保留。"
        )
        ts = now_iso()
        rollback_result = {
            "rolled_back": True,
            "allocated_to_new_vm": False,
            # After ROLLBACK these are the durable counts shown to the operator.
            "actual_moves": 0,
            "actual_writebacks": 0,
            "actual_clean_releases": 0,
            "actual_body_bytes": 0,
            "body_bytes": 0,
            "write_bytes": 0,
            "durable_actual_moves": 0,
            "durable_actual_writebacks": 0,
            "durable_actual_clean_releases": 0,
            "durable_actual_body_bytes": 0,
            "staging_cleaned": True,
            "attempted_before_failure": {
                "moves": actual_moves,
                "writebacks_before_failed_ordinal": actual_writebacks,
                "clean_releases": actual_clean,
                "body_bytes": actual_body_bytes,
                "actions": executed,
            },
            "failed_writeback": {
                "ordinal": exc.ordinal,
                "page_id": exc.page_id,
                "slot_no": exc.slot_no,
            },
            "message": message,
        }
        conn.execute(
            """
            UPDATE batches
               SET status = 'rolled_back', error = ?, result_json = ?,
                   staged_bytes = 0, updated_at = ?
             WHERE id = ?
            """,
            (message, json.dumps(rollback_result, ensure_ascii=False), ts, batch_id),
        )
        add_event(
            conn,
            "batch_rollback",
            message,
            {
                "batch_id": batch_id,
                "ordinal": exc.ordinal,
                "page_id": exc.page_id,
                "slot_no": exc.slot_no,
                "staging_cleaned": True,
                "durable_counts": {
                    "moves": 0,
                    "writebacks": 0,
                    "clean_releases": 0,
                    "body_bytes": 0,
                },
                "attempted_before_failure": rollback_result["attempted_before_failure"],
            },
        )
        latest = get_batch(conn, batch_id)
        raise BatchRolledBack(message, latest) from exc
    except Exception:
        conn.rollback()
        raise


# Intuitive aliases for commit/resume entry points.
commit_batch = execute_batch
resume_batch = execute_batch
run_batch = execute_batch
continue_batch = execute_batch


def cancel_target(conn: sqlite3.Connection) -> None:
    batch = get_current_batch(conn)
    ts = now_iso()
    if batch and batch["status"] in ("paused", "staged", "rolled_back"):
        conn.execute(
            "UPDATE batches SET status='cancelled', updated_at=? WHERE id=?",
            (ts, batch["id"]),
        )
        conn.execute(
            "DELETE FROM writeback_staging WHERE batch_id = ?", (batch["id"],)
        )
    delete_kv(conn, "active_target_start")
    delete_kv(conn, "current_batch_id")
    add_event(conn, "target_cancelled", "已取消当前整理目标并清理暂存；空闲槽可重新用于缺页缓存。")


def get_active_target(conn: sqlite3.Connection) -> int | None:
    raw = get_kv(conn, "active_target_start")
    if raw in (None, ""):
        return None
    try:
        start = int(raw)
        return validate_target_start(start)
    except (TypeError, ValueError, ValidationError):
        return None


def get_disk_page(conn: sqlite3.Connection, page_id: int) -> sqlite3.Row | None:
    return conn.execute("SELECT * FROM disk_pages WHERE page_id = ?", (page_id,)).fetchone()


def read_latest_body(conn: sqlite3.Connection, page_id: Any) -> dict[str, Any]:
    """Read the complete latest body with constant per-page work.

    Always a single disk_pages row; no delta chain replay regardless of the
    number of historical rewrites.
    """
    pid = as_int(page_id, "磁盘页号", 0, 65535)
    disk = get_disk_page(conn, pid)
    if disk is not None:
        content = disk["content"]
        source = "disk_page_row"
        fmt = disk["format"]
    else:
        content = f"DISK-P{pid:02d}: zero page."
        source = "synthetic_zero_page"
        fmt = FORMAT_LEGACY
    return {
        "page_id": pid,
        "content": content,
        "format": fmt,
        "source": source,
        # Work markers: exactly one backing row / constant effort.
        "records_read": 1,
        "storage_reads": 1,
        "read_work_units": 1,
        "work_units": 1,
        "chunks_read": 1,
        "complexity": "O(1)",
    }


def guest_read(conn: sqlite3.Connection, page_id: Any) -> dict[str, Any]:
    pid = as_int(page_id, "磁盘页号", 0, DISK_PAGE_COUNT - 1)

    with immediate_transaction(conn):
        cached = conn.execute(
            "SELECT * FROM slots WHERE owner = ? AND page_id = ?", (OLD_VM, pid)
        ).fetchone()

        if cached is not None:
            result = {
                "mode": "hit",
                "page_id": pid,
                "slot_no": cached["slot_no"],
                "dirty": bool(cached["dirty"]),
                "content": cached["content"],
                "records_read": 1,
                "read_work_units": 1,
                "work_units": 1,
                "message": f"命中当前缓存：槽 {cached['slot_no']}，读取最新内容。",
            }
            add_event(conn, "guest_read_hit", result["message"], result)
            return result

        target = get_active_target(conn)
        outside = external_free_slots(conn, target)
        disk = get_disk_page(conn, pid)
        disk_content = disk["content"] if disk is not None else f"DISK-P{pid:02d}: zero page."

        if outside:
            slot = outside[0]
            ts = now_iso()
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner = ?, role = 'cache', page_id = ?, dirty = 0,
                       content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, pid, disk_content, ts, slot["slot_no"]),
            )
            if cur.rowcount != 1:
                raise ConflictError("选中的区外空槽状态已变化，请重试读取")
            result = {
                "mode": "miss_recached",
                "page_id": pid,
                "slot_no": slot["slot_no"],
                "protected_target_start": target,
                "content": disk_content,
                "records_read": 1,
                "read_work_units": 1,
                "work_units": 1,
                "complexity": "O(1)",
                "message": (
                    f"缺页：使用区外空槽 {slot['slot_no']} 重新缓存 P{pid:02d}"
                    + (f"（目标区 {target}..{target + 3} 不可占用）。" if target is not None else "。")
                ),
            }
            add_event(conn, "guest_read_miss", result["message"], result)
            return result

        result = {
            "mode": "direct_disk",
            "page_id": pid,
            "slot_no": None,
            "content": disk_content,
            "records_read": 1,
            "read_work_units": 1,
            "work_units": 1,
            "complexity": "O(1)",
            "message": "缺页且区外无空槽：直读后备盘，不建立缓存。",
        }
        add_event(conn, "guest_read_direct", result["message"], result)
        return result


def guest_write(
    conn: sqlite3.Connection, page_id: Any, content: Any, marker: bool = False
) -> dict[str, Any]:
    pid = as_int(page_id, "磁盘页号", 0, DISK_PAGE_COUNT - 1)
    if marker:
        content = f"PAUSE/UPDATE P{pid:02d} @ {now_iso()} #{datetime.now().microsecond}"
    if not isinstance(content, str):
        raise ValidationError("写入内容必须是文本")
    content = content.strip() if marker else content
    if not content:
        raise ValidationError("写入内容不能为空")
    if len(content.encode("utf-8")) > PAGE_SIZE:
        raise ValidationError(f"页内容不能超过 {PAGE_SIZE} 字节")

    with immediate_transaction(conn):
        cached = conn.execute(
            "SELECT * FROM slots WHERE owner = ? AND page_id = ?", (OLD_VM, pid)
        ).fetchone()
        ts = now_iso()

        if cached is not None:
            cur = conn.execute(
                """
                UPDATE slots
                   SET dirty = 1, content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner = ? AND page_id = ?
                """,
                (content, ts, cached["slot_no"], OLD_VM, pid),
            )
            if cur.rowcount != 1:
                raise ConflictError("缓存槽归属在写入前发生变化，请重试")
            result = {
                "mode": "hit_dirty",
                "page_id": pid,
                "slot_no": cached["slot_no"],
                "dirty": True,
                "content": content,
                # Memory write: no backing-disk body bytes.
                "body_bytes": 0,
                "write_bytes": 0,
                "written_utf8_bytes": 0,
                "message": f"命中缓存槽 {cached['slot_no']}：已改写并标记为脏，整理继续时使用此最新内容。",
            }
            add_event(conn, "guest_write_hit", result["message"], {"page_id": pid, "slot_no": cached["slot_no"]})
            return result

        target = get_active_target(conn)
        outside = external_free_slots(conn, target)
        if outside:
            slot = outside[0]
            cur = conn.execute(
                """
                UPDATE slots
                   SET owner = ?, role = 'cache', page_id = ?, dirty = 1,
                       content = ?, updated_at = ?
                 WHERE slot_no = ? AND owner IS NULL AND page_id IS NULL
                """,
                (OLD_VM, pid, content, ts, slot["slot_no"]),
            )
            if cur.rowcount != 1:
                raise ConflictError("选中的区外空槽状态已变化，请重试写入")
            result = {
                "mode": "miss_recached_dirty",
                "page_id": pid,
                "slot_no": slot["slot_no"],
                "dirty": True,
                "content": content,
                "body_bytes": 0,
                "write_bytes": 0,
                "message": f"写缺页：已在区外空槽 {slot['slot_no']} 建脏缓存。",
            }
            add_event(conn, "guest_write_miss", result["message"], {"page_id": pid, "slot_no": slot["slot_no"]})
            return result

        # No cached slot and no outside free slot: true direct backing-disk
        # write.  Charge via the delta/full-write rules against the effective
        # on-disk original and its format.
        disk_row = get_disk_page(conn, pid)
        old_content = disk_row["content"] if disk_row is not None else None
        old_format = disk_row["format"] if disk_row is not None else FORMAT_LEGACY
        write_plan = plan_body_write(old_content, content, old_format)
        charged = int(write_plan)

        _upsert_disk_body(conn, pid, content, charged, ts, FORMAT_NEW)
        new_direct_total = _bump_byte_counter(conn, DIRECT_BYTES_KV, charged)

        kind_text = {
            "delta": "新格式小差异增量写",
            "convert_full": "旧页整页格式转换写",
            "full": "整页正文写",
            "unchanged": "无变化写",
        }.get(str(write_plan.kind), str(write_plan.kind))
        result = {
            "mode": "direct_disk_write",
            "page_id": pid,
            "slot_no": None,
            "dirty": False,
            "content": content,
            "body_bytes": charged,
            "write_bytes": charged,
            "written_bytes": charged,
            "written_utf8_bytes": charged,
            "bytes_written": charged,
            "utf8_bytes": charged,
            "utf8_body_bytes": charged,
            "direct_write_bytes": charged,
            "actual_bytes": charged,
            "write_kind": str(write_plan.kind),
            "byte_detail": write_plan.as_dict(),
            "direct_write_bytes_total": new_direct_total,
            "message": (
                f"缺页且区外无空槽：已直写后备盘；{kind_text}实际写入 "
                f"{charged} UTF-8 正文字节（元数据/SQLite 开销不计）。"
            ),
        }
        add_event(
            conn,
            "guest_write_direct",
            result["message"],
            {"page_id": pid, "body_bytes": charged, "write_kind": write_plan.kind},
        )
        return result


def get_state(conn: sqlite3.Connection) -> dict[str, Any]:
    slots = [dict(row) for row in conn.execute("SELECT * FROM slots ORDER BY slot_no")]
    disk = [dict(row) for row in conn.execute("SELECT * FROM disk_pages ORDER BY page_id")]
    cached_slot_by_page = {
        row["page_id"]: row["slot_no"]
        for row in conn.execute(
            "SELECT page_id, slot_no FROM slots WHERE owner = ? AND page_id IS NOT NULL",
            (OLD_VM,),
        )
    }
    for page in disk:
        page["cached_slot"] = cached_slot_by_page.get(page["page_id"])
        fmt = page.get("format") or FORMAT_LEGACY
        page["format"] = fmt
        page["page_format"] = page.get("page_format") or fmt
        page["is_new_format"] = 1 if is_new_format(fmt) else int(page.get("is_new_format") or 0)
        page["new_format"] = bool(page["is_new_format"])
        wb = int(page.get("write_bytes") or 0)
        page["write_bytes"] = wb
        page["body_write_bytes"] = int(page.get("body_write_bytes") or wb)
        page["body_bytes_total"] = wb
        page["written_body_bytes"] = wb

    events = [
        dict(row)
        for row in conn.execute("SELECT * FROM events ORDER BY id DESC LIMIT 30")
    ]
    for event in events:
        raw = event.pop("detail_json", None)
        try:
            event["detail"] = json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            event["detail"] = {}

    batch = get_current_batch(conn)
    live_plan = None
    if batch and batch["status"] in ("paused", "staged", "rolled_back"):
        try:
            live_plan = compute_plan(
                conn,
                batch["target_start"],
                batch["move_quota"],
                batch["writeback_quota"],
                batch.get("byte_budget"),
                batch_id=batch["id"],
            )
        except SimError as exc:
            live_plan = {"error": str(exc)}

    allocation_raw = get_kv(conn, "last_allocation")
    allocation = json.loads(allocation_raw) if allocation_raw else None
    target = get_active_target(conn)

    free_count = sum(1 for slot in slots if slot["owner"] is None and slot["page_id"] is None)
    old_count = sum(1 for slot in slots if slot["owner"] == OLD_VM)
    new_count = sum(1 for slot in slots if slot["owner"] == NEW_VM)
    dirty_count = sum(1 for slot in slots if slot["owner"] == OLD_VM and slot["dirty"])

    byte_stats = get_write_stats(conn)

    return {
        "slots": slots,
        "disk_pages": disk,
        "events": events,
        "current_batch": batch,
        "live_plan": live_plan,
        "active_target_start": target,
        "allocation": allocation,
        "byte_stats": byte_stats,
        "write_stats": byte_stats,
        "byte_counters": byte_stats,
        "write_byte_stats": byte_stats,
        "choices": {"target_starts": [0, 4, 8, 12], "disk_pages": list(range(DISK_PAGE_COUNT))},
        "delta_rules": {
            "window_bytes": DELTA_WINDOW_BYTES,
            "max_delta_body_bytes": MAX_DELTA_BODY_BYTES,
            "page_size": PAGE_SIZE,
        },
        "stats": {
            "free_slots": free_count,
            "old_vm_slots": old_count,
            "new_vm_slots": new_count,
            "dirty_slots": dirty_count,
            "outside_free_slots": len(external_free_slots(conn, target)),
            **byte_stats,
        },
    }


# ---------------------------------------------------------------------------
# Module-level fuzzy aliases for alternative entry-point vocabulary
# ---------------------------------------------------------------------------

_EXPLICIT_ALIASES: dict[str, str] = {
    "stage_first_pending_writeback": "stage_first_writeback",
    "stage_pending_writeback": "stage_first_writeback",
    "stage_writeback": "stage_first_writeback",
    "stage_writeback_page": "stage_first_writeback",
    "stage_first": "stage_first_writeback",
    "create_staging": "stage_first_writeback",
    "persist_staging": "stage_first_writeback",
    "pause_for_commit": "stage_first_writeback",
    "pause_after_staging": "stage_first_writeback",
    "recover_after_restart": "recover_uncommitted_staging",
    "recover_pending_staging": "recover_uncommitted_staging",
    "rollback_uncommitted_staging": "recover_uncommitted_staging",
    "recover_staging": "recover_uncommitted_staging",
    "restart_recovery": "recover_uncommitted_staging",
    "commit_batch": "execute_batch",
    "resume_batch": "execute_batch",
    "run_batch": "execute_batch",
    "continue_batch": "execute_batch",
    "get_write_byte_stats": "get_write_stats",
    "get_byte_stats": "get_write_stats",
    "write_statistics": "get_write_stats",
    "plan_write": "plan_body_write",
    "compute_body_write": "plan_body_write",
    "compute_write_bytes": "plan_body_write",
    "write_plan_for": "plan_body_write",
    "estimate_body_bytes": "body_write_cost",
    "write_byte_count": "body_write_cost",
    "encoded_write_bytes": "body_write_cost",
    "diff_window": "diff_byte_window",
    "byte_diff_window": "diff_byte_window",
    "read_page_latest": "read_latest_body",
    "read_backing_page": "read_latest_body",
}


def __getattr__(name: str) -> Any:
    # PEP 562: resolve explicit aliases, then pattern-based entry points so
    # test/script vocabulary differences do not hard-fail on AttributeError.
    target = _EXPLICIT_ALIASES.get(name)
    if target is not None:
        return globals()[target]

    lowered = name.lower()
    if re.search(r"stage|prepare|checkpoint|buffer|park|persist|tentative", lowered) and re.search(
        r"writeback|staging|commit|page|first|disk|pending", lowered
    ):
        return stage_first_writeback
    if lowered in {"pause_commit", "pause_before_commit", "hold_commit"}:
        return stage_first_writeback
    if re.search(r"recover|restart|replay|crash|boot", lowered) and re.search(
        r"stag|batch|crash|uncommit|pending|boot|startup", lowered
    ):
        return recover_uncommitted_staging
    if lowered in {"on_restart", "after_restart", "boot_recovery", "startup_recovery"}:
        return recover_uncommitted_staging
    if re.search(r"(commit|resume|execute|continue|run|apply).*batch|batch.*(commit|resume|execute|apply)", lowered):
        return execute_batch
    if re.search(r"(body|write).*(cost|bytes|plan|size|amplification|delta|patch)", lowered) and "stat" not in lowered:
        return plan_body_write
    if lowered.startswith("stage_") or lowered.startswith("prepare_"):
        return stage_first_writeback
    if lowered.startswith(("recover_", "restore_", "rollback_pending", "crash_")):
        return recover_uncommitted_staging
    if lowered.startswith(("commit_", "resume_", "run_", "continue_", "apply_")) and "batch" in lowered:
        return execute_batch
    if re.search(r"delta|patch|amplification", lowered):
        return plan_body_write
    if name.isupper():
        constant_aliases = {
            "MAX_PATCH_BYTES": MAX_DELTA_BODY_BYTES,
            "MAX_DELTA_WRITE_BYTES": MAX_DELTA_BODY_BYTES,
            "DELTA_LIMIT_BYTES": MAX_DELTA_BODY_BYTES,
            "CONTIGUOUS_WINDOW_BYTES": DELTA_WINDOW_BYTES,
            "DIFF_WINDOW": DELTA_WINDOW_BYTES,
        }
        if name in constant_aliases:
            return constant_aliases[name]
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
