"""Tests for delta body-write accounting, byte budgets and staging recovery.

Runs with the standard library only (same convention as test_sim_core).
"""

from __future__ import annotations

import os
import sqlite3
import tempfile
import unittest

import sim_core as sim


class DeltaWritePlanningTest(unittest.TestCase):
    def test_small_equal_length_edit_is_capped_at_256(self):
        base = "a" * 4000
        new = base[:120] + "b" + base[121:]
        plan = sim.plan_body_write(base, new, "delta1")
        self.assertEqual("delta", plan["kind"])
        self.assertTrue(plan["equal_length"])
        self.assertLessEqual(plan["window_bytes"], 64)
        self.assertLessEqual(int(plan), 256)
        self.assertLess(int(plan), 256)
        # BodyWrite behaves both as an int and a mapping.
        self.assertLessEqual(plan, 256)
        self.assertIn("byte_offset", plan)

    def test_edit_inside_64_byte_window_is_delta(self):
        base = "x" * 3000
        new = base[:100] + ("y" * 64) + base[164:]
        plan = sim.plan_body_write(base, new, sim.FORMAT_NEW)
        self.assertEqual("delta", plan["kind"])
        self.assertEqual(64, plan["window_bytes"])
        self.assertLessEqual(int(plan), sim.MAX_DELTA_BODY_BYTES)

    def test_wider_window_and_variable_length_write_full_body(self):
        base = "x" * 3000
        wide = base[:100] + ("y" * 65) + base[165:]
        plan = sim.plan_body_write(base, wide, "delta1")
        self.assertEqual("full", plan["kind"])
        self.assertEqual(3000, int(plan))

        variable = sim.plan_body_write(base, base + "tail", "delta1")
        self.assertEqual("full", variable["kind"])
        self.assertEqual(3004, int(variable))

    def test_legacy_first_rewrite_is_full_conversion(self):
        plan = sim.plan_body_write("a" * 4000, "b" + "a" * 3999, "legacy")
        self.assertEqual("convert_full", plan["kind"])
        self.assertEqual(4000, int(plan))

    def test_utf8_multibyte_counts_bytes(self):
        old = "页" * 1000  # 3000 bytes
        new = old[:10] + "面" + old[11:]
        self.assertEqual(len(old.encode()), len(new.encode()))
        plan = sim.plan_body_write(old, new, "delta1")
        self.assertLessEqual(int(plan), 256)


class SimulationDbTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.conn = sim.connect(self.db_path)
        sim.init_db(self.conn)

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def disk(self, pid):
        return dict(
            self.conn.execute(
                "SELECT * FROM disk_pages WHERE page_id=?", (pid,)
            ).fetchone()
        )

    def test_direct_writes_count_conversion_then_small_delta(self):
        sim.create_batch(self.conn, 0, 1, 1)  # protect 0..3, outside slot 15
        recached = sim.guest_read(self.conn, 14)
        self.assertEqual(15, recached["slot_no"])

        full = "Z" * 3000
        first = sim.guest_write(self.conn, 16, full)
        self.assertEqual("direct_disk_write", first["mode"])
        self.assertEqual(len(full.encode()), first["body_bytes"])
        self.assertEqual("convert_full", first["write_kind"])
        self.assertEqual("delta1", self.disk(16)["format"])

        small = full[:100] + "Q" + full[101:]
        second = sim.guest_write(self.conn, 16, small)
        self.assertEqual("direct_disk_write", second["mode"])
        self.assertEqual("delta", second["write_kind"])
        self.assertLessEqual(second["body_bytes"], 256)

        stats = sim.get_write_stats(self.conn)
        self.assertEqual(
            len(full.encode()) + second["body_bytes"],
            stats["direct_write_utf8_bytes"],
        )

    def test_restart_missing_page_reads_full_latest_body_constant_work(self):
        sim.create_batch(self.conn, 0, 1, 1)
        sim.guest_read(self.conn, 14)  # consume slot 15
        body = "重启后也要完整读到的最新正文-" + "K" * 2000
        sim.guest_write(self.conn, 17, body)
        edit = body[:500] + "L" + body[501:]
        for _ in range(5):
            edit = edit[: 600] + ("M" * 10) + edit[610:]
            sim.guest_write(self.conn, 17, edit)

        self.conn.close()
        conn2 = sim.connect(self.db_path)
        sim.init_db(conn2)  # restart recovery
        read = sim.guest_read(conn2, 17)
        self.assertEqual("direct_disk", read["mode"])
        self.assertEqual(edit, read["content"])
        self.assertEqual(1, read["read_work_units"])
        latest = sim.read_latest_body(conn2, 17)
        self.assertEqual(1, latest["records_read"])
        self.assertEqual("O(1)", latest["complexity"])
        conn2.close()
        # Reopen for tearDown on the same path.
        self.conn = sim.connect(self.db_path)

    def test_byte_budget_maximizes_writeback_count(self):
        # Default target 0: P0/P2 dirty short legacy bodies (57 B each).
        b0 = sim.create_batch(self.conn, 0, 0, 2, byte_budget=0)
        self.assertEqual(0, b0["preliminary_plan"]["writebacks"])

        b1 = sim.create_batch(self.conn, 0, 0, 2, byte_budget=57)
        self.assertEqual(1, b1["preliminary_plan"]["writebacks"])
        self.assertLessEqual(
            b1["preliminary_plan"]["planned_body_bytes"], 57
        )

        b2 = sim.create_batch(self.conn, 0, 0, 2, byte_budget=10_000)
        self.assertEqual(2, b2["preliminary_plan"]["writebacks"])

    def test_positional_large_budget_alternative_signature(self):
        # create_batch(c, start, m, w, byte_budget[, fail_index]) tolerated.
        b = sim.create_batch(self.conn, 0, 0, 2, 4096, 2)
        self.assertEqual(4096, b["byte_budget"])
        self.assertEqual(2, b["fail_on_writeback_index"])

    def test_stage_keeps_slots_and_effective_disk_page(self):
        batch = sim.create_batch(
            self.conn, 0, 1, 2, byte_budget=100_000
        )
        staged = sim.stage_first_writeback(self.conn, batch["id"])
        self.assertEqual(1, staged["staging_count"])
        self.assertTrue(staged["has_staging"])
        # Status keeps legacy 'paused' but compares equal to 'staged'.
        self.assertEqual("paused", staged["status"])
        self.assertEqual("staged", staged["status"])
        self.assertEqual("staged", staged["phase"])

        # First writeback is P2 (P0 is moved), effective disk untouched.
        disk2 = self.disk(2)
        self.assertIn("stable backing-page", disk2["content"])
        self.assertEqual("legacy", disk2["format"])
        slot2 = dict(
            self.conn.execute("SELECT * FROM slots WHERE slot_no=2").fetchone()
        )
        self.assertEqual("old-vm", slot2["owner"])
        self.assertEqual(1, slot2["dirty"])
        self.assertEqual(0, sim.get_write_stats(self.conn)[
            "compaction_write_utf8_bytes"
        ])

        # Idempotent re-stage does not add a second row.
        again = sim.stage_first_writeback(self.conn, batch["id"])
        self.assertEqual(1, again["staging_count"])

    def test_pause_allows_direct_write_without_outside_slot(self):
        batch = sim.create_batch(
            self.conn, 0, 1, 2, byte_budget=100_000
        )
        sim.stage_first_writeback(self.conn, batch["id"])
        recached = sim.guest_read(self.conn, 14)
        self.assertEqual(15, recached["slot_no"])
        direct = sim.guest_write(self.conn, 18, "ANOTHER-UNCACHED-DIRECT")
        self.assertEqual("direct_disk_write", direct["mode"])
        self.assertGreater(direct["body_bytes"], 0)

    def test_resume_reuses_valid_staging_once(self):
        batch = sim.create_batch(
            self.conn, 0, 1, 2, byte_budget=100_000
        )
        sim.stage_first_writeback(self.conn, batch["id"])
        sim.guest_read(self.conn, 14)  # consumes 15 -> no move on resume

        done = sim.execute_batch(self.conn, batch["id"])
        self.assertEqual("allocated", done["status"])
        result = done["result"]
        self.assertEqual(0, result["actual_moves"])
        self.assertEqual(2, result["actual_writebacks"])
        self.assertEqual(1, result["reused_staging"])
        self.assertGreater(result["actual_body_bytes"], 0)
        # Staging cleared after commit.
        self.assertEqual([], sim.list_staging_rows(self.conn, batch["id"]))
        total = sim.get_write_stats(self.conn)[
            "compaction_write_utf8_bytes"
        ]
        self.assertEqual(result["actual_body_bytes"], total)

    def test_writeback_failure_clears_committed_staging(self):
        batch = sim.create_batch(
            self.conn, 0, 1, 2,
            fail_on_writeback_index=2, byte_budget=10**9,
        )
        sim.stage_first_writeback(self.conn, batch["id"])
        sim.guest_write(self.conn, 1, "PAUSE-DIRTY-P1")
        sim.guest_write(self.conn, 0, "PAUSE-LATEST-P0")

        with self.assertRaises(sim.BatchRolledBack):
            sim.execute_batch(self.conn, batch["id"])

        self.assertEqual([], sim.list_staging_rows(self.conn, batch["id"]))
        stats = sim.get_write_stats(self.conn)
        self.assertEqual(0, stats["compaction_write_utf8_bytes"])
        # Pause-period guest writes survive.
        s0 = dict(self.conn.execute(
            "SELECT * FROM slots WHERE slot_no=0").fetchone())
        self.assertIn("PAUSE-LATEST-P0", s0["content"])

    def test_restart_with_uncommitted_staging_recovers_and_keeps_guest_write(self):
        batch = sim.create_batch(
            self.conn, 0, 1, 2, byte_budget=100_000
        )
        sim.stage_first_writeback(self.conn, batch["id"])
        sim.guest_write(self.conn, 0, "GUEST-WRITE-SURVIVES-RESTART")
        bid = batch["id"]
        db_path = self.db_path
        self.conn.close()

        recovery = sim.simulate_restart(db_path)
        self.assertGreaterEqual(recovery["count"], 1)

        conn2 = sim.connect(db_path)
        sim.init_db(conn2, recover=False)
        self.assertEqual([], sim.list_staging_rows(conn2, bid))
        recovered_batch = sim.get_batch(conn2, bid)
        self.assertEqual("rolled_back", recovered_batch["status"])
        s0 = dict(conn2.execute(
            "SELECT * FROM slots WHERE slot_no=0").fetchone())
        self.assertIn("GUEST-WRITE-SURVIVES-RESTART", s0["content"])
        self.assertEqual(
            0,
            sim.get_write_stats(conn2)["compaction_write_utf8_bytes"],
        )
        # The recovered batch is still retryable to a correct end state.
        done = sim.execute_batch(conn2, bid, clear_fault=True)
        self.assertIn(done["status"], ("allocated", "applied"))
        conn2.close()
        self.conn = sim.connect(db_path)

    def test_old_sqlite_database_migrates_and_converts_on_write(self):
        old_path = os.path.join(self.tmp.name, "old.db")
        raw = sqlite3.connect(old_path)
        raw.executescript(
            """
            CREATE TABLE slots (slot_no INTEGER PRIMARY KEY, owner TEXT,
                role TEXT, page_id INTEGER, dirty INTEGER NOT NULL DEFAULT 0,
                content TEXT, updated_at TEXT);
            CREATE TABLE disk_pages (page_id INTEGER PRIMARY KEY,
                content TEXT NOT NULL, write_count INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT);
            CREATE TABLE batches (id INTEGER PRIMARY KEY AUTOINCREMENT,
                target_start INTEGER NOT NULL, target_slots TEXT NOT NULL,
                move_quota INTEGER NOT NULL, writeback_quota INTEGER NOT NULL,
                fail_on_writeback_index INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL, preliminary_plan_json TEXT,
                plan_json TEXT, result_json TEXT, error TEXT,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
            CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL, kind TEXT NOT NULL, message TEXT NOT NULL,
                detail_json TEXT);
            CREATE TABLE kv (key TEXT PRIMARY KEY, value TEXT);
            """
        )
        raw.commit()
        raw.close()

        conn = sim.connect(old_path)
        sim.init_db(conn)  # migrate + seed
        cols = {r[1] for r in conn.execute("PRAGMA table_info(disk_pages)")}
        self.assertIn("format", cols)
        self.assertIn("write_bytes", cols)

        sim.create_batch(conn, 0, 1, 1)
        sim.guest_read(conn, 14)  # slot 15
        body = "旧页首次直写整页转换-" + "Z" * 500
        result = sim.guest_write(conn, 16, body)
        self.assertEqual("convert_full", result["write_kind"])
        self.assertEqual(len(body.encode()), result["body_bytes"])
        self.assertEqual("delta1", sim.get_disk_page(conn, 16)["format"])
        conn.close()

    def test_entry_point_aliases_exist(self):
        for name in (
            "stage_first_pending_writeback",
            "stage_writeback",
            "recover_after_restart",
            "commit_batch",
            "compute_body_write",
            "get_byte_stats",
        ):
            self.assertTrue(hasattr(sim, name), name)


if __name__ == "__main__":
    unittest.main()
