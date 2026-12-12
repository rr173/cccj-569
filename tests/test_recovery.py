#
# Tests for named recovery points: registration of read-only transactions
# onto a separate backup disk, listing, restore into an ordinary library,
# retirement, point-in-time isolation through merges and concurrent writes,
# crash resilience on both the source and the backup side, and the space
# budget of the content-addressed store.
#
# Standard library only, so the suite runs with plain
# ``python -m unittest discover`` as well as under tox.
#

import hashlib
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import unittest

from tritcask import (
    PATCH_WAL_FILENAME,
    RecoveryDirectoryError,
    RecoveryPointExists,
    RecoveryPointNotFound,
    RecoveryStore,
    Tritcask,
    list_recovery_points,
    register_recovery_point,
    restore_recovery_point,
    retire_recovery_point,
)
import tritcask.tritcask as tc


MIB = 1024 * 1024
FOUR_MIB = 4 * MIB


def blob(n, seed=0):
    """Deterministic, hard-to-compress bytes of length ``n``."""
    out = bytearray()
    state = seed.to_bytes(8, 'big')
    while len(out) < n:
        state = hashlib.sha256(state).digest()
        out += state
    return bytes(out[:n])


def allocated_bytes(path):
    """Allocated (blocks * 512) bytes under ``path``, unique inodes only."""
    seen = set()
    total = 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            try:
                stat = os.stat(os.path.join(root, name))
            except FileNotFoundError:
                continue
            if stat.st_ino in seen:
                continue
            seen.add(stat.st_ino)
            total += stat.st_blocks * 512
    return total


class RecoveryTestCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_recovery_')
        self.db_path = os.path.join(self.dir, 'db')
        self.backup_dir = os.path.join(self.dir, 'backup')
        self.restore_dir = os.path.join(self.dir, 'restored')
        os.makedirs(self.backup_dir)
        self.db = Tritcask(self.db_path, auto_merge=False)
        self.addCleanup(self._cleanup)

    def _cleanup(self):
        try:
            self.db.shutdown()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def reopen_db(self):
        self.db.shutdown()
        self.db = Tritcask(self.db_path, auto_merge=False)
        return self.db

    def reopen_backup(self):
        return RecoveryStore(self.backup_dir)

    def restore_and_open(self, name, target=None):
        target = target or self.restore_dir
        store = RecoveryStore(self.backup_dir)
        try:
            store.restore(name, target)
        finally:
            store.close()
        restored = Tritcask(target, auto_merge=False)
        self.addCleanup(restored.shutdown)
        return restored


class RegistrationAndRestoreTest(RecoveryTestCase):
    def test_register_list_restore_roundtrip(self):
        values = {}
        for i in range(10):
            key = b'k%d' % i
            values[(0, key)] = blob(2048, i)
            self.db.put(0, key, values[(0, key)])
        # A second record category with a binary key.
        values[(7, b'\x00\x01bin')] = b'category-seven'
        self.db.put(7, b'\x00\x01bin', b'category-seven')

        txn = self.db.read_transaction()
        name = self.db.register_recovery_point(
            txn, self.backup_dir, b'before')
        self.assertEqual(name, b'before')

        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        self.assertEqual(store.list_points(), [b'before'])
        self.assertEqual(store.point_seq(b'before'), txn.seq)
        self.assertTrue(store.contains(b'before'))
        self.assertIn(b'before', store)
        self.assertEqual(len(store.point_info(b'before')['entries']), 11)

        restored = self.restore_and_open(b'before')
        expected = set(txn.keys())
        self.assertEqual(set(restored.keys()), expected)
        for row_type, key in expected:
            self.assertEqual(restored.get(row_type, key),
                             txn.get(row_type, key))

    def test_str_names_and_module_level_api(self):
        self.db.put(0, b'k', b'v')
        txn = self.db.read_transaction()
        register_recovery_point(txn, self.backup_dir, 'point-one')
        self.assertEqual(list_recovery_points(self.backup_dir),
                         [b'point-one'])
        target = os.path.join(self.dir, 'out')
        restore_recovery_point(self.backup_dir, 'point-one', target)
        restored = Tritcask(target, auto_merge=False)
        self.addCleanup(restored.shutdown)
        self.assertEqual(restored.get(0, b'k'), b'v')

    def test_duplicate_name_fails_and_old_point_stays_usable(self):
        self.db.put(0, b'k', b'first')
        first_txn = self.db.read_transaction()
        self.db.register_recovery_point(
            first_txn, self.backup_dir, b'same')
        self.db.put(0, b'k', b'second')
        second_txn = self.db.read_transaction()
        with self.assertRaises(RecoveryPointExists):
            self.db.register_recovery_point(
                second_txn, self.backup_dir, b'same')
        # Still exactly one point, and it keeps the original content.
        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        self.assertEqual(store.list_points(), [b'same'])
        restored = self.restore_and_open(b'same')
        self.assertEqual(restored.get(0, b'k'), b'first')

    def test_deleted_records_are_absent_from_the_point(self):
        for i in range(5):
            self.db.put(0, b'k%d' % i, b'v%d' % i)
        txn = self.db.read_transaction()
        self.db.delete(0, b'k2')
        self.db.put(0, b'k4', b'replaced')
        self.db.register_recovery_point(
            txn, self.backup_dir, b'point')
        restored = self.restore_and_open(b'point')
        self.assertEqual(set(restored.keys()),
                         set(txn.keys()))
        self.assertEqual(restored.get(0, b'k2'), b'v2')
        self.assertEqual(restored.get(0, b'k4'), b'v4')
        with self.assertRaises(KeyError):
            restored.get(0, b'missing')

    def test_partial_rewrites_are_materialized_in_the_point(self):
        value = blob(8192, 5)
        self.db.put(0, b'img', value)
        self.db.patch(0, b'img', [(100, 200, b'A' * 100)])
        txn = self.db.read_transaction()
        expected = bytearray(value)
        expected[100:200] = b'A' * 100
        # A later patch must not leak into the registered point.
        self.db.patch(0, b'img', [(1000, 1010, b'Z' * 10)])
        self.db.register_recovery_point(
            txn, self.backup_dir, b'patched')
        restored = self.restore_and_open(b'patched')
        self.assertEqual(restored.get(0, b'img'), bytes(expected))
        self.assertEqual(restored.get_range(0, b'img', 50, 250),
                         bytes(expected[50:250]))
        # The point-in-time patch is part of the base image, not carried as a
        # WAL overlay: the freshly restored library needs no patch WAL.
        self.assertFalse(os.path.exists(
            os.path.join(self.restore_dir, PATCH_WAL_FILENAME)))
        # The restored library is an ordinary read/write library.
        restored.put(0, b'new', b'editable')
        restored.patch(0, b'img', [(0, 4, b'WXYZ')])
        self.assertEqual(restored.get(0, b'new'), b'editable')
        self.assertEqual(restored.get_range(0, b'img', 0, 4), b'WXYZ')

    def test_two_transactions_pin_different_times(self):
        self.db.put(0, b'k', b'v0')
        txn_old = self.db.read_transaction()
        self.db.put(0, b'k', b'v1')
        txn_new = self.db.read_transaction()
        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        store.register(txn_old, b'old')
        store.register(txn_new, b'new')
        self.assertEqual(store.list_points(), [b'new', b'old'])
        out_old = os.path.join(self.dir, 'old')
        out_new = os.path.join(self.dir, 'new')
        store.restore(b'old', out_old)
        store.restore(b'new', out_new)
        db_old = Tritcask(out_old, auto_merge=False)
        db_new = Tritcask(out_new, auto_merge=False)
        self.addCleanup(db_old.shutdown)
        self.addCleanup(db_new.shutdown)
        self.assertEqual(db_old.get(0, b'k'), b'v0')
        self.assertEqual(db_new.get(0, b'k'), b'v1')

    def test_restore_requires_empty_target(self):
        self.db.put(0, b'k', b'v')
        txn = self.db.read_transaction()
        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        store.register(txn, b'p')
        target = os.path.join(self.dir, 'nonempty')
        os.makedirs(target)
        with open(os.path.join(target, 'x'), 'wb') as fobj:
            fobj.write(b'blocker')
        with self.assertRaises(RecoveryDirectoryError):
            store.restore(b'p', target)
        # A file path instead of a directory is rejected too.
        with self.assertRaises(RecoveryDirectoryError):
            store.restore(b'p', os.path.join(target, 'x'))

    def test_unknown_point_and_bad_names(self):
        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        with self.assertRaises(RecoveryPointNotFound):
            store.restore(b'nope', os.path.join(self.dir, 'x'))
        with self.assertRaises(RecoveryPointNotFound):
            store.retire(b'nope')
        with self.assertRaises(ValueError):
            store.register(self.db.read_transaction(), b'bad/name')
        with self.assertRaises(ValueError):
            store.register(self.db.read_transaction(), b'')
        with self.assertRaises(ValueError):
            store.register(self.db.read_transaction(), b'n' * 256)

    def test_transaction_must_belong_to_the_db(self):
        other_path = os.path.join(self.dir, 'other')
        other = Tritcask(other_path, auto_merge=False)
        self.addCleanup(other.shutdown)
        other.put(0, b'k', b'v')
        with self.assertRaises(ValueError):
            self.db.register_recovery_point(
                other.read_transaction(), self.backup_dir, b'x')


class MergeAndConcurrencyTest(RecoveryTestCase):
    def test_backup_during_merge_keeps_both_points_and_allows_writes(self):
        for i in range(32):
            self.db.put(0, b'k%d' % i, blob(4096, i))
        self.db.rotate()
        first = self.db.read_transaction()
        # Overwrite every key after the first transaction opened.
        for i in range(32):
            self.db.put(0, b'k%d' % i, blob(4096, 1000 + i))
        self.db.rotate()
        second = self.db.read_transaction()
        # And one delete + fresh write on top.
        self.db.delete(0, b'k31')
        self.db.put(0, b'extra', b'later')

        started = threading.Event()
        release = threading.Event()
        orig_write = tc.DataFile.write

        def hooked(data_file, row_type, key, value):
            result = orig_write(data_file, row_type, key, value)
            if isinstance(data_file, tc.TempDataFile):
                started.set()
                release.wait(30)
            return result

        tc.DataFile.write = hooked
        errors = []

        def do_merge():
            try:
                merged = self.db.merge(self.db._immutable)
                if merged is not None:
                    merged.close()
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        merge_thread = threading.Thread(target=do_merge)
        try:
            merge_thread.start()
            self.assertTrue(started.wait(30))
            store = RecoveryStore(self.backup_dir)
            # Both transactions stay readable while the merge is in flight.
            store.register(first, b'first')
            store.register(second, b'first-copy')  # distinct name, same point
            # A brand new official write must be acknowledged while a backup
            # and the merge overlap.
            self.db.put(0, b'during-backup', b'ok')
            store.close()
            release.set()
            merge_thread.join(30)
        finally:
            tc.DataFile.write = orig_write
            release.set()
        self.assertFalse(merge_thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(self.db.get(0, b'during-backup'), b'ok')

        # Even if a key was first read only after it was overwritten/deleted,
        # each point reflects its own transaction time.
        restored_first = self.restore_and_open(
            b'first', os.path.join(self.dir, 'r1'))
        restored_second = self.restore_and_open(
            b'first-copy', os.path.join(self.dir, 'r2'))
        for i in range(32):
            self.assertEqual(restored_first.get(0, b'k%d' % i),
                             first.get(0, b'k%d' % i))
            self.assertEqual(restored_second.get(0, b'k%d' % i),
                             second.get(0, b'k%d' % i))
        self.assertEqual(restored_first.get(0, b'k31'),
                         blob(4096, 31))
        self.assertEqual(restored_second.get(0, b'k31'),
                         blob(4096, 1031))
        self.assertNotIn((0, b'extra'), restored_first.keys())
        self.assertNotIn((0, b'extra'), restored_second.keys())
        # The write that landed during the backup survives a source reopen.
        self.reopen_db()
        self.assertEqual(self.db.get(0, b'during-backup'), b'ok')

    def test_backup_survives_source_reopen_with_merge_zombies(self):
        for i in range(16):
            self.db.put(0, b'k%d' % i, blob(1024, i))
        txn = self.db.read_transaction()
        self.db.rotate()
        for i in range(16):
            self.db.put(0, b'k%d' % i, blob(1024, 500 + i))
        self.db.rotate()
        merged = self.db.merge(self.db._immutable)
        if merged is not None:
            merged.close()
        # The old data files are zombies now; the transaction still resolves.
        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        store.register(txn, b'p')
        self.reopen_db()
        restored = self.restore_and_open(b'p')
        for i in range(16):
            self.assertEqual(restored.get(0, b'k%d' % i),
                             blob(1024, i))

    def test_changes_landing_before_first_read_keep_each_point_pinned(self):
        # Both transactions are opened before the backup starts; every key is
        # then overwritten and one is deleted, so each key is touched long
        # before registration first reads it.  Even so both points must match
        # their own transaction time.
        original = {b'k%d' % i: blob(4096, i) for i in range(8)}
        for key, value in original.items():
            self.db.put(0, key, value)
        txn_old = self.db.read_transaction()
        for i, key in enumerate(original):
            self.db.put(0, key, blob(4096, 300 + i))
        self.db.delete(0, b'k7')
        txn_new = self.db.read_transaction()

        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        store.register(txn_old, b'old')
        store.register(txn_new, b'new')

        old_out = os.path.join(self.dir, 'old')
        new_out = os.path.join(self.dir, 'new')
        old_db = self.restore_and_open(b'old', old_out)
        new_db = self.restore_and_open(b'new', new_out)
        for i, key in enumerate(original):
            self.assertEqual(old_db.get(0, key), original[key])
            if key == b'k7':
                self.assertNotIn((0, key), new_db.keys())
            else:
                self.assertEqual(new_db.get(0, key), blob(4096, 300 + i))
        self.assertEqual(old_db.get(0, b'k7'), original[b'k7'])


class RetirementTest(RecoveryTestCase):
    def test_retire_removes_name_and_keeps_others(self):
        for i in range(6):
            self.db.put(0, b'k%d' % i, blob(1024, i))
        first_txn = self.db.read_transaction()
        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        store.register(first_txn, b'first')
        for i in range(6):
            self.db.put(0, b'k%d' % i, blob(1024, 900 + i))
        second_txn = self.db.read_transaction()
        store.register(second_txn, b'second')

        store.retire(b'first')
        self.assertEqual(store.list_points(), [b'second'])
        with self.assertRaises(RecoveryPointNotFound):
            store.point_info(b'first')
        # The surviving point restores completely.
        restored = self.restore_and_open(
            b'second', os.path.join(self.dir, 'keep'))
        for i in range(6):
            self.assertEqual(restored.get(0, b'k%d' % i),
                             blob(1024, 900 + i))
        # The retirement survives a reopen of the backup directory.
        store.close()
        reopened = self.reopen_backup()
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.list_points(), [b'second'])
        with self.assertRaises(RecoveryPointNotFound):
            reopened.restore(b'first', os.path.join(self.dir, 'gone'))
        restored2_dir = os.path.join(self.dir, 'keep2')
        reopened.restore(b'second', restored2_dir)
        restored2 = Tritcask(restored2_dir, auto_merge=False)
        self.addCleanup(restored2.shutdown)
        for i in range(6):
            self.assertEqual(restored2.get(0, b'k%d' % i),
                             blob(1024, 900 + i))

    def test_module_level_retire(self):
        self.db.put(0, b'k', b'v')
        register_recovery_point(
            self.db.read_transaction(), self.backup_dir, b'p')
        retire_recovery_point(self.backup_dir, b'p')
        self.assertEqual(list_recovery_points(self.backup_dir), [])


class SourceCrashTest(unittest.TestCase):
    """The source library's own crash contracts stay intact."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_src_crash_')
        self.path = os.path.join(self.dir, 'db')
        self.addCleanup(shutil.rmtree, self.dir, True)

    def test_torn_patch_wal_keeps_confirmed_updates_only(self):
        db = Tritcask(self.path, auto_merge=False)
        db.put(0, b'img', b'0123456789' * 8)
        db.patch(0, b'img', [(0, 4, b'AAAA')])
        db.shutdown()
        wal_path = os.path.join(self.path, PATCH_WAL_FILENAME)
        good_size = os.path.getsize(wal_path)
        record = tc.PatchRecord(
            seq=99, row_type=0, key=b'img', value_len=80,
            intervals=((10, 20, b'B' * 10),))
        frame = tc._encode_wal_record(
            1, record.seq, record.row_type, record.key,
            record.value_len, record.intervals)
        with open(wal_path, 'ab') as fobj:
            fobj.write(frame[:len(frame) // 2])
            fobj.flush()
            os.fsync(fobj.fileno())

        reopened = Tritcask(self.path, auto_merge=False)
        self.addCleanup(reopened.shutdown)
        # The confirmed patch is present, the torn rewrite is not.
        self.assertEqual(reopened.get_range(0, b'img', 0, 4), b'AAAA')
        self.assertEqual(reopened.get_range(0, b'img', 10, 20),
                         b'0123456789')
        backup_dir = os.path.join(self.dir, 'backup')
        os.makedirs(backup_dir)
        txn = reopened.read_transaction()
        reopened.register_recovery_point(txn, backup_dir, b'clean')
        store = RecoveryStore(backup_dir)
        self.addCleanup(store.close)
        out = os.path.join(self.dir, 'restored')
        store.restore(b'clean', out)
        restored = Tritcask(out, auto_merge=False)
        self.addCleanup(restored.shutdown)
        self.assertEqual(restored.get_range(0, b'img', 0, 4), b'AAAA')
        self.assertEqual(restored.get_range(0, b'img', 10, 20),
                         b'0123456789')
        self.assertEqual(os.path.getsize(wal_path), good_size)

    def test_interrupted_merge_output_is_discarded_on_reopen(self):
        db = Tritcask(self.path, auto_merge=False)
        for i in range(8):
            db.put(0, b'k%d' % i, blob(2048, i))
        db.rotate()
        # Leave a merge temp output behind, as if the process died mid-merge.
        tmp = tc.TempDataFile(self.path)
        tmp.write(0, b'k0', b'half-written')
        tmp.close()
        db.shutdown()
        reopened = Tritcask(self.path, auto_merge=False)
        self.addCleanup(reopened.shutdown)
        for i in range(8):
            self.assertEqual(reopened.get(0, b'k%d' % i), blob(2048, i))
        leftovers = [n for n in os.listdir(self.path) if '.tmp' in n]
        self.assertEqual(leftovers, [])


class BackupCrashTest(unittest.TestCase):
    """Kill a child process mid registration/retirement, then reopen."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_bak_crash_')
        self.db_path = os.path.join(self.dir, 'db')
        self.backup_dir = os.path.join(self.dir, 'backup')
        os.makedirs(self.backup_dir)
        db = Tritcask(self.db_path, auto_merge=False)
        for i in range(6):
            db.put(0, b'k%d' % i, blob(8192, i))
        db.shutdown()
        self.addCleanup(shutil.rmtree, self.dir, True)

    def _run_child(self, hook_source, kill=True):
        mode = 'kill' if kill else 'exit'
        script = '''
import os, signal, sys
sys.path.insert(0, %r)
import tritcask.tritcask as tc
from tritcask import Tritcask

db = Tritcask(sys.argv[1], auto_merge=False)
store = tc.RecoveryStore(sys.argv[2])
%s
txn = db.read_transaction()
store.register(txn, sys.argv[3])
db.shutdown()
store.close()
''' % (os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
               hook_source)
        proc = subprocess.run(
            [sys.executable, '-c', script, self.db_path,
             self.backup_dir, b'p%d' % (os.getpid() & 0xFFFF)],
            capture_output=True, timeout=120)
        if kill:
            self.assertEqual(proc.returncode, -signal.SIGKILL,
                             proc.stderr.decode('utf-8', 'replace'))
        else:
            self.assertEqual(proc.returncode, 0,
                             proc.stderr.decode('utf-8', 'replace'))
        return proc

    def test_partial_backup_is_invisible_after_reopen(self):
        # Kill the child halfway through copying the value objects, long
        # before the registry commit.
        hook = '''
import tritcask.tritcask as tcmod
calls = {'n': 0}
orig = tcmod.RecoveryStore._store_object
def die_hook(self, plan, value):
    result = orig(self, plan, value)
    calls['n'] += 1
    if calls['n'] == 3:
        os.kill(os.getpid(), signal.SIGKILL)
    return result
tcmod.RecoveryStore._store_object = die_hook
'''
        self._run_child(hook)
        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        self.assertEqual(store.list_points(), [])
        # No staging leftovers remain after the reopen.
        staging = os.path.join(store.root, tc.RECOVERY_STAGING_DIRNAME)
        self.assertEqual(os.listdir(staging), [])
        with self.assertRaises(RecoveryPointNotFound):
            store.restore(b'p', os.path.join(self.dir, 'out'))
        # A later, complete registration works and restores fully.
        db = Tritcask(self.db_path, auto_merge=False)
        self.addCleanup(db.shutdown)
        store.register(db.read_transaction(), b'good')
        self.assertEqual(store.list_points(), [b'good'])
        out = os.path.join(self.dir, 'good-out')
        store.restore(b'good', out)
        restored = Tritcask(out, auto_merge=False)
        self.addCleanup(restored.shutdown)
        for i in range(6):
            self.assertEqual(restored.get(0, b'k%d' % i), blob(8192, i))

    def test_committed_but_unacknowledged_point_is_available(self):
        # The registry replacement is the commit point: kill immediately
        # after it lands, before register() can return.
        hook = '''
def die_hook(self):
    os.kill(os.getpid(), signal.SIGKILL)
tc.RecoveryStore._registration_committed = die_hook
'''
        self._run_child(hook)
        store = RecoveryStore(self.backup_dir)
        self.addCleanup(store.close)
        self.assertEqual(store.list_points(),
                         [b'p%d' % (os.getpid() & 0xFFFF)])
        # Re-registering the same name now fails clearly.
        db = Tritcask(self.db_path, auto_merge=False)
        self.addCleanup(db.shutdown)
        with self.assertRaises(RecoveryPointExists):
            store.register(db.read_transaction(),
                           b'p%d' % (os.getpid() & 0xFFFF))

    def _run_retire_child(self, point_name, hook):
        script = '''
import os, signal, sys
sys.path.insert(0, %r)
import tritcask.tritcask as tc
store = tc.RecoveryStore(sys.argv[1])
%s
store.retire(sys.argv[2])
store.close()
''' % (os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
               hook)
        proc = subprocess.run(
            [sys.executable, '-c', script, self.backup_dir, point_name],
            capture_output=True, timeout=120)
        self.assertEqual(proc.returncode, -signal.SIGKILL,
                         proc.stderr.decode('utf-8', 'replace'))

    def test_crash_while_retiring_keeps_remaining_point_intact(self):
        db = Tritcask(self.db_path, auto_merge=False)
        store = RecoveryStore(self.backup_dir)
        first_txn = db.read_transaction()
        store.register(first_txn, b'old')
        for i in range(6):
            db.put(0, b'k%d' % i, blob(8192, 700 + i))
        store.register(db.read_transaction(), b'new')
        store.close()
        db.shutdown()

        hook = '''
def die_hook(self):
    os.kill(os.getpid(), signal.SIGKILL)
tc.RecoveryStore._retirement_unpublished = die_hook
'''
        self._run_retire_child(b'old', hook)
        reopened = RecoveryStore(self.backup_dir)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.list_points(), [b'new'])
        with self.assertRaises(RecoveryPointNotFound):
            reopened.point_info(b'old')
        out = os.path.join(self.dir, 'survivor')
        reopened.restore(b'new', out)
        restored = Tritcask(out, auto_merge=False)
        self.addCleanup(restored.shutdown)
        for i in range(6):
            self.assertEqual(restored.get(0, b'k%d' % i),
                             blob(8192, 700 + i))


class SpaceBudgetTest(unittest.TestCase):
    """The 88 MiB / 72 MiB allocated-space budget on the reference workload."""

    def test_two_points_and_retirement_stay_within_budget(self):
        directory = tempfile.mkdtemp(prefix='tritcask_space_')
        self.addCleanup(shutil.rmtree, directory, True)
        db_path = os.path.join(directory, 'db')
        backup_dir = os.path.join(directory, 'backup')
        restore_root = os.path.join(directory, 'restores')
        os.makedirs(backup_dir)
        os.makedirs(restore_root)

        db = Tritcask(db_path, auto_merge=False)
        try:
            keys = [b'p%02d' % i for i in range(16)]
            first_values = {key: blob(FOUR_MIB, i)
                            for i, key in enumerate(keys)}
            for key in keys:
                db.put(0, key, first_values[key])

            first_txn = db.read_transaction()
            store = RecoveryStore(backup_dir)
            store.register(first_txn, b'point-one')
            # The second point replaces 4 of the 16 values.
            second_values = dict(first_values)
            for i in range(4):
                new_value = blob(FOUR_MIB, 1000 + i)
                second_values[keys[i]] = new_value
                db.put(0, keys[i], new_value)
            second_txn = db.read_transaction()
            store.register(second_txn, b'point-two')

            growth_two_points = allocated_bytes(backup_dir)
            self.assertLessEqual(
                growth_two_points, 88 * MIB,
                'two points allocated %.2f MiB'
                % (growth_two_points / float(MIB)))

            # Both points restore independently, outputs elsewhere.
            out_one = os.path.join(restore_root, 'one')
            out_two = os.path.join(restore_root, 'two')
            store.restore(b'point-one', out_one)
            store.restore(b'point-two', out_two)
            db_one = Tritcask(out_one, auto_merge=False)
            db_two = Tritcask(out_two, auto_merge=False)
            self.addCleanup(db_one.shutdown)
            self.addCleanup(db_two.shutdown)
            self.assertEqual(len(db_one.keys()), 16)
            self.assertEqual(len(db_two.keys()), 16)
            for key in keys:
                self.assertEqual(db_one.get(0, key), first_values[key])
                self.assertEqual(db_two.get(0, key), second_values[key])
            store.close()

            # Retire the first point, then close and reopen the backup dir.
            retire_recovery_point(backup_dir, b'point-one')
            reopened = RecoveryStore(backup_dir)
            self.addCleanup(reopened.close)
            self.assertEqual(reopened.list_points(), [b'point-two'])
            growth_after_retire = allocated_bytes(backup_dir)
            self.assertLessEqual(
                growth_after_retire, 72 * MIB,
                'after retirement % .2f MiB remain'
                % (growth_after_retire / float(MIB)))

            # The second point still restores all 16 values.
            out_final = os.path.join(restore_root, 'final')
            reopened.restore(b'point-two', out_final)
            db_final = Tritcask(out_final, auto_merge=False)
            self.addCleanup(db_final.shutdown)
            self.assertEqual(len(db_final.keys()), 16)
            for key in keys:
                self.assertEqual(db_final.get(0, key), second_values[key])
        finally:
            db.shutdown()


if __name__ == '__main__':
    unittest.main()
