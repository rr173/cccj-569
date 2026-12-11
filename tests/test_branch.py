#
# Tests for durable trial branches: baseline isolation, savepoints,
# publication, conflict detection, crash recovery, merge interaction and
# the space bound.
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
    BranchClosed,
    BranchExists,
    BranchNotFound,
    PublishConflict,
    Tritcask,
)
import tritcask.tritcask as tc


def blob(n, seed=0):
    """Deterministic hard-to-compress bytes of length ``n``."""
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


class BranchTestCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_branch_')
        self.path = os.path.join(self.dir, 'db')
        self.db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(self._cleanup)

    def _cleanup(self):
        try:
            self.db.shutdown()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def reopen(self):
        self.db.shutdown()
        self.db = Tritcask(self.path, auto_merge=False)
        return self.db


class BaselineTest(BranchTestCase):
    def test_branch_sees_baseline_and_own_edits_only(self):
        for i in range(5):
            self.db.put(0, b'k%d' % i, b'base%d' % i)
        txn = self.db.read_transaction()
        branch = txn.create_branch(b'trial')
        # A later main-store write is invisible to the branch.
        self.db.put(0, b'k0', b'main-new')
        self.assertEqual(branch.get(0, b'k0'), b'base0')
        branch.put(0, b'k1', b'trial1')
        self.assertEqual(branch.get(0, b'k1'), b'trial1')
        # The branch does not leak into the main store.
        self.assertEqual(self.db.get(0, b'k1'), b'base1')
        self.assertEqual(branch.get(0, b'k4'), b'base4')

    def test_two_branches_share_one_baseline(self):
        self.db.put(0, b'k', b'base')
        txn = self.db.read_transaction()
        a = txn.create_branch(b'a')
        b = txn.create_branch(b'b')
        self.assertEqual(a.baseline_seq, b.baseline_seq)
        a.put(0, b'k', b'A')
        b.put(0, b'k', b'B')
        self.assertEqual(a.get(0, b'k'), b'A')
        self.assertEqual(b.get(0, b'k'), b'B')
        self.assertEqual(self.db.get(0, b'k'), b'base')

    def test_branch_from_db_snapshot_argument(self):
        self.db.put(0, b'k', b'v')
        txn = self.db.read_transaction()
        self.db.put(0, b'k', b'later')
        branch = self.db.create_branch(b'x', snapshot=txn)
        self.assertEqual(branch.get(0, b'k'), b'v')

    def test_branch_name_validation(self):
        with self.assertRaises(ValueError):
            self.db.create_branch(b'')
        with self.assertRaises(ValueError):
            self.db.create_branch(b'n' * 33)
        with self.assertRaises(ValueError):
            self.db.create_branch(b'a/b')
        txn = self.db.read_transaction()
        txn.create_branch(b'ok')
        with self.assertRaises(BranchExists):
            txn.create_branch(b'ok')

    def test_branch_delete_new_and_baseline_keys(self):
        self.db.put(0, b'old', b'value')
        branch = self.db.read_transaction().create_branch(b't')
        branch.delete(0, b'old')
        with self.assertRaises(KeyError):
            branch.get(0, b'old')
        branch.put(0, b'new', b'fresh')
        branch.delete(0, b'new')
        with self.assertRaises(KeyError):
            branch.get(0, b'new')
        # Main store untouched throughout.
        self.assertEqual(self.db.get(0, b'old'), b'value')


class SavepointTest(BranchTestCase):
    def setUp(self):
        super(SavepointTest, self).setUp()
        self.db.put(0, b'k', b'v0')
        self.branch = self.db.read_transaction().create_branch(b't')
        self.branch.put(0, b'k', b'v1')

    def test_rollback_restores_and_invalidates_later(self):
        self.branch.savepoint(b'one')
        self.branch.put(0, b'k', b'v2')
        self.branch.savepoint(b'two')
        self.branch.put(0, b'k', b'v3')
        self.assertEqual(sorted(self.branch.savepoints), [b'one', b'two'])
        self.branch.rollback(b'one')
        self.assertEqual(self.branch.get(0, b'k'), b'v1')
        # The later savepoint no longer lies on the current line.
        self.assertEqual(self.branch.savepoints, [b'one'])
        with self.assertRaises(KeyError):
            self.branch.rollback(b'two')
        # Editing after a rollback keeps working and the target savepoint
        # can be rolled back to again.
        self.branch.put(0, b'k', b'v4')
        self.branch.rollback(b'one')
        self.assertEqual(self.branch.get(0, b'k'), b'v1')

    def test_rollback_persists_across_reopen(self):
        self.branch.savepoint(b'sp')
        self.branch.put(0, b'k', b'changed')
        self.branch.rollback(b'sp')
        self.reopen()
        branch = self.db.branch(b't')
        self.assertEqual(branch.get(0, b'k'), b'v1')
        self.assertEqual(branch.savepoints, [b'sp'])

    def test_duplicate_savepoint_rejected(self):
        self.branch.savepoint(b'sp')
        with self.assertRaises(BranchExists):
            self.branch.savepoint(b'sp')


class PublishTest(BranchTestCase):
    def setUp(self):
        super(PublishTest, self).setUp()
        self.db.put(0, b'a', b'A0')
        self.db.put(0, b'b', b'B0')
        self.db.put(0, b'c', b'C0')

    def test_publish_applies_all_edits(self):
        branch = self.db.read_transaction().create_branch(b't')
        branch.put(0, b'a', b'A1')
        branch.put(0, b'new', b'N')
        branch.delete(0, b'b')
        branch.publish()
        self.assertEqual(self.db.get(0, b'a'), b'A1')
        self.assertEqual(self.db.get(0, b'new'), b'N')
        with self.assertRaises(KeyError):
            self.db.get(0, b'b')
        self.assertEqual(self.db.get(0, b'c'), b'C0')
        self.assertTrue(branch.published)
        with self.assertRaises(BranchClosed):
            branch.put(0, b'a', b'closed')
        with self.assertRaises(BranchClosed):
            branch.publish()

    def test_publish_after_rollback_ignores_reverted_edit(self):
        branch = self.db.read_transaction().create_branch(b't')
        branch.put(0, b'a', b'A1')
        branch.savepoint(b'sp')
        branch.put(0, b'b', b'B1')
        branch.rollback(b'sp')
        branch.publish()
        self.assertEqual(self.db.get(0, b'a'), b'A1')
        self.assertEqual(self.db.get(0, b'b'), b'B0')

    def test_conflict_on_same_key_aborts_whole_publish(self):
        branch = self.db.read_transaction().create_branch(b't')
        branch.put(0, b'a', b'A1')
        branch.put(0, b'c', b'C1')
        # Main store touches ``c`` only after the baseline.
        parser = self.db.read_transaction()  # noqa: F841
        self.db.put(0, b'c', b'C0-reverted')
        self.db.put(0, b'c', b'C0')  # value restored, write still counts
        with self.assertRaises(PublishConflict) as ctx:
            branch.publish()
        self.assertEqual(ctx.exception.conflicts, [(0, b'c')])
        # Nothing was applied, and the branch is still readable/editable.
        self.assertEqual(self.db.get(0, b'a'), b'A0')
        self.assertEqual(branch.get(0, b'a'), b'A1')
        self.assertFalse(branch.published)
        branch.put(0, b'a', b'A2')

    def test_unrelated_main_changes_do_not_block_or_leak(self):
        branch = self.db.read_transaction().create_branch(b't')
        branch.put(0, b'a', b'A1')
        self.db.put(0, b'b', b'B-main')   # different key
        branch.publish()
        self.assertEqual(self.db.get(0, b'a'), b'A1')
        self.assertEqual(self.db.get(0, b'b'), b'B-main')  # preserved

    def test_other_branch_publish_is_a_conflict(self):
        txn = self.db.read_transaction()
        first = txn.create_branch(b'first')
        second = txn.create_branch(b'second')
        first.put(0, b'a', b'first-A')
        second.put(0, b'a', b'second-A')
        first.publish()
        with self.assertRaises(PublishConflict):
            second.publish()
        self.assertEqual(self.db.get(0, b'a'), b'first-A')
        # The rejected branch is still usable, its own view intact.
        self.assertEqual(second.get(0, b'a'), b'second-A')

    def test_publish_empty_branch_is_a_no_op(self):
        branch = self.db.read_transaction().create_branch(b't')
        before = self.db.get(0, b'a')
        branch.publish()
        self.assertEqual(self.db.get(0, b'a'), before)
        self.assertTrue(branch.published)


class ReopenTest(BranchTestCase):
    def test_branches_survive_reopen_and_stay_editable(self):
        for i in range(3):
            self.db.put(0, b'k%d' % i, b'base%d' % i)
        txn = self.db.read_transaction()
        a = txn.create_branch(b'a')
        b = txn.create_branch(b'b')
        a.put(0, b'k0', b'A0')
        b.put(0, b'k1', b'B1')
        b.savepoint(b'sp')
        self.reopen()
        self.assertEqual(sorted(self.db.list_branches()), [b'a', b'b'])
        a2 = self.db.branch(b'a')
        b2 = self.db.branch(b'b')
        self.assertEqual(a2.get(0, b'k0'), b'A0')
        self.assertEqual(b2.get(0, b'k1'), b'B1')
        self.assertEqual(b2.savepoints, [b'sp'])
        # Continue editing after the reopen.
        a2.put(0, b'k2', b'A2')
        a2.publish()
        self.assertEqual(self.db.get(0, b'k0'), b'A0')
        self.assertEqual(self.db.get(0, b'k2'), b'A2')

    def test_published_branch_stays_published_after_reopen(self):
        self.db.put(0, b'k', b'base')
        branch = self.db.read_transaction().create_branch(b't')
        branch.put(0, b'k', b'new')
        branch.publish()
        self.reopen()
        branch = self.db.branch(b't')
        self.assertTrue(branch.published)
        with self.assertRaises(BranchClosed):
            branch.publish()
        self.assertEqual(self.db.get(0, b'k'), b'new')

    def test_unknown_branch_raises(self):
        with self.assertRaises(BranchNotFound):
            self.db.branch(b'missing')

    def test_baseline_includes_patches_at_transaction_point(self):
        self.db.put(0, b'img', b'0123456789' * 8)
        self.db.patch(0, b'img', [(10, 20, b'A' * 10)])
        txn = self.db.read_transaction()
        # A patch after the transaction must not be visible in the branch.
        self.db.patch(0, b'img', [(30, 40, b'Z' * 10)])
        branch = txn.create_branch(b't')
        expected = bytearray(b'0123456789' * 8)
        expected[10:20] = b'A' * 10
        self.assertEqual(branch.get(0, b'img'), bytes(expected))
        self.assertEqual(branch.get_range(0, b'img', 5, 45),
                         bytes(expected[5:45]))
        # And it still reads that way after the source files are merged.
        self.db.rotate()
        merged = self.db.merge(self.db._immutable)
        if merged is not None:
            merged.close()
        self.reopen()
        branch = self.db.branch(b't')
        self.assertEqual(branch.get(0, b'img'), bytes(expected))


class MergeInteractionTest(BranchTestCase):
    def test_baseline_survives_merge_and_reopen(self):
        values = {}
        for i in range(32):
            values[i] = blob(2048, i)
            self.db.put(0, b'k%d' % i, values[i])
        branch = self.db.read_transaction().create_branch(b't')
        for i in range(32):
            self.db.put(0, b'k%d' % i, b'REPLACED' * 256)
        self.db.rotate()
        merged = self.db.merge(self.db._immutable)
        if merged is not None:
            merged.close()
        self.reopen()
        branch = self.db.branch(b't')
        for i in range(32):
            self.assertEqual(branch.get(0, b'k%d' % i), values[i])
        branch.put(0, b'k0', b'TRIAL')
        with self.assertRaises(PublishConflict):
            branch.publish()

    def test_two_transactions_readable_and_write_succeeds_during_merge(self):
        for i in range(64):
            self.db.put(0, b'k%d' % i, blob(1000, i))
        self.db.rotate()
        first = self.db.read_transaction()
        for i in range(64):
            self.db.put(0, b'k%d' % i, blob(1000, 1000 + i))
        self.db.rotate()
        second = self.db.read_transaction()

        started = threading.Event()
        release = threading.Event()
        orig_write = tc.DataFile.write

        def hooked(data_file, row_type, key, value):
            result = orig_write(data_file, row_type, key, value)
            if isinstance(data_file, tc.TempDataFile):
                started.set()
                release.wait(10)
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

        thread = threading.Thread(target=do_merge)
        try:
            thread.start()
            self.assertTrue(started.wait(10))
            first.get_range(0, b'k0', 0, 16)
            second.get_range(0, b'k0', 0, 16)
            # A plain write must be acknowledged before the merge finishes.
            self.db.put(0, b'during', b'ok')
            release.set()
            thread.join(20)
        finally:
            tc.DataFile.write = orig_write
            release.set()
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(self.db.get(0, b'during'), b'ok')
        self.reopen()
        self.assertEqual(self.db.get(0, b'during'), b'ok')


class CrashRecoveryTest(unittest.TestCase):
    """Run a child process that is SIGKILLed mid-operation, then recover."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_crash_')
        self.path = os.path.join(self.dir, 'db')
        self.addCleanup(shutil.rmtree, self.dir, True)

    def _run_child(self, script):
        proc = subprocess.run([sys.executable, '-c', script, self.path],
                              cwd=os.path.dirname(os.path.dirname(
                                  os.path.abspath(__file__))),
                              capture_output=True, timeout=60)
        return proc

    def _seed(self, n=6, size=4096):
        db = Tritcask(self.path, auto_merge=False)
        base = {}
        for i in range(n):
            key = b'k%d' % i
            base[i] = blob(size, i)
            db.put(0, key, base[i])
        branch = db.read_transaction().create_branch(b't')
        trial = {}
        for i in range(n):
            key = b'k%d' % i
            trial[i] = blob(size, 1000 + i)
            branch.put(0, key, trial[i])
        db.shutdown()
        return base, trial

    def test_mid_publish_crash_is_atomic_and_retryable(self):
        base, trial = self._seed()
        script = '''
import os, sys, signal
sys.path.insert(0, ".")
import tritcask.tritcask as tc
from tritcask import Tritcask
db = Tritcask(sys.argv[1], auto_merge=False)
orig = tc.TempDataFile.make_immutable
def die(self):
    os.kill(os.getpid(), signal.SIGKILL)
tc.TempDataFile.make_immutable = die
db.branch(b"t").publish()
'''
        result = self._run_child(script)
        self.assertEqual(result.returncode, -signal.SIGKILL)
        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        # No half-applied publish: each key is wholly old or wholly new,
        # and since the marker never landed the store is wholly old.
        for i in range(len(base)):
            self.assertEqual(db.get(0, b'k%d' % i), base[i])
        branch = db.branch(b't')
        self.assertFalse(branch.published)
        self.assertEqual(branch.get(0, b'k0'), trial[0])
        # The original branch can still be published successfully.
        branch.publish()
        for i in range(len(trial)):
            self.assertEqual(db.get(0, b'k%d' % i), trial[i])

    def test_crash_after_publish_rename_keeps_full_state(self):
        base, trial = self._seed()
        # Crash *after* the publish output is renamed into place but before
        # the branch marker is written: recovery must show the complete new
        # state (never a half set).
        script = '''
import os, sys, signal
sys.path.insert(0, ".")
import tritcask.tritcask as tc
from tritcask import Tritcask
db = Tritcask(sys.argv[1], auto_merge=False)
orig = tc.Tritcask._finish_publish
def die(self, branch):
    os.kill(os.getpid(), signal.SIGKILL)
tc.Tritcask._finish_publish = die
db.branch(b"t").publish()
'''
        result = self._run_child(script)
        self.assertEqual(result.returncode, -signal.SIGKILL)
        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        values = set(db.get(0, b'k%d' % i) for i in range(len(trial)))
        expected = set(trial[i] for i in range(len(trial)))
        self.assertEqual(values, expected)

    def test_torn_branch_log_drops_only_tail(self):
        db = Tritcask(self.path, auto_merge=False)
        db.put(0, b'k', b'orig')
        branch = db.read_transaction().create_branch(b't')
        branch.put(0, b'k', b'first')
        branch.savepoint(b'sp')
        branch.put(0, b'k', b'second')
        directory = branch.directory
        db.shutdown()
        # Simulate a torn final append (power loss mid-write).
        with open(os.path.join(directory, 'log'), 'ab') as fobj:
            fobj.write(b'\x00\x00\x01\x00garbage-tail')
        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        branch = db.branch(b't')
        self.assertEqual(branch.get(0, b'k'), b'second')
        self.assertEqual(branch.savepoints, [b'sp'])
        # Editing continues cleanly after the torn tail was truncated.
        branch.put(0, b'k', b'third')
        db.shutdown()
        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        self.assertEqual(db.branch(b't').get(0, b'k'), b'third')


class SpaceBoundTest(unittest.TestCase):
    """The documented 12 MiB budget on the reference workload."""

    def test_growth_stays_within_budget(self):
        directory = tempfile.mkdtemp(prefix='tritcask_space_')
        self.addCleanup(shutil.rmtree, directory, True)
        path = os.path.join(directory, 'db')
        db = Tritcask(path, auto_merge=False)
        try:
            keys = [b'k%04d' % i for i in range(4096)]
            base_values = {}
            for i, key in enumerate(keys):
                value = blob(65536, i)
                base_values[key] = value
                db.put(0, key, value)
            # The workload starts from an already merged library.
            db.rotate()
            merged = db.merge(db._immutable)
            if merged is not None:
                merged.close()
            before = allocated_bytes(path)

            txn = db.read_transaction()
            branches = [txn.create_branch(('br%d' % n).encode())
                        for n in range(8)]
            trial_values = {}
            for n, branch in enumerate(branches):
                for j in range(8):
                    index = n * 8 + j
                    key = keys[index]
                    value = blob(65536, 100000 + index)
                    trial_values[(n, key)] = value
                    branch.put(0, key, value)
            after = allocated_bytes(path)
            growth = after - before
            self.assertLessEqual(growth, 12 * 1024 * 1024,
                                 'grew by %.2f MiB' % (growth / 1048576.0))

            # Every branch can still be read and published from the store.
            for n, branch in enumerate(branches):
                for j in range(8):
                    key = keys[n * 8 + j]
                    self.assertEqual(branch.get(0, key),
                                     trial_values[(n, key)])
                # Baseline values for untouched keys remain visible.
                self.assertEqual(branch.get(0, keys[4000]),
                                 base_values[keys[4000]])
            for n, branch in enumerate(branches):
                branch.publish()
            for n in range(8):
                for j in range(8):
                    key = keys[n * 8 + j]
                    self.assertEqual(db.get(0, key),
                                     trial_values[(n, key)])
        finally:
            db.shutdown()


if __name__ == '__main__':
    unittest.main()
