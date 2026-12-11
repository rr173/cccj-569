#
# Tests for named official-change subscriptions: traversable baselines,
# ordered paged commit delivery, whole multi-key publishes, durable
# per-subscriber acknowledgements, history reclamation/expiry, compaction
# interaction, crash recovery and the 24 MiB two-subscriber space bound.
#
# These tests use only the standard library plus the tritcask package so
# they run with plain ``python -m unittest discover`` as well as tox.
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
    CursorExpired,
    SubscriptionExists,
    SubscriptionNotFound,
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


def drain(sub, cursor=None, limit=4, ack=False):
    """Drain every commit from ``cursor`` (default: handle position).

    Returns ``(commits, final_cursor)``.  When ``ack`` is true every page
    cursor is acknowledged.
    """
    if cursor is None:
        cursor = sub.cursor
    all_commits = []
    while True:
        page = sub.read(cursor, max_commits=limit)
        all_commits.extend(page.commits)
        if ack:
            sub.ack(page.next_cursor)
        cursor = page.next_cursor
        if not page.commits:
            return all_commits, cursor


def replay_from_baseline(sub):
    """Build a ``(row_type, key) -> bytes`` map from the subscription baseline."""
    state = {}
    baseline = sub.baseline
    for row_type, key in baseline.keys():
        state[(row_type, key)] = baseline.get(row_type, key)
    return state


class SubscriptionTestCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_sub_')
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


class BaselineAndPagingTest(SubscriptionTestCase):
    def test_new_subscription_has_baseline_and_start_cursor(self):
        self.db.put(0, b'k', b'v0')
        sub = self.db.subscribe(b'terminal')
        self.assertEqual(sub.name, b'terminal')
        self.assertEqual(sub.start_cursor, 1)
        self.assertEqual(sub.baseline.seq, 1)
        self.assertEqual(sub.ack_cursor, 1)
        self.assertEqual(sub.baseline.keys(), [(0, b'k')])
        self.assertEqual(sub.baseline.get(0, b'k'), b'v0')
        # str names are accepted too.
        sub2 = self.db.subscribe('str-terminal')
        self.assertEqual(sub2.name, b'str-terminal')

    def test_baseline_is_a_traversable_snapshot(self):
        for i in range(5):
            self.db.put(i, b'key%d' % i, b'base%d' % i)
        sub = self.db.subscribe(b't')
        baseline = sub.baseline
        self.assertEqual(sorted(baseline.keys()),
                         [(i, b'key%d' % i) for i in range(5)])
        items = dict(((rt, k), v) for (rt, k), v in baseline.items())
        self.assertEqual(items[(0, b'key0')], b'base0')
        # Later writes do not move the baseline.
        self.db.put(0, b'key0', b'new')
        self.assertEqual(baseline.get(0, b'key0'), b'base0')
        baseline.close()

    def test_cursor_continuation_exactly_follows_baseline(self):
        self.db.put(0, b'k', b'before')
        sub = self.db.subscribe(b't')
        start = sub.start_cursor
        expected = []
        for i in range(7):
            value = b'v%d' % i
            self.db.put(0, b'k', value)
            expected.append((start + i + 1, value))
        commits, end = drain(sub, cursor=start, limit=3)
        self.assertEqual([c.seq for c in commits],
                         [seq for seq, _ in expected])
        self.assertEqual([c.changes[0].value for c in commits],
                         [v for _, v in expected])
        self.assertEqual(end, start + 7)
        # An empty page at the head returns the same cursor.
        empty = sub.read(end, max_commits=3)
        self.assertEqual(list(empty.commits), [])
        self.assertEqual(empty.next_cursor, end)
        self.assertFalse(empty.has_more)

    def test_paging_respects_limit_order_and_next_cursor(self):
        sub = self.db.subscribe(b't')  # empty baseline at seq 0
        for i in range(10):
            self.db.put(0, b'k', b'v%02d' % i)
        cursor = sub.start_cursor
        pages = []
        for _ in range(4):
            page = sub.read(cursor, max_commits=3)
            pages.append(page)
            cursor = page.next_cursor
        self.assertEqual([len(p) for p in pages], [3, 3, 3, 1])
        seqs = [c.seq for p in pages for c in p.commits]
        self.assertEqual(seqs, list(range(1, 11)))
        self.assertTrue(pages[0].has_more)
        self.assertFalse(pages[-1].has_more)
        # Page aliases expose the same cursor.
        self.assertEqual(pages[0].cursor, pages[0].next_cursor)
        self.assertEqual(pages[0].next, pages[0].next_cursor)
        self.assertEqual(len(pages[0]), 3)
        self.assertEqual(pages[0][0].seq, 1)
        self.assertEqual(list(pages[0]), list(pages[0].commits))

    def test_trial_then_restore_delivers_both_official_commits(self):
        # The motivating outage scenario: trial value, then restore to the
        # original.  A fresh read transaction sees only the original, but the
        # subscription must deliver both intermediate commits.
        self.db.put(0, b'calibration', b'ORIGINAL')
        sub = self.db.subscribe(b'terminal')
        self.db.put(0, b'calibration', b'TRIAL-RUN')
        self.db.put(0, b'calibration', b'ORIGINAL')  # same value restored
        commits, _ = drain(sub)
        self.assertEqual(len(commits), 2)
        self.assertEqual([c.changes[0].value for c in commits],
                         [b'TRIAL-RUN', b'ORIGINAL'])
        # Even a redundant rewrite of the identical current value is a commit.
        self.db.put(0, b'calibration', b'ORIGINAL')
        page = sub.read(sub.start_cursor, max_commits=10)
        self.assertEqual(len(page.commits), 3)
        self.assertEqual(page.commits[-1].changes[0].value, b'ORIGINAL')

    def test_put_patch_delete_are_each_one_commit(self):
        self.db.put(0, b'img', b'0123456789' * 8)
        self.db.put(1, b'other', b'x')
        sub = self.db.subscribe(b't')
        self.db.put(0, b'img', b'full-new-image')
        self.db.patch(0, b'img', [(0, 4, b'WXYZ')])
        self.db.delete(1, b'other')
        self.db.put(2, b'new', b'fresh')
        commits, _ = drain(sub)
        self.assertEqual([c.kind for c in commits],
                         ['put', 'patch', 'delete', 'put'])
        patch_commit = commits[1]
        self.assertEqual(patch_commit.changes[0].kind, 'patch')
        self.assertEqual(patch_commit.changes[0].intervals,
                         ((0, 4, b'WXYZ'),))
        self.assertTrue(commits[2].changes[0].is_delete)
        self.assertIsNone(commits[2].changes[0].value)

    def test_multi_key_publish_is_one_commit_never_split(self):
        self.db.put(0, b'a', b'A0')
        self.db.put(0, b'b', b'B0')
        sub = self.db.subscribe(b't')
        txn = self.db.read_transaction()
        branch = txn.create_branch(b'candidate')
        branch.put(0, b'a', b'A1')
        branch.put(0, b'new', b'N')
        branch.delete(0, b'b')
        branch.put(1, b'row', b'R')
        branch.publish()
        # A page limit of one must still return the whole publication.
        page = sub.read(sub.start_cursor, max_commits=1)
        self.assertEqual(len(page.commits), 1)
        commit = page.commits[0]
        self.assertEqual(commit.kind, 'publish')
        self.assertEqual(len(commit.changes), 4)
        self.assertEqual(
            [(ch.kind, ch.row_type, ch.key) for ch in commit.changes],
            [('put', 0, b'a'), ('put', 0, b'new'),
             ('delete', 0, b'b'), ('put', 1, b'row')])
        self.assertEqual(page.next_cursor, commit.seq)
        self.assertFalse(page.has_more)
        # Nothing else follows.
        self.assertEqual(sub.read(commit.seq).commits, ())

    def test_unpublished_branch_rejected_publish_and_merge_are_silent(self):
        self.db.put(0, b'k', b'v0')
        sub = self.db.subscribe(b't')
        txn = self.db.read_transaction()  # pinned at seq 1
        trial = txn.create_branch(b'trial')
        trial.put(0, b'k', b'trial-value')  # unpublished: not an official commit
        trial.put(0, b'other', b'x')
        # A conflicting branch is based on a transaction opened before the
        # main-store change that will invalidate it.
        conflict_txn = self.db.read_transaction()
        conflict_branch = conflict_txn.create_branch(b'conflict')
        conflict_branch.put(0, b'k', b'would-clobber')
        # A conflicting, rejected publication writes nothing official.
        self.db.put(0, b'k', b'changed-after-baseline')
        with self.assertRaises(Exception):
            conflict_branch.publish()
        # Compaction itself is not a change.
        self.db.rotate()
        merged = self.db.merge(self.db._immutable)
        if merged is not None:
            merged.close()
        commits, _ = drain(sub)
        # Only the main-store put of 'changed-after-baseline' is official.
        self.assertEqual(len(commits), 1)
        self.assertEqual(commits[0].changes[0].key, b'k')
        self.assertEqual(commits[0].changes[0].value,
                         b'changed-after-baseline')
        # The unpublished trial branch is still intact and readable.
        self.assertEqual(trial.get(0, b'k'), b'trial-value')

    def test_replay_baseline_and_commits_reproduces_state(self):
        # Empty baseline: the subscription must carry the entire history.
        sub = self.db.subscribe(b'replayer')
        expected = {}
        self.db.put(0, b'img', b'0123456789' * 16)
        expected[(0, b'img')] = self.db.get(0, b'img')
        self.db.put(0, b'a', b'alpha')
        expected[(0, b'a')] = b'alpha'
        self.db.patch(0, b'img', [(10, 20, b'X' * 10)])
        expected[(0, b'img')] = self.db.get(0, b'img')
        self.db.put(1, b'b', blob(4096, 7))
        expected[(1, b'b')] = blob(4096, 7)
        self.db.delete(0, b'a')
        expected.pop((0, b'a'))
        # A published multi-key branch.
        br = self.db.read_transaction().create_branch(b'pub')
        br.put(0, b'img', b'fresh-image')
        br.put(0, b'c', b'cee')
        br.delete(1, b'b')
        br.publish()
        expected[(0, b'img')] = b'fresh-image'
        expected[(0, b'c')] = b'cee'
        expected.pop((1, b'b'), None)

        state = replay_from_baseline(sub)
        self.assertEqual(state, {})  # baseline was empty
        commits, _ = drain(sub, limit=2)  # exercise small pages
        for commit in commits:
            commit.apply_to(state)
        self.assertEqual(state, expected)
        # And the replay agrees with the live store without any current reads.
        self.assertEqual(set(state), set(self.db.keys()))


class AckAndResumeTest(SubscriptionTestCase):
    def test_ack_persists_and_resumes_from_last_confirmed(self):
        self.db.put(0, b'k', b'base')  # seq 1
        sub = self.db.subscribe(b'term')
        for i in range(8):
            self.db.put(0, b'k', b'v%d' % i)  # seq 2..9
        page1 = sub.read(sub.start_cursor, max_commits=3)
        self.assertEqual(len(page1), 3)
        self.assertEqual(page1.next_cursor, 4)
        sub.ack(page1.next_cursor)
        self.assertEqual(sub.ack_cursor, page1.next_cursor)
        # Duplicate/older acknowledgements never regress.
        self.assertEqual(sub.ack(page1.commits[0].seq), page1.next_cursor)
        self.assertEqual(sub.ack(page1.next_cursor), page1.next_cursor)

        self.reopen()
        sub2 = self.db.subscribe(b'term')
        self.assertEqual(sub2.ack_cursor, page1.next_cursor)
        # Resume delivers only the unconfirmed remainder (seq 5..9).
        page = sub2.read()
        self.assertEqual([c.seq for c in page.commits], [5, 6, 7, 8, 9])

    def test_unacked_page_is_read_again_after_reopen(self):
        self.db.put(0, b'k', b'base')
        sub = self.db.subscribe(b't')
        for i in range(4):
            self.db.put(0, b'k', b'v%d' % i)
        page = sub.read(sub.start_cursor, max_commits=2)
        sub.ack(page.next_cursor)  # only first page confirmed (through seq 3)
        self.reopen()
        sub2 = self.db.subscribe(b't')
        p = sub2.read()
        self.assertEqual([c.seq for c in p.commits], [4, 5])

    def test_two_subscribers_ack_independently(self):
        self.db.put(0, b'k', b'base')
        fast = self.db.subscribe(b'fast')
        slow = self.db.subscribe(b'slow')
        for i in range(6):
            self.db.put(0, b'k', b'v%d' % i)  # seq 2..7
        fpage = fast.read(fast.start_cursor, max_commits=10)
        fast.ack(fpage.next_cursor)
        spage = slow.read(slow.start_cursor, max_commits=2)
        slow.ack(spage.next_cursor)  # slow only through seq 3
        self.assertEqual(fast.ack_cursor, 7)
        self.assertEqual(slow.ack_cursor, 3)
        self.reopen()
        fast2 = self.db.subscribe(b'fast')
        slow2 = self.db.subscribe(b'slow')
        self.assertEqual(fast2.ack_cursor, 7)
        self.assertEqual(slow2.ack_cursor, 3)
        # Slow can still补齐 its unconfirmed commits.
        missing = slow2.read()
        self.assertEqual([c.seq for c in missing.commits], [4, 5, 6, 7])
        # Fast has nothing pending.
        self.assertEqual(fast2.read().commits, ())

    def test_unknown_and_duplicate_subscription_names(self):
        self.db.subscribe(b'one')
        with self.assertRaises(SubscriptionNotFound):
            self.db.subscription(b'missing')
        with self.assertRaises(SubscriptionExists):
            self.db.create_subscription(b'one')
        # create-or-open subscribe returns the existing handle/state.
        again = self.db.subscribe(b'one')
        self.assertEqual(again.name, b'one')
        self.assertEqual(self.db.list_subscriptions(), [b'one'])
        self.db.subscribe(b'two')
        self.assertEqual(self.db.list_subscriptions(), [b'one', b'two'])


class ReclamationTest(SubscriptionTestCase):
    def test_old_cursor_is_expired_after_reclaim_not_clamped(self):
        self.db.put(0, b'k', b'v0')
        sub = self.db.subscribe(b't')
        for i in range(1, 7):
            self.db.put(0, b'k', b'v%d' % i)
        first_page = sub.read(sub.start_cursor, max_commits=2)
        old_cursor = first_page.commits[0].seq  # a cursor inside history
        mid = sub.read(first_page.next_cursor, max_commits=2)
        sub.ack(mid.next_cursor)  # watermark seq 5
        self.db.compact()
        with self.assertRaises(CursorExpired) as ctx:
            sub.read(old_cursor)
        self.assertEqual(ctx.exception.cursor, old_cursor)
        self.assertEqual(ctx.exception.reclaim_floor, 5)
        # The boundary cursor (== watermark) still serves newer commits.
        boundary = sub.read(5)
        self.assertEqual([c.seq for c in boundary.commits], [6, 7])
        # After reopen the old cursor is still reported expired.
        self.reopen()
        sub2 = self.db.subscribe(b't')
        with self.assertRaises(CursorExpired):
            sub2.read(old_cursor)
        resumed = sub2.read()
        self.assertEqual([c.seq for c in resumed.commits], [6, 7])

    def test_reclaim_keeps_slow_subscriber_commits(self):
        self.db.put(0, b'base', b'x')  # seq 1
        fast = self.db.subscribe(b'fast')
        slow = self.db.subscribe(b'slow')
        for i in range(10):
            self.db.put(0, b'k', blob(256, i))  # seq 2..11
        fp = fast.read(fast.start_cursor, max_commits=20)
        fast.ack(fp.next_cursor)
        sp = slow.read(slow.start_cursor, max_commits=5)
        slow.ack(sp.commits[3].seq)  # slow through the 4th overwrite (seq 5)
        floor = self.db._reclaim_subscription_history()
        self.assertEqual(floor, slow.ack_cursor)
        # Slow's unacked commits remain fully readable (seq 6..11).
        page = slow.read(slow.ack_cursor)
        self.assertEqual(len(page.commits), 6)
        for commit, i in zip(page.commits, range(4, 10)):
            self.assertEqual(commit.changes[0].value, blob(256, i))
        # An old cursor below the floor is invalid.
        with self.assertRaises(CursorExpired):
            slow.read(slow.start_cursor)

    def test_stale_rewrite_temp_is_removed_on_open(self):
        self.db.put(0, b'k', b'v')
        sub = self.db.subscribe(b't')
        for i in range(4):
            self.db.put(0, b'k', b'v%d' % i)
        sub.read(sub.start_cursor)
        self.db.compact()
        self.db.shutdown()
        changes = os.path.join(self.path, 'changes')
        with open(os.path.join(changes, 'changelog.log.rewrite.tmp'), 'wb') as f:
            f.write(b'partial rewrite')
        with open(os.path.join(changes, 'state.json.tmp'), 'wb') as f:
            f.write(b'{}')
        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        self.assertFalse(os.path.exists(
            os.path.join(changes, 'changelog.log.rewrite.tmp')))
        self.assertFalse(os.path.exists(
            os.path.join(changes, 'state.json.tmp')))
        sub2 = db.subscribe(b't')
        commits, _ = drain(sub2)
        self.assertEqual(len(commits), 4)

    def test_publish_commit_survives_compaction_for_slow_subscriber(self):
        self.db.put(0, b'base', b'B0')  # seq 1
        fast = self.db.subscribe(b'fast')
        slow = self.db.subscribe(b'slow')
        # The terminal copies its baseline immediately (its local replica).
        baseline_state = replay_from_baseline(slow)
        self.assertEqual(baseline_state, {(0, b'base'): b'B0'})
        # Ordinary commits seq 2..5.
        for i in range(4):
            self.db.put(0, b'k%d' % i, blob(128, i))
        # One atomic multi-key publish at seq 6.
        branch = self.db.read_transaction().create_branch(b'pub')
        branch.put(0, b'k0', b'published-0')
        branch.put(0, b'k4', b'published-4')
        branch.delete(0, b'k1')
        branch.publish()
        # Fast confirms everything; slow confirms only through seq 3.
        fp = fast.read(fast.start_cursor, max_commits=100)
        self.assertEqual(len(fp.commits), 5)
        fast.ack(fp.next_cursor)
        sp = slow.read(slow.start_cursor, max_commits=2)  # seq 2,3
        slow.ack(sp.next_cursor)  # floor 3
        self.db.compact()
        self.reopen()
        slow2 = self.db.subscribe(b'slow')
        page = slow2.read(cursor=slow2.ack_cursor, max_commits=100)
        seqs = [c.seq for c in page.commits]
        self.assertEqual(seqs, [4, 5, 6])
        publish = page.commits[-1]
        self.assertTrue(publish.is_publish)
        self.assertEqual(len(publish.changes), 3)
        # Replay the retained tail onto the terminal's saved baseline.
        state = dict(baseline_state)
        for commit in page.commits:
            commit.apply_to(state)
        self.assertEqual(state[(0, b'base')], b'B0')
        self.assertEqual(state[(0, b'k0')], b'published-0')
        self.assertEqual(state[(0, b'k4')], b'published-4')
        self.assertNotIn((0, b'k1'), state)
        self.assertEqual(state[(0, b'k2')], blob(128, 2))
        self.assertEqual(state[(0, b'k3')], blob(128, 3))


class CompactionConcurrencyTest(SubscriptionTestCase):
    def test_reads_and_write_succeed_during_compaction(self):
        for i in range(64):
            self.db.put(0, ('k%02d' % i).encode(), blob(1000, i))
        self.db.rotate()
        first = self.db.read_transaction()
        for i in range(64):
            self.db.put(0, ('k%02d' % i).encode(), blob(1000, 1000 + i))
        self.db.rotate()
        second = self.db.read_transaction()

        started = threading.Event()
        release = threading.Event()
        orig_write = tc.DataFile.write
        errors = []

        def hooked(data_file, row_type, key, value):
            result = orig_write(data_file, row_type, key, value)
            if isinstance(data_file, tc.TempDataFile):
                started.set()
                release.wait(10)
            return result

        tc.DataFile.write = hooked

        def do_compact():
            try:
                self.db.compact()
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        thread = threading.Thread(target=do_compact)
        try:
            thread.start()
            self.assertTrue(started.wait(10))
            # The first transaction keeps its opening (first generation).
            self.assertEqual(
                first.get_range(0, b'k00', 0, 16), blob(1000, 0)[:16])
            # A new write is acknowledged while compaction is unfinished.
            self.db.put(0, b'during', b'ok')
            # The second transaction sees its own opening generation and not
            # the write that landed after it opened.
            self.assertEqual(
                second.get_range(0, b'k00', 0, 16),
                blob(1000, 1000)[:16])
            with self.assertRaises(Exception):
                second.get(0, b'during')
            release.set()
            thread.join(30)
        finally:
            tc.DataFile.write = orig_write
            release.set()
        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        first.close()
        second.close()
        self.assertEqual(self.db.get(0, b'during'), b'ok')
        self.reopen()
        self.assertEqual(self.db.get(0, b'during'), b'ok')
        self.assertEqual(self.db.get(0, b'k00'), blob(1000, 1000))


class CrashRecoveryTest(unittest.TestCase):
    """Child processes SIGKILLed mid-commit or mid-compaction."""

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_sub_crash_')
        self.path = os.path.join(self.dir, 'db')
        self.addCleanup(shutil.rmtree, self.dir, True)

    def _run_child(self, script):
        return subprocess.run(
            [sys.executable, '-c', script, self.path],
            cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            capture_output=True, timeout=90)

    def test_torn_change_log_tail_is_discarded(self):
        db = Tritcask(self.path, auto_merge=False)
        db.put(0, b'k', b'v0')
        db.subscribe(b'term')
        for i in range(1, 5):
            db.put(0, b'k', ('v%d' % i).encode())
        db.shutdown()
        log_path = os.path.join(self.path, 'changes', 'changelog.log')
        good_size = os.path.getsize(log_path)
        with open(log_path, 'ab') as fobj:
            fobj.write(b'\x00\x00\x01\x00' + b'garbage-tail' * 6)
            fobj.flush()
            os.fsync(fobj.fileno())
        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        sub = db.subscribe(b'term')
        page = sub.read(sub.start_cursor)
        self.assertEqual([c.seq for c in page.commits], [2, 3, 4, 5])
        self.assertEqual(os.path.getsize(log_path), good_size)
        # Continued writes and another reopen stay clean.
        db.put(0, b'k', b'v5')
        db.shutdown()
        db2 = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db2.shutdown)
        sub2 = db2.subscribe(b'term')
        self.assertEqual(
            [c.seq for c in sub2.read(sub2.start_cursor).commits],
            [2, 3, 4, 5, 6])

    def test_kill_during_last_commit_change_append(self):
        script = '''
import os, sys, signal
sys.path.insert(0, ".")
import tritcask.tritcask as tc
from tritcask import Tritcask
db = Tritcask(sys.argv[1], auto_merge=False)
db.subscribe(b"term")
for i in range(5):
    db.put(0, ("k%d" % i).encode(), b"value-%d" % i)
orig = tc.ChangeLog._write_frame_locked
def dying(self, frame, seq):
    if b"k-last" in frame:
        os.write(self.fd.fileno(), frame[:len(frame) // 2])
        os.fsync(self.fd.fileno())
        os.kill(os.getpid(), signal.SIGKILL)
    return orig(self, frame, seq)
tc.ChangeLog._write_frame_locked = dying
db.put(0, b"k-last", b"last-value")
'''
        result = self._run_child(script)
        self.assertEqual(result.returncode, -signal.SIGKILL,
                         result.stderr.decode()[-2000:])
        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        # The fully written official record is present (it was committed
        # before the subscription frame append was interrupted).
        self.assertEqual(db.get(0, b'k-last'), b'last-value')
        sub = db.subscribe(b'term')
        commits = sub.read(0).commits
        keys = [c.changes[0].key for c in commits]
        self.assertEqual(keys, [b'k0', b'k1', b'k2', b'k3', b'k4'])
        self.assertNotIn(b'k-last', keys)
        # The durable ack position never moved.
        self.assertEqual(sub.ack_cursor, 0)

    def test_kill_mid_compaction_keeps_data_and_acks(self):
        db = Tritcask(self.path, auto_merge=False)
        sub = db.subscribe(b'term')  # empty baseline at seq 0
        values = {}
        for i in range(24):
            key = b'k%02d' % i
            values[key] = blob(4096, i)
            db.put(0, key, values[key])  # seq 1..24
        page = sub.read(sub.start_cursor, max_commits=100)
        self.assertEqual(len(page.commits), 24)
        # Confirm through the 10th commit (sequence 10).
        sub.ack(page.commits[9].seq)
        expected_ack = page.commits[9].seq
        db.shutdown()

        script = '''
import os, sys, signal
sys.path.insert(0, ".")
import tritcask.tritcask as tc
from tritcask import Tritcask
db = Tritcask(sys.argv[1], auto_merge=False)
def die(self):
    os.kill(os.getpid(), signal.SIGKILL)
tc.TempDataFile.make_immutable = die
db.subscribe(b"term")
db.compact()
'''
        result = self._run_child(script)
        self.assertEqual(result.returncode, -signal.SIGKILL,
                         result.stderr.decode()[-2000:])

        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        for key, value in values.items():
            self.assertEqual(db.get(0, key), value)
        sub = db.subscribe(b'term')
        # Already-confirmed cursor did not regress.
        self.assertEqual(sub.ack_cursor, expected_ack)
        # Every committed change is still readable (no reclaim ran).
        all_page = sub.read(0, max_commits=100)
        self.assertEqual(len(all_page.commits), 24)
        # Resume from the durable ack delivers exactly the unconfirmed tail.
        tail = sub.read(cursor=expected_ack).commits
        self.assertEqual([c.seq for c in tail], list(range(11, 25)))
        # Interrupted merge temp files were cleaned on reopen.
        stray = [n for n in os.listdir(db.base_path)
                 if ('.tmp' in n and n.endswith('.tritcask-v1.data'))
                 or n == '.publish-intent.tmp']
        self.assertEqual(stray, [])


class SpaceBoundTest(unittest.TestCase):
    """The documented 24 MiB workload: two subscribers, 16 x 4 MiB rewrites."""

    def test_two_subscribers_slow_ack_keeps_24mib_bound(self):
        directory = tempfile.mkdtemp(prefix='tritcask_sub_space_')
        self.addCleanup(shutil.rmtree, directory, True)
        path = os.path.join(directory, 'db')
        db = Tritcask(path, auto_merge=False)
        KEY = b'calibration-mirror'
        base = blob(4 * 1024 * 1024, 0)
        db.put(0, KEY, base)

        fast = db.subscribe(b'fast-terminal')
        slow = db.subscribe(b'slow-terminal')
        self.assertEqual(fast.baseline.get(0, KEY), base)
        self.assertEqual(slow.baseline.get(0, KEY), base)
        fast.baseline.close()
        slow.baseline.close()

        values = [blob(4 * 1024 * 1024, 1000 + i) for i in range(16)]
        for value in values:
            db.put(0, KEY, value)

        # Fast terminal pages through everything and confirms every page.
        cursor = fast.start_cursor
        while True:
            page = fast.read(cursor, max_commits=2)
            fast.ack(page.next_cursor)
            cursor = page.next_cursor
            if not page.commits:
                break
        self.assertEqual(fast.ack_cursor, 17)

        # Slow terminal confirms only through the 14th overwrite.
        slow_page = slow.read(slow.start_cursor, max_commits=16)
        self.assertEqual(len(slow_page.commits), 16)
        slow.ack(slow_page.commits[13].seq)
        self.assertEqual(slow.ack_cursor, 15)

        # One compaction: data files merged, history reclaimed to the slow
        # ack floor; then close and reopen as the terminal would.
        db.compact()
        db.shutdown()
        db = Tritcask(path, auto_merge=False)
        self.addCleanup(db.shutdown)

        used = allocated_bytes(path)
        self.assertLessEqual(
            used, 24 * 1024 * 1024,
            'database uses %.2f MiB, budget is 24 MiB'
            % (used / 1048576.0))

        # The slow terminal still receives commits 15 and 16 with full bytes.
        slow2 = db.subscribe(b'slow-terminal')
        page = slow2.read()
        self.assertEqual([c.seq for c in page.commits], [16, 17])
        self.assertEqual(page.commits[0].changes[0].value, values[14])
        self.assertEqual(page.commits[1].changes[0].value, values[15])
        for commit in page.commits:
            self.assertEqual(len(commit.changes[0].value), 4 * 1024 * 1024)

        # Fast has nothing left and its old early cursor is expired because
        # the global reclaim floor followed the slow subscriber.
        fast2 = db.subscribe(b'fast-terminal')
        self.assertEqual(fast2.read().commits, ())
        with self.assertRaises(CursorExpired):
            fast2.read(2)

        # The current official value is the 16th overwrite.
        self.assertEqual(db.get(0, KEY), values[15])


if __name__ == '__main__':
    unittest.main()
