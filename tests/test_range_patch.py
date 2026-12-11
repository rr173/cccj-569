#
# Tests for in-value range reads and atomic length-preserving partial
# rewrites (patch WAL + read-only transactions).
#
# These tests use only the standard library so they run with plain
# ``python -m unittest discover`` as well as under the project's tox setup.
#

import os
import shutil
import tempfile
import threading
import unittest

from tritcask import (
    PATCH_WAL_FILENAME,
    InvalidPatch,
    Range,
    RecordNotFound,
    Tritcask,
)
from tritcask.tritcask import (
    DataFile,
    PatchRecord,
    TempDataFile,
    _encode_wal_record,
)


def pattern(n, seed=0):
    return bytes(((i * 1103515245 + seed * 12345 + 7) >> 8) & 0xFF
                 for i in range(n))


class PatchBasicsTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_patch_')
        self.db = Tritcask(os.path.join(self.dir, 'db'), auto_merge=False)
        self.addCleanup(self._shutdown)
        self.key = b'image'
        self.value = pattern(4096, 1)
        self.db.put(0, self.key, self.value)

    def _shutdown(self):
        try:
            self.db.shutdown()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_range_read_forms(self):
        self.assertEqual(self.db.get_range(0, self.key, 10, 20),
                         self.value[10:20])
        self.assertEqual(self.db.get_range(0, self.key, slice(100, 130)),
                         self.value[100:130])
        self.assertEqual(self.db.read_range(0, self.key, 100, 30),
                         self.value[100:130])
        self.assertEqual(self.db.range_get(0, self.key, 0, 4),
                         self.value[0:4])

    def test_patch_forms_and_application(self):
        self.db.patch(0, self.key, [(100, 200, b'A' * 100)])
        expected = bytearray(self.value)
        expected[100:200] = b'A' * 100
        self.db.patch(0, self.key, [(1000, b'BBBB')])
        expected[1000:1004] = b'BBBB'
        self.db.patch(0, self.key, {2000: b'CC'})
        expected[2000:2002] = b'CC'
        self.db.patch(0, self.key, {(3000, 3003): b'DDD'})
        expected[3000:3003] = b'DDD'
        self.db.patch(0, self.key, [Range.at(4000, b'EE')])
        expected[4000:4002] = b'EE'
        self.db.patch(0, self.key, [{'start': 4010, 'end': 4012,
                                     'data': b'FF'}])
        expected[4010:4012] = b'FF'
        self.assertEqual(self.db.get(0, self.key), bytes(expected))
        self.assertEqual(self.db.get_range(0, self.key, 190, 210),
                         b'A' * 10 + self.value[200:210])

    def test_multi_interval_atomic_request(self):
        self.db.patch(0, self.key, [(500, 504, b'WXYZ'),
                                    (600, 602, b'UV')])
        self.assertEqual(self.db.get_range(0, self.key, 500, 504), b'WXYZ')
        self.assertEqual(self.db.get_range(0, self.key, 600, 602), b'UV')
        self.assertEqual(self.db.get_range(0, self.key, 504, 600),
                         self.value[504:600])
        # adjacent intervals are not overlapping
        self.db.patch(0, self.key, [(700, 701, b'1'), (701, 702, b'2')])
        self.assertEqual(self.db.get_range(0, self.key, 700, 702), b'12')

    def test_invalid_requests_rejected_as_a_whole(self):
        before = self.db.get(0, self.key)
        bad = [
            (RecordNotFound, self.db.patch, (0, b'missing',
                                             [(0, 1, b'x')])),
            (InvalidPatch, self.db.patch, (0, self.key, [])),
            (InvalidPatch, self.db.patch, (0, self.key, ())),
            (InvalidPatch, self.db.patch, (0, self.key, {})),
            (InvalidPatch, self.db.patch, (0, self.key, None)),
            (InvalidPatch, self.db.patch, (0, self.key,
                                           [(10, 20, b'a' * 10),
                                            (15, 25, b'b' * 10)])),
            (InvalidPatch, self.db.patch, (0, self.key,
                                           [(4090, 4100, b'x' * 10)])),
            (InvalidPatch, self.db.patch, (0, self.key,
                                           [(-1, 1, b'x')])),
            (InvalidPatch, self.db.patch, (0, self.key,
                                           [(10, 10, b'')])),
            (InvalidPatch, self.db.patch, (0, self.key,
                                           [(10, 20, b'short')])),
            (InvalidPatch, self.db.patch, (0, self.key,
                                           [(10, 12, 'ab')])),
            (ValueError, self.db.patch, (0, u'unicode',
                                         [(0, 1, b'x')])),
        ]
        for exc_type, fn, args in bad:
            with self.assertRaises(exc_type):
                fn(*args)
        self.assertEqual(self.db.get(0, self.key), before)
        # nothing was appended to the WAL for the rejected requests
        wal = os.path.join(self.dir, 'db', PATCH_WAL_FILENAME)
        self.assertFalse(os.path.exists(wal))

    def test_patch_after_delete_and_recreate(self):
        self.db.put(1, b'tmp', b'value')
        self.db.delete(1, b'tmp')
        with self.assertRaises(KeyError):
            self.db.patch(1, b'tmp', [(0, 1, b'x')])
        with self.assertRaises(KeyError):
            self.db.get(1, b'tmp')
        self.db.put(1, b'tmp', b'new-value')
        self.db.patch(1, b'tmp', [(0, 3, b'XYZ')])
        self.assertEqual(self.db.get(1, b'tmp'), b'XYZ-value')

    def test_row_type_namespacing(self):
        self.db.put(0, b'k', b'row0')
        self.db.put(7, b'k', b'row7')
        self.db.patch(0, b'k', [(0, 3, b'R0!')])
        self.assertEqual(self.db.get(0, b'k'), b'R0!0')
        self.assertEqual(self.db.get(7, b'k'), b'row7')


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_snap_')
        self.path = os.path.join(self.dir, 'db')
        self.db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(self._cleanup)
        self.key = b'img'
        self.value = pattern(8192, 3)
        self.db.put(0, self.key, self.value)

    def _cleanup(self):
        try:
            self.db.shutdown()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_two_transactions_pin_different_points(self):
        txn_old = self.db.read_transaction()
        self.db.patch(0, self.key, [(100, 200, b'A' * 100)])
        txn_mid = self.db.snapshot()
        self.db.patch(0, self.key, [(100, 200, b'Z' * 100)])
        self.assertEqual(txn_old.get(0, self.key), self.value)
        self.assertEqual(txn_old.get_range(0, self.key, 100, 200),
                         self.value[100:200])
        self.assertEqual(txn_mid.get_range(0, self.key, 100, 200),
                         b'A' * 100)
        self.assertEqual(self.db.get_range(0, self.key, 100, 200),
                         b'Z' * 100)
        with self.db.transaction() as txn_new:
            self.assertEqual(txn_new.get(0, self.key), self.db.get(0, self.key))
        txn_old.close()
        txn_mid.close()

    def test_txn_survives_merge_and_reads_late(self):
        # Two transactions opened at different points: txn_old before any
        # patch, txn_mid after the first patch.
        txn_old = self.db.read_transaction()
        self.db.patch(0, self.key, [(1000, 1100, b'M' * 100)])
        self.db.rotate()  # the image base moves into an immutable file
        for i in range(10):
            self.db.put(0, ('f%02d' % i).encode(), pattern(500, i))
        self.db.rotate()  # a second immutable file with fillers
        txn_mid = self.db.read_transaction()

        # Block the merge destination write until the merge-time patch lands.
        orig_write = DataFile.write
        started = threading.Event()
        release = threading.Event()

        def hooked(self, row_type, key, value):
            result = orig_write(self, row_type, key, value)
            if isinstance(self, TempDataFile):
                started.set()
                release.wait(10)
            return result

        DataFile.write = hooked
        merge_error = []

        def do_merge():
            try:
                f = self.db.merge(self.db._immutable)
                if f is not None:
                    f.close()
            except Exception as exc:  # pragma: no cover
                merge_error.append(exc)

        t = threading.Thread(target=do_merge)
        t.start()
        self.assertTrue(started.wait(10))
        # Both transactions are readable while the merge is in flight.
        self.assertEqual(txn_old.get_range(0, self.key, 0, 64),
                         self.value[0:64])
        self.assertEqual(txn_mid.get_range(0, self.key, 1000, 1100),
                         b'M' * 100)
        # A new legal patch must be acknowledged before merge finishes.
        self.db.patch(0, self.key, [(2000, 2100, b'N' * 100)])
        txn_during = self.db.read_transaction()
        self.assertEqual(txn_during.get_range(0, self.key, 2000, 2100),
                         b'N' * 100)
        release.set()
        t.join(20)
        self.assertFalse(t.is_alive())
        self.assertEqual(merge_error, [])
        DataFile.write = orig_write

        # After merge the old transactions still read their own point in
        # time, including ranges first accessed only now.
        self.assertEqual(txn_old.get(0, self.key), self.value)
        self.assertEqual(txn_old.get_range(0, self.key, 1000, 1100),
                         self.value[1000:1100])
        v1 = bytearray(self.value)
        v1[1000:1100] = b'M' * 100
        self.assertEqual(txn_mid.get(0, self.key), bytes(v1))
        self.assertEqual(txn_mid.get_range(0, self.key, 2000, 2100),
                         self.value[2000:2100])
        # A reader opened during the merge sees M and N.
        expected = bytearray(v1)
        expected[2000:2100] = b'N' * 100
        self.assertEqual(txn_during.get(0, self.key), bytes(expected))
        # Current readers see the complete revised image.
        self.assertEqual(self.db.get(0, self.key), bytes(expected))
        txn_old.close()
        txn_mid.close()
        txn_during.close()

        # Reopen: the WAL overlay replays on top of the merged base.
        self.db.shutdown()
        db2 = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db2.shutdown)
        self.assertEqual(db2.get(0, self.key), bytes(expected))


class ConcurrencyTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_conc_')
        self.db = Tritcask(os.path.join(self.dir, 'db'), auto_merge=False)
        self.addCleanup(self._cleanup)
        self.key = b'k'
        self.base = b'\x00' * (256 * 1024)
        self.db.put(0, self.key, self.base)

    def _cleanup(self):
        try:
            self.db.shutdown()
        except Exception:
            pass
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_disjoint_concurrent_patches(self):
        n_threads = 12
        per = 16
        rlen = 64
        barrier = threading.Barrier(n_threads)
        errors = []

        def worker(t):
            try:
                ranges = []
                for j in range(per):
                    off = (t * per + j) * rlen
                    marker = bytes([(t * 7 + j) & 0xFF]) * rlen
                    ranges.append((off, off + rlen, marker))
                barrier.wait()
                self.db.patch(0, self.key, ranges)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(t,))
                   for t in range(n_threads)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
            self.assertFalse(t.is_alive())
        self.assertEqual(errors, [])
        final = self.db.get(0, self.key)
        for t in range(n_threads):
            for j in range(per):
                off = (t * per + j) * rlen
                marker = bytes([(t * 7 + j) & 0xFF]) * rlen
                self.assertEqual(final[off:off + rlen], marker)

    def test_overlapping_patches_leave_one_consistent_winner(self):
        region = 4096
        n = 32
        barrier = threading.Barrier(n)
        markers = [bytes([0x40 + i]) * region for i in range(n)]

        def worker(i):
            barrier.wait()
            self.db.patch(0, self.key, [(1000, 1000 + region, markers[i])])

        threads = [threading.Thread(target=worker, args=(i,))
                   for i in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        final = self.db.get(0, self.key)
        self.assertIn(final[1000:1000 + region], markers)
        # WAL replay after reopen reproduces the same committed order.
        self.db.shutdown()
        db2 = Tritcask(os.path.join(self.dir, 'db'), auto_merge=False)
        self.addCleanup(db2.shutdown)
        self.assertEqual(db2.get(0, self.key), final)


class WalRecoveryTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix='tritcask_wal_')
        self.path = os.path.join(self.dir, 'db')
        self.db = Tritcask(self.path, auto_merge=False)
        self.key = b'img'
        self.value = pattern(65536, 9)
        self.db.put(0, self.key, self.value)
        self.db.patch(0, self.key, [(100, 200, b'A' * 100)])
        self.db.patch(0, self.key, [(1000, 1010, b'B' * 10)])
        self.db.shutdown()

    def tearDown(self):
        shutil.rmtree(self.dir, ignore_errors=True)

    def test_complete_records_survive_reopen(self):
        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        expected = bytearray(self.value)
        expected[100:200] = b'A' * 100
        expected[1000:1010] = b'B' * 10
        self.assertEqual(db.get(0, self.key), bytes(expected))
        db.patch(0, self.key, [(5000, 5004, b'NEW!')])
        self.assertEqual(db.get_range(0, self.key, 5000, 5004), b'NEW!')

    def test_torn_final_record_is_discarded_and_wal_repaired(self):
        wal_path = os.path.join(self.path, PATCH_WAL_FILENAME)
        good_size = os.path.getsize(wal_path)
        record = PatchRecord(seq=99, row_type=0, key=self.key,
                             value_len=len(self.value),
                             intervals=((5000, 6000, b'C' * 1000),))
        frame = _encode_wal_record(1, record.seq, record.row_type,
                                   record.key, record.value_len,
                                   record.intervals)
        with open(wal_path, 'ab') as f:
            f.write(frame[:len(frame) // 2])
            f.flush()
            os.fsync(f.fileno())

        db = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db.shutdown)
        # The incomplete P3 did not take effect.
        self.assertEqual(db.get_range(0, self.key, 5000, 6000),
                         self.value[5000:6000])
        # Earlier confirmed patches are still there.
        self.assertEqual(db.get_range(0, self.key, 100, 200), b'A' * 100)
        self.assertEqual(db.get_range(0, self.key, 1000, 1010), b'B' * 10)
        # The torn tail was truncated.
        self.assertEqual(os.path.getsize(wal_path), good_size)
        # Continued writes work and survive another reopen.
        db.patch(0, self.key, [(7000, 7002, b'QZ')])
        db.shutdown()
        db2 = Tritcask(self.path, auto_merge=False)
        self.addCleanup(db2.shutdown)
        self.assertEqual(db2.get_range(0, self.key, 7000, 7002), b'QZ')
        self.assertEqual(db2.get_range(0, self.key, 5000, 6000),
                         self.value[5000:6000])


class OldLibraryCompatibilityTest(unittest.TestCase):
    def test_library_without_wal_keeps_working(self):
        directory = tempfile.mkdtemp(prefix='tritcask_old_')
        try:
            path = os.path.join(directory, 'db')
            db = Tritcask(path, auto_merge=False)
            db.put(0, b'legacy', b'plain-bytes')
            db.shutdown()
            # No patch WAL was ever created.
            self.assertFalse(os.path.exists(
                os.path.join(path, PATCH_WAL_FILENAME)))
            db2 = Tritcask(path, auto_merge=False)
            self.addCleanup(db2.shutdown)
            self.assertEqual(db2.get(0, b'legacy'), b'plain-bytes')
            # First patch lazily creates the WAL.
            db2.patch(0, b'legacy', [(0, 5, b'PLAIN')])
            self.assertEqual(db2.get(0, b'legacy'), b'PLAIN-bytes')
            db2.shutdown()
            db3 = Tritcask(path, auto_merge=False)
            self.addCleanup(db3.shutdown)
            self.assertEqual(db3.get(0, b'legacy'), b'PLAIN-bytes')
        finally:
            shutil.rmtree(directory, ignore_errors=True)


if __name__ == '__main__':
    unittest.main()
