# tritcask - key/value store
#
# Author: Guillermo Gonzalez <guillermo.gonzalez@canonical.com>
#
# Copyright 2010-2012 Canonical Ltd.
#
# This program is free software: you can redistribute it and/or modify it
# under the terms of the GNU General Public License version 3, as published
# by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranties of
# MERCHANTABILITY, SATISFACTORY QUALITY, or FITNESS FOR A PARTICULAR
# PURPOSE.  See the GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License along
# with this program.  If not, see <http://www.gnu.org/licenses/>.
#
# In addition, as a special exception, the copyright holders give
# permission to link the code of portions of this program with the
# OpenSSL library under certain conditions as described in each
# individual source file, and distribute linked combinations
# including the two.
# You must obey the GNU General Public License in all respects
# for all of the code used other than OpenSSL.  If you modify
# file(s) with this exception, you may extend this exception to your
# version of the file(s), but you are not obligated to do so.  If you
# do not wish to do so, delete this exception statement from your
# version.  If you delete this exception statement from all source
# files in the program, then also delete it here.
"""Bitcask-like (row_type,key)/value store."""

from __future__ import division

import contextlib
import logging
import mmap
import os
import shutil
import struct
import sys
import threading
import time
import tempfile
import uuid
import zlib

try:
    import cPickle as pickle
except ImportError:
    # alternate import for py3
    import pickle

from operator import attrgetter
from collections import namedtuple

try:
    from UserDict import DictMixin
except ImportError:
    try:
        # for py3 < 3.3
        from collections import MutableMapping as DictMixin
    except ImportError:
        from collections.abc import MutableMapping as DictMixin

crc32_fmt = '>I'  # from Py3 the crc will be 0->2**32-1
crc32_size = struct.calcsize(crc32_fmt)
crc32_struct = struct.Struct(crc32_fmt)

header_fmt = '>diii'
header_size = struct.calcsize(header_fmt)
header_struct = struct.Struct(header_fmt)

hint_header_fmt = '>diiii'
hint_header_size = struct.calcsize(hint_header_fmt)
hint_header_struct = struct.Struct(hint_header_fmt)

TOMBSTONE = str(uuid.uuid5(uuid.NAMESPACE_OID, 'TOMBSTONE')).encode('ascii')
TOMBSTONE_POS = -1

LIVE = '.live'
INACTIVE = '.inactive'
HINT = '.hint'
DEAD = '.dead'
BROKEN = '.broken'

VERSION = 'v1'
FILE_SUFFIX = '.tritcask-%s.data' % VERSION

EXTRA_SEEK = False
if sys.platform == 'win32':
    EXTRA_SEEK = True

logger = logging.getLogger('tritcask')


class BadCrc(Exception):
    """A Exception for Bad CRC32."""


class BadHeader(Exception):
    """A Exception for Bad header value."""


# ---------------------------------------------------------------------------
# In-value range reads and atomic, length-preserving range rewrites.
#
# Partial rewrites are *not* written as whole new values into the append-only
# data files (that would cost a full image per edit).  Instead each committed
# patch is a self-contained record in a small write-ahead patch log
# (``patches.wal``).  The data files keep holding the original full image and
# the patch records form an ordered overlay on top of the base value.
# Read-only transactions pin a global commit sequence and therefore see the
# complete record as of the moment they were opened, even while a merge runs
# or after it finishes.
# ---------------------------------------------------------------------------

PATCH_WAL_FILENAME = 'patches.wal'
PATCH_WAL_MAGIC = b'TPWL'  # Tritcask Patch WAL
PATCH_WAL_VERSION = 1

WAL_REC_PATCH = 1
WAL_REC_RESET = 2
WAL_RESET_PUT = b'put'
WAL_RESET_DELETE = b'del'

# A single WAL frame payload larger than this is considered garbage/torn.
# Generous: a patch may replace a large fraction of a big image in one
# request; the length prefix is uint32 so the hard ceiling is ~4 GiB.
WAL_MAX_PAYLOAD = 1024 * 1024 * 1024


class TritcaskPatchError(Exception):
    """Base class for in-value range patch failures."""


class InvalidPatch(ValueError, TritcaskPatchError):
    """A patch request is empty, malformed, overlapping or out of bounds."""


class RecordNotFound(KeyError, ValueError, TritcaskPatchError):
    """The record targeted by a range read or patch does not exist.

    It is a :class:`KeyError` (like ``Tritcask.get`` on a missing key), a
    :class:`ValueError` (the request cannot be applied to the current
    store) and a :class:`TritcaskPatchError`.
    """

    def __init__(self, row_type, key):
        self.row_type = row_type
        self.key = key
        super(RecordNotFound, self).__init__((row_type, key))


class Range(namedtuple('Range', ['start', 'end', 'data'])):
    """A half-open byte interval ``[start, end)`` and its replacement bytes.

    ``len(data)`` must equal ``end - start`` (rewrites never change the
    length of the value).  Instances are accepted by
    :meth:`Tritcask.patch` together with plain ``(start, end, data)`` and
    ``(start, data)`` tuples.
    """

    __slots__ = ()

    def __new__(cls, start, end, data):
        data = bytes(data)
        return super(Range, cls).__new__(
            cls, int(start), int(end), data)

    @classmethod
    def at(cls, start, data):
        """Build a range from an offset and the replacement bytes."""
        data = bytes(data)
        return cls(int(start), int(start) + len(data), data)

    @property
    def length(self):
        """Number of bytes covered by the interval."""
        return self.end - self.start


# Common alternative names for the interval specification.
Interval = Range
Patch = Range

PatchRecord = namedtuple('PatchRecord',
                         ['seq', 'row_type', 'key', 'value_len', 'intervals'])

WalRecord = namedtuple('WalRecord',
                       ['rec_type', 'seq', 'row_type', 'key', 'value_len',
                        'intervals', 'reset_kind'])


_BaseVersion = namedtuple('_BaseVersion', ['seq', 'entry'])
_FullVersion = namedtuple('_FullVersion', ['seq', 'entry'])
_DeleteVersion = namedtuple('_DeleteVersion', ['seq'])
_PatchVersion = namedtuple('_PatchVersion', ['seq', 'record'])


def _read_exact(fobj, size):
    """Read exactly ``size`` bytes, returning a shorter bytes on EOF."""
    chunks = []
    remaining = size
    while remaining > 0:
        chunk = fobj.read(remaining)
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b''.join(chunks)


def _encode_wal_record(rec_type, seq, row_type, key, value_len, intervals,
                       reset_kind=None):
    """Encode one framed WAL record.

    The on-disk frame is ``u32 payload_len || payload || u32 crc32`` where
    the trailing CRC is part of the payload.  A torn/short tail therefore
    fails either the length read or the CRC check and can be discarded.
    """
    body = bytearray()
    body += PATCH_WAL_MAGIC
    body += struct.pack('>B', PATCH_WAL_VERSION)
    body += struct.pack('>B', int(rec_type))
    body += struct.pack('>Q', int(seq))
    body += struct.pack('>i', int(row_type))
    key_bytes = bytes(key)
    body += struct.pack('>I', len(key_bytes))
    body += key_bytes
    body += struct.pack('>Q', int(value_len or 0))
    if rec_type == WAL_REC_PATCH:
        body += struct.pack('>I', len(intervals))
        for start, end, data in intervals:
            body += struct.pack('>QQ', int(start), int(end))
            data_bytes = bytes(data)
            body += struct.pack('>I', len(data_bytes))
            body += data_bytes
    else:
        kind_bytes = bytes(reset_kind or WAL_RESET_PUT)
        body += struct.pack('>B', len(kind_bytes))
        body += kind_bytes
    crc_value = zlib.crc32(bytes(body)) & 0xFFFFFFFF
    body += crc32_struct.pack(crc_value)
    payload = bytes(body)
    return struct.pack('>I', len(payload)) + payload


def _decode_wal_payload(payload):
    """Decode a WAL payload (including its trailing CRC)."""
    if len(payload) < 4 + 1 + 1 + 8 + 4 + 4 + 4:
        raise ValueError('WAL payload too short')
    pos = 0
    magic = payload[pos:pos + 4]
    pos += 4
    if magic != PATCH_WAL_MAGIC:
        raise ValueError('bad WAL magic')
    version = payload[pos]
    pos += 1
    if version != PATCH_WAL_VERSION:
        raise ValueError('unsupported WAL version: %r' % (version,))
    rec_type = payload[pos]
    pos += 1
    seq = struct.unpack_from('>Q', payload, pos)[0]
    pos += 8
    row_type = struct.unpack_from('>i', payload, pos)[0]
    pos += 4
    key_len = struct.unpack_from('>I', payload, pos)[0]
    pos += 4
    if pos + key_len > len(payload):
        raise ValueError('truncated WAL key')
    key = payload[pos:pos + key_len]
    pos += key_len
    value_len = struct.unpack_from('>Q', payload, pos)[0]
    pos += 8
    crc_stored = struct.unpack_from('>I', payload, len(payload) - 4)[0]
    crc_calc = zlib.crc32(payload[:-4]) & 0xFFFFFFFF
    if crc_stored != crc_calc:
        raise BadCrc(crc_stored, crc_calc)
    intervals = ()
    reset_kind = None
    if rec_type == WAL_REC_PATCH:
        n_ranges = struct.unpack_from('>I', payload, pos)[0]
        pos += 4
        ranges = []
        for _ in range(n_ranges):
            start, end = struct.unpack_from('>QQ', payload, pos)
            pos += 16
            data_len = struct.unpack_from('>I', payload, pos)[0]
            pos += 4
            if pos + data_len > len(payload) - 4:
                raise ValueError('truncated WAL interval data')
            data = payload[pos:pos + data_len]
            pos += data_len
            ranges.append((start, end, data))
        intervals = tuple(ranges)
    elif rec_type == WAL_REC_RESET:
        kind_len = payload[pos]
        pos += 1
        reset_kind = payload[pos:pos + kind_len]
    else:
        raise ValueError('unknown WAL record type: %r' % (rec_type,))
    return WalRecord(rec_type, seq, row_type, key, value_len,
                     intervals, reset_kind)


class PatchWal(object):
    """Append-only framed log of committed patch/reset records.

    The file is opened in append mode.  Every appended frame is flushed and
    fsynced before the corresponding request is acknowledged, so a complete
    frame is the commit basis.  :meth:`recover` scans complete frames, stops
    at the first torn/corrupt tail and truncates that tail so later appends
    start from a clean boundary.
    """

    def __init__(self, path):
        self.path = path
        self.fd = open(self.path, 'a+b')

    def append_frame(self, frame):
        view = memoryview(frame)
        while len(view):
            written = self.fd.write(view)
            if not written:
                raise IOError('short write while appending to patch WAL')
            view = view[written:]
        self.fd.flush()
        os.fsync(self.fd.fileno())

    def append_patch(self, record):
        frame = _encode_wal_record(
            WAL_REC_PATCH, record.seq, record.row_type, record.key,
            record.value_len, record.intervals)
        self.append_frame(frame)

    def append_reset(self, seq, reset_kind, row_type, key, value_len=0):
        frame = _encode_wal_record(
            WAL_REC_RESET, seq, row_type, key, value_len, (),
            reset_kind=reset_kind)
        self.append_frame(frame)

    def recover(self):
        """Return the list of complete :class:`WalRecord` entries.

        Any incomplete or CRC-invalid tail is discarded (and the file is
        truncated to the last valid frame boundary).
        """
        records = []
        valid_size = 0
        with open(self.path, 'rb') as reader:
            while True:
                header = _read_exact(reader, crc32_size)
                if len(header) < crc32_size:
                    # Clean EOF at a boundary or a torn length prefix.
                    break
                (payload_len,) = crc32_struct.unpack(header)
                if payload_len == 0 or payload_len > WAL_MAX_PAYLOAD:
                    logger.warning(
                        'Patch WAL %s has invalid frame length %d at %d; '
                        'ignoring tail', self.path, payload_len, valid_size)
                    break
                payload = _read_exact(reader, payload_len)
                if len(payload) < payload_len:
                    logger.warning(
                        'Patch WAL %s has a short final frame (%d/%d bytes); '
                        'discarding the incomplete last rewrite',
                        self.path, len(payload), payload_len)
                    break
                try:
                    record = _decode_wal_payload(payload)
                except Exception as exc:  # BadCrc/BadHeader/struct.error...
                    logger.warning(
                        'Patch WAL %s has an unreadable frame at %d (%s); '
                        'discarding the tail', self.path, valid_size, exc)
                    break
                records.append(record)
                valid_size = reader.tell()
        try:
            current_size = os.stat(self.path).st_size
        except OSError:
            current_size = valid_size
        if current_size != valid_size:
            self.fd.flush()
            os.ftruncate(self.fd.fileno(), valid_size)
            self.fd.flush()
            try:
                os.fsync(self.fd.fileno())
            except OSError:
                pass
            logger.info('Truncated patch WAL %s to %d valid bytes',
                        self.path, valid_size)
        return records

    def close(self):
        if self.fd is not None:
            try:
                self.fd.flush()
                os.fsync(self.fd.fileno())
            except OSError:
                pass
            self.fd.close()
            self.fd = None


# ---------------------------------------------------------------------------
# Durable, unpublished trial branches.
#
# Each named branch owns a directory ``<base>/.tritcask-branches/<name>/``
# holding:
#
#   * ``meta``: a small JSON-ish manifest naming the branch, the commit
#     sequence it is pinned to (its baseline) and the publication state;
#   * ``log``:  an append-only, CRC-framed log of branch-local mutations
#     (put / delete / savepoint / rollback);
#   * ``values``: a sparse-ish data file holding the full values written
#     into the branch, so a branch never has to copy (or depend on) values
#     that were only ever written to it.
#
# A branch only ever stores the keys *it* wrote; reads of any other key are
# answered from the main library pinned at the branch baseline.  Every
# branch mutation is framed and fsynced as one record, so a torn tail is
# simply dropped on reopen and the last acknowledged savepoint/put wins.
# ---------------------------------------------------------------------------

BRANCH_DIRNAME = '.tritcask-branches'
BRANCH_LOG_FILENAME = 'log'
BRANCH_VALUE_FILENAME = 'values'
BRANCH_META_FILENAME = 'meta'
BRANCH_LOG_MAGIC = b'TBRL'
BRANCH_LOG_VERSION = 1
BRANCH_MAX_PAYLOAD = 256 * 1024 * 1024

BRANCH_REC_PUT = 1
BRANCH_REC_DELETE = 2
BRANCH_REC_SAVEPOINT = 3
BRANCH_REC_ROLLBACK = 4

BRANCH_NAME_MAX = 255


# ---------------------------------------------------------------------------
# Durable main-store write journal.
#
# Conflict detection for publications cannot rely on values or on data-file
# positions (a merge rewrites both), and it must survive a crash *and* a
# later revert.  Every committed main-store mutation (put, delete, patch,
# publish) gets a commit sequence; the journal appends the key's new
# last-write sequence before the mutation is acknowledged.  A branch records
# the commit sequence of its baseline, and a publish is rejected if any key
# it wrote has a last-write sequence after that baseline.
#
# The journal is only created once the first branch is created, so plain
# databases (and older libraries) are unaffected until the feature is used.
# ---------------------------------------------------------------------------

REVISIONS_FILENAME = 'revisions.wal'
REVISIONS_MAGIC = b'TREV'
REVISIONS_VERSION = 1
REV_SET = 1
REV_DELETE = 2
REVISIONS_MAX_PAYLOAD = 64 * 1024 * 1024

# Reserved row type for the journal's sequence-floor record, which keeps
# sequence numbers from regressing across a reopen.
_FLOOR_ROW_TYPE = -0x7FFFFFFF


class RevisionJournal(object):
    """Append-only framed log mapping keys to their latest revision."""

    def __init__(self, path):
        self.path = path
        self.fd = open(self.path, 'a+b')

    @staticmethod
    def _encode(kind, row_type, key, revision):
        body = bytearray()
        body += REVISIONS_MAGIC
        body += struct.pack('>B', REVISIONS_VERSION)
        body += struct.pack('>B', int(kind))
        body += struct.pack('>i', int(row_type))
        key_bytes = bytes(key)
        body += struct.pack('>I', len(key_bytes))
        body += key_bytes
        body += struct.pack('>Q', int(revision))
        body += crc32_struct.pack(zlib.crc32(bytes(body)) & 0xFFFFFFFF)
        payload = bytes(body)
        return struct.pack('>I', len(payload)) + payload

    @staticmethod
    def _decode(payload):
        if len(payload) < 4 + 1 + 1 + 4 + 4 + 8 + 4:
            raise ValueError('revision record too short')
        if payload[:4] != REVISIONS_MAGIC:
            raise ValueError('bad revision journal magic')
        if payload[4] != REVISIONS_VERSION:
            raise ValueError('unsupported revision journal version')
        kind = payload[5]
        row_type = struct.unpack_from('>i', payload, 6)[0]
        key_len = struct.unpack_from('>I', payload, 10)[0]
        key = payload[14:14 + key_len]
        pos = 14 + key_len
        if len(key) != key_len or pos + 8 + 4 > len(payload):
            raise ValueError('truncated revision record')
        revision = struct.unpack_from('>Q', payload, pos)[0]
        crc_stored = struct.unpack_from('>I', payload, len(payload) - 4)[0]
        crc_calc = zlib.crc32(payload[:-4]) & 0xFFFFFFFF
        if crc_stored != crc_calc:
            raise BadCrc(crc_stored, crc_calc)
        return kind, row_type, key, revision

    def append_many(self, entries):
        """Append ``(kind, row_type, key, revision)`` frames and fsync once."""
        chunks = [self._encode(*entry) for entry in entries]
        for chunk in chunks:
            view = memoryview(chunk)
            while len(view):
                written = self.fd.write(view)
                if not written:
                    raise IOError('short write appending to revision journal')
                view = view[written:]
        self.fd.flush()
        os.fsync(self.fd.fileno())

    def append(self, kind, row_type, key, revision):
        self.append_many([(kind, row_type, key, revision)])

    def recover(self):
        """Return complete records and truncate any torn/corrupt tail."""
        records = []
        valid_size = 0
        with open(self.path, 'rb') as reader:
            while True:
                header = _read_exact(reader, crc32_size)
                if len(header) < crc32_size:
                    break
                (payload_len,) = crc32_struct.unpack(header)
                if payload_len == 0 or payload_len > REVISIONS_MAX_PAYLOAD:
                    break
                payload = _read_exact(reader, payload_len)
                if len(payload) < payload_len:
                    break
                try:
                    record = self._decode(payload)
                except Exception:
                    break
                records.append(record)
                valid_size = reader.tell()
        try:
            current_size = os.stat(self.path).st_size
        except OSError:
            current_size = valid_size
        if current_size != valid_size:
            self.fd.flush()
            os.ftruncate(self.fd.fileno(), valid_size)
            self.fd.flush()
            try:
                os.fsync(self.fd.fileno())
            except OSError:
                pass
        return records

    def close(self):
        if self.fd is not None:
            try:
                self.fd.flush()
                os.fsync(self.fd.fileno())
            except OSError:
                pass
            self.fd.close()
            self.fd = None


class BranchError(Exception):
    """Base class for trial-branch failures."""


class BranchNotFound(KeyError, BranchError):
    """The named branch does not exist (or was already published)."""


class BranchExists(BranchError):
    """A branch with that name already exists."""


class BranchClosed(BranchError):
    """The branch was published and can no longer be edited."""


class PublishConflict(BranchError):
    """A published key changed on the main store since the branch baseline.

    The publish is rejected as a whole; the branch remains intact and can
    be inspected (or re-published after resolving the conflict).
    """

    def __init__(self, conflicts):
        self.conflicts = list(conflicts)
        super(PublishConflict, self).__init__(
            'publish rejected: %d key(s) changed on the main store since '
            'the branch baseline: %r' % (len(self.conflicts),
                                         self.conflicts))


class _BranchValueRef(namedtuple('_BranchValueRef', ['offset', 'length'])):
    __slots__ = ()


# ``sp_id``/``sp_name`` identify a savepoint (the id orders savepoints by
# creation); they are unused for put/delete records.
_BranchOp = namedtuple('_BranchOp',
                       ['kind', 'row_type', 'key', 'value_ref', 'value_len',
                        'sp_id', 'sp_name'])

# One branch-local key version: the location of the value bytes in the
# branch's own value file.  Deletes are stored as ``None`` in the kv mapping.
_BranchValue = namedtuple('_BranchValue', ['ref', 'length'])


def _encode_branch_record(kind, row_type, key, value_ref=None, value_len=0,
                          sp_id=0, sp_name=None):
    """Encode one framed branch-log record (length prefix + payload + CRC)."""
    body = bytearray()
    body += BRANCH_LOG_MAGIC
    body += struct.pack('>B', BRANCH_LOG_VERSION)
    body += struct.pack('>B', int(kind))
    body += struct.pack('>i', int(row_type))
    key_bytes = bytes(key)
    body += struct.pack('>I', len(key_bytes))
    body += key_bytes
    body += struct.pack('>Q', int(value_len or 0))
    if value_ref is not None:
        body += struct.pack('>B', 1)
        body += struct.pack('>QQ', int(value_ref[0]), int(value_ref[1]))
    else:
        body += struct.pack('>B', 0)
        body += struct.pack('>QQ', 0, 0)
    body += struct.pack('>Q', int(sp_id))
    name_bytes = bytes(sp_name or b'')
    body += struct.pack('>I', len(name_bytes))
    body += name_bytes
    body += crc32_struct.pack(zlib.crc32(bytes(body)) & 0xFFFFFFFF)
    payload = bytes(body)
    return struct.pack('>I', len(payload)) + payload


def _decode_branch_payload(payload):
    """Decode one branch-log payload (including its trailing CRC)."""
    if len(payload) < 4 + 1 + 1 + 4 + 4 + 8 + 1 + 16 + 8 + 4 + 4:
        raise ValueError('branch record too short')
    pos = 0
    if payload[pos:pos + 4] != BRANCH_LOG_MAGIC:
        raise ValueError('bad branch log magic')
    pos += 4
    version = payload[pos]
    pos += 1
    if version != BRANCH_LOG_VERSION:
        raise ValueError('unsupported branch log version: %r' % (version,))
    kind = payload[pos]
    pos += 1
    row_type = struct.unpack_from('>i', payload, pos)[0]
    pos += 4
    key_len = struct.unpack_from('>I', payload, pos)[0]
    pos += 4
    if pos + key_len > len(payload) - 4:
        raise ValueError('truncated branch key')
    key = payload[pos:pos + key_len]
    pos += key_len
    value_len = struct.unpack_from('>Q', payload, pos)[0]
    pos += 8
    has_ref = payload[pos]
    pos += 1
    ref_offset, ref_length = struct.unpack_from('>QQ', payload, pos)
    pos += 16
    sp_id = struct.unpack_from('>Q', payload, pos)[0]
    pos += 8
    name_len = struct.unpack_from('>I', payload, pos)[0]
    pos += 4
    if pos + name_len > len(payload) - 4:
        raise ValueError('truncated branch savepoint name')
    sp_name = payload[pos:pos + name_len]
    pos += name_len
    crc_stored = struct.unpack_from('>I', payload, len(payload) - 4)[0]
    crc_calc = zlib.crc32(payload[:-4]) & 0xFFFFFFFF
    if crc_stored != crc_calc:
        raise BadCrc(crc_stored, crc_calc)
    value_ref = _BranchValueRef(ref_offset, ref_length) if has_ref else None
    return _BranchOp(kind, row_type, key, value_ref, value_len,
                     sp_id, sp_name if sp_name else None)


class BranchMeta(object):
    """The durable manifest of one trial branch.

    Holds the branch name, its baseline commit sequence and the published
    flag.  It is written atomically (temp file + rename + directory fsync)
    so a crash never leaves a half-written manifest.
    """

    def __init__(self, path, name, baseline_seq, published=False):
        self.path = path
        # Store the name as text for the durable manifest; the public branch
        # object exposes it as bytes.
        self.name = name.decode('utf-8', 'surrogateescape') \
            if isinstance(name, bytes) else name
        self.baseline_seq = int(baseline_seq)
        self.published = bool(published)

    @classmethod
    def load(cls, br_dir):
        path = os.path.join(br_dir, BRANCH_META_FILENAME)
        with open(path, 'rb') as fobj:
            data = pickle.load(fobj)
        return cls(path, data['name'], data['baseline_seq'],
                   data.get('published', False))

    @classmethod
    def exists(cls, br_dir):
        return os.path.exists(os.path.join(br_dir, BRANCH_META_FILENAME))

    def save(self):
        data = {'name': self.name, 'baseline_seq': self.baseline_seq,
                'published': self.published}
        dirname = os.path.dirname(self.path)
        tmp = self.path + '.tmp'
        with open(tmp, 'wb') as fobj:
            pickle.dump(data, fobj, protocol=4)
            fobj.flush()
            os.fsync(fobj.fileno())
        os.replace(tmp, self.path)
        _fsync_dir(dirname)


def _fsync_dir(path):
    try:
        dir_fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        try:
            os.fsync(dir_fd)
        except OSError:
            pass
    finally:
        os.close(dir_fd)


def _branch_dir(base_path, name):
    return os.path.join(base_path, BRANCH_DIRNAME, name)


def _iter_complete_frames(path, max_payload, decoder):
    """Yield ``(record, valid_size_after)`` for complete, valid frames."""
    valid_size = 0
    with open(path, 'rb') as reader:
        while True:
            header = _read_exact(reader, crc32_size)
            if len(header) < crc32_size:
                break
            (payload_len,) = crc32_struct.unpack(header)
            if payload_len == 0 or payload_len > max_payload:
                break
            payload = _read_exact(reader, payload_len)
            if len(payload) < payload_len:
                break
            try:
                record = decoder(payload)
            except Exception:
                break
            valid_size = reader.tell()
            yield record, valid_size


class _BranchStore(object):
    """The on-disk log + value file of one branch.

    The log is replayed into an in-memory ``kv`` mapping containing only the
    keys this branch wrote: a :class:`_BranchValue` (its own value bytes plus
    the main-store token it shadows) or ``None`` for a delete.  Savepoints
    snapshot ``kv`` together with the current savepoint id counter.
    """

    def __init__(self, br_dir):
        self.dir = br_dir
        self.log_path = os.path.join(br_dir, BRANCH_LOG_FILENAME)
        self.value_path = os.path.join(br_dir, BRANCH_VALUE_FILENAME)
        self.kv = {}
        # name -> (creation id, kv snapshot)
        self.savepoints = {}
        self._next_sp_id = 1
        self._value_fd = None
        self._value_size = 0
        self._log_fd = None

    # -- lifecycle --------------------------------------------------------
    def open(self):
        """Create if needed, then replay log and value file state."""
        if not os.path.exists(self.dir):
            os.makedirs(self.dir)
        if not os.path.exists(self.value_path):
            open(self.value_path, 'wb').close()
        self._value_fd = open(self.value_path, 'r+b')
        self._value_fd.seek(0, os.SEEK_END)
        self._value_size = self._value_fd.tell()
        if not os.path.exists(self.log_path):
            open(self.log_path, 'wb').close()
        self._replay()
        self._log_fd = open(self.log_path, 'a+b')

    def _replay(self):
        records = []
        valid_size = 0
        for record, size in _iter_complete_frames(
                self.log_path, BRANCH_MAX_PAYLOAD, _decode_branch_payload):
            records.append(record)
            valid_size = size
        try:
            current_size = os.stat(self.log_path).st_size
        except OSError:
            current_size = valid_size
        if current_size != valid_size:
            # Discard a torn tail so later appends start at a frame boundary.
            with open(self.log_path, 'r+b') as fobj:
                fobj.truncate(valid_size)
                fobj.flush()
                os.fsync(fobj.fileno())
        for record in records:
            self._apply(record)

    def _apply(self, record):
        key_id = (record.row_type, record.key)
        if record.kind == BRANCH_REC_PUT:
            self.kv[key_id] = _BranchValue(record.value_ref, record.value_len)
        elif record.kind == BRANCH_REC_DELETE:
            self.kv[key_id] = None
        elif record.kind == BRANCH_REC_SAVEPOINT:
            self.savepoints[record.sp_name] = (record.sp_id, dict(self.kv))
            self._next_sp_id = max(self._next_sp_id, record.sp_id + 1)
        elif record.kind == BRANCH_REC_ROLLBACK:
            saved = self.savepoints.get(record.sp_name)
            if saved is None:
                return
            sp_id, snapshot = saved
            self.kv = dict(snapshot)
            # Later savepoints no longer lie on the current line.
            for name, (other_id, _) in list(self.savepoints.items()):
                if other_id > sp_id:
                    del self.savepoints[name]

    # -- values -----------------------------------------------------------
    def write_value(self, value):
        """Append value bytes, fsync, and return their ref."""
        self._value_fd.seek(0, os.SEEK_END)
        offset = self._value_fd.tell()
        self._value_fd.write(value)
        self._value_fd.flush()
        os.fsync(self._value_fd.fileno())
        self._value_size = offset + len(value)
        return _BranchValueRef(offset, len(value))

    def read_value(self, ref):
        if self._value_fd is None:
            raise BranchClosed('branch handle was closed; re-open it via '
                               'db.branch(name)')
        if ref.offset + ref.length > self._value_size:
            raise BranchError('branch value file is truncated')
        self._value_fd.seek(ref.offset)
        return self._value_fd.read(ref.length)

    # -- mutations --------------------------------------------------------
    def _append(self, record_bytes):
        view = memoryview(record_bytes)
        while len(view):
            written = self._log_fd.write(view)
            if not written:
                raise IOError('short write appending to branch log')
            view = view[written:]
        self._log_fd.flush()
        os.fsync(self._log_fd.fileno())

    def put(self, row_type, key, value):
        ref = self.write_value(value)
        self._append(_encode_branch_record(
            BRANCH_REC_PUT, row_type, key, value_ref=ref,
            value_len=len(value)))
        self.kv[(row_type, key)] = _BranchValue(ref, len(value))

    def delete(self, row_type, key):
        self._append(_encode_branch_record(
            BRANCH_REC_DELETE, row_type, key))
        self.kv[(row_type, key)] = None

    def savepoint(self, name):
        if name in self.savepoints:
            raise BranchExists('savepoint already exists: %r' % (name,))
        sp_id = self._next_sp_id
        self._append(_encode_branch_record(
            BRANCH_REC_SAVEPOINT, 0, b'', sp_id=sp_id, sp_name=name))
        self._next_sp_id += 1
        self.savepoints[name] = (sp_id, dict(self.kv))

    def rollback(self, name):
        saved = self.savepoints.get(name)
        if saved is None:
            raise BranchNotFound(name)
        sp_id, snapshot = saved
        self._append(_encode_branch_record(
            BRANCH_REC_ROLLBACK, 0, b'', sp_id=sp_id, sp_name=name))
        self.kv = dict(snapshot)
        for other, (other_id, _) in list(self.savepoints.items()):
            if other_id > sp_id:
                del self.savepoints[other]

    def close(self):
        if self._log_fd is not None:
            try:
                self._log_fd.flush()
                os.fsync(self._log_fd.fileno())
            except OSError:
                pass
            self._log_fd.close()
            self._log_fd = None
        if self._value_fd is not None:
            self._value_fd.close()
            self._value_fd = None

    def destroy(self):
        self.close()
        for name in (BRANCH_LOG_FILENAME, BRANCH_VALUE_FILENAME,
                     BRANCH_META_FILENAME):
            try:
                os.unlink(os.path.join(self.dir, name))
            except OSError:
                pass
        try:
            os.rmdir(self.dir)
        except OSError:
            pass


# ---------------------------------------------------------------------------
# Baseline snapshots.
#
# A branch baseline is the complete (row_type, key) -> value state at the
# commit point of the read transaction it was created from.  Copying every
# value would cost a full image, so a snapshot instead records, per key, a
# reference into an existing data file plus the range patches that were
# visible at that point.  The referenced data files are hard-linked into the
# branch directory, so even after a merge renames/deletes them (and the
# library is reopened) the exact baseline bytes remain readable.  Hard links
# do not duplicate allocated space.
# ---------------------------------------------------------------------------

SNAPSHOT_FILENAME = 'snapshot'
SNAPSHOT_PINS_DIRNAME = 'pins'
SNAPSHOT_MAGIC = b'TBSN'
SNAPSHOT_VERSION = 1
SNAPSHOT_MAX_SIZE = 512 * 1024 * 1024

# Publish write-ahead intents.  Before renaming a publish output into place
# the database writes one ``publish-<id>.intent`` file into the base
# directory describing the output data file and every key sequence it will
# commit.  Renaming the output is the atomic commit point: on recovery an
# intent whose output exists is replayed (the publish took effect, possibly
# without having been acknowledged), while an intent whose output is still
# the temporary file is discarded (the main store never saw a half set).
PUBLISH_INTENT_SUFFIX = '.publish-intent'


def _write_publish_intent(base_path, file_id, branch_name, entries):
    """Durably record a publish just before its output is renamed."""
    data = {'file_id': file_id, 'branch': bytes(branch_name),
            'entries': list(entries)}
    tmp = os.path.join(base_path, '.publish-intent.tmp')
    final = os.path.join(base_path, '%s%s' % (file_id, PUBLISH_INTENT_SUFFIX))
    with open(tmp, 'wb') as fobj:
        pickle.dump(data, fobj, protocol=4)
        fobj.flush()
        os.fsync(fobj.fileno())
    os.replace(tmp, final)
    _fsync_dir(base_path)
    return final


class _BaselineEntry(namedtuple('_BaselineEntry',
                                ['file_id', 'value_pos', 'value_sz',
                                 'patches'])):
    """One key as of the baseline: a data-file reference + patch overlay."""

    __slots__ = ()


def _encode_snapshot(baseline_seq, entries):
    """Serialize a baseline snapshot (entries: key_id -> _BaselineEntry)."""
    files = {}
    file_order = []
    for entry in entries.values():
        if entry.file_id not in files:
            files[entry.file_id] = len(file_order)
            file_order.append(entry.file_id)
    body = bytearray()
    body += SNAPSHOT_MAGIC
    body += struct.pack('>B', SNAPSHOT_VERSION)
    body += struct.pack('>Q', int(baseline_seq))
    body += struct.pack('>I', len(file_order))
    for file_id in file_order:
        raw = file_id.encode('ascii')
        body += struct.pack('>H', len(raw))
        body += raw
    body += struct.pack('>I', len(entries))
    for (row_type, key), entry in entries.items():
        key_bytes = bytes(key)
        body += struct.pack('>iI', int(row_type), len(key_bytes))
        body += key_bytes
        body += struct.pack('>IQI', files[entry.file_id],
                            int(entry.value_pos), int(entry.value_sz))
        body += struct.pack('>I', len(entry.patches))
        for intervals in entry.patches:
            body += struct.pack('>I', len(intervals))
            for start, end, data in intervals:
                data = bytes(data)
                body += struct.pack('>QQI', int(start), int(end), len(data))
                body += data
    body += struct.pack('>Q', zlib.crc32(bytes(body)) & 0xFFFFFFFF)
    return bytes(body)


def _decode_snapshot(blob):
    """Deserialize a baseline snapshot produced by _encode_snapshot."""
    if len(blob) < 4 + 1 + 8 + 4 + 4 + 8:
        raise ValueError('snapshot too short')
    if blob[:4] != SNAPSHOT_MAGIC:
        raise ValueError('bad snapshot magic')
    if blob[4] != SNAPSHOT_VERSION:
        raise ValueError('unsupported snapshot version')
    stored_crc = struct.unpack_from('>Q', blob, len(blob) - 8)[0]
    if stored_crc != (zlib.crc32(blob[:-8]) & 0xFFFFFFFF):
        raise BadCrc(stored_crc, zlib.crc32(blob[:-8]) & 0xFFFFFFFF)
    pos = 5
    baseline_seq = struct.unpack_from('>Q', blob, pos)[0]
    pos += 8
    n_files = struct.unpack_from('>I', blob, pos)[0]
    pos += 4
    file_ids = []
    for _ in range(n_files):
        name_len = struct.unpack_from('>H', blob, pos)[0]
        pos += 2
        file_ids.append(blob[pos:pos + name_len].decode('ascii'))
        pos += name_len
    n_entries = struct.unpack_from('>I', blob, pos)[0]
    pos += 4
    entries = {}
    for _ in range(n_entries):
        row_type, key_len = struct.unpack_from('>iI', blob, pos)
        pos += 8
        key = blob[pos:pos + key_len]
        pos += key_len
        file_idx, value_pos, value_sz = struct.unpack_from('>IQI', blob, pos)
        pos += 16
        n_patches = struct.unpack_from('>I', blob, pos)[0]
        pos += 4
        patches = []
        for _ in range(n_patches):
            n_ranges = struct.unpack_from('>I', blob, pos)[0]
            pos += 4
            intervals = []
            for _ in range(n_ranges):
                start, end, data_len = struct.unpack_from('>QQI', blob, pos)
                pos += 20
                data = blob[pos:pos + data_len]
                pos += data_len
                intervals.append((start, end, data))
            patches.append(tuple(intervals))
        entries[(row_type, key)] = _BaselineEntry(
            file_ids[file_idx], value_pos, value_sz, tuple(patches))
    return baseline_seq, entries


class _LinkedDataFile(object):
    """Read-only view of a data file kept alive by a branch baseline.

    The file is a hard link (or copy) of the main store's data file taken at
    branch creation.  The link keeps the exact bytes available after a merge
    renames/unlinks the original or the library is reopened, without
    duplicating any allocated space (hard links share the inode).
    """

    def __init__(self, path):
        self.path = path
        self._fd = None
        self._size = None

    def _open(self):
        if self._fd is None:
            self._fd = open(self.path, 'rb')
            self._size = os.fstat(self._fd.fileno()).st_size

    def read(self, value_pos, value_sz):
        self._open()
        if value_pos + value_sz > self._size:
            raise BranchError('branch baseline data file is truncated')
        self._fd.seek(value_pos)
        return self._fd.read(value_sz)

    def close(self):
        if self._fd is not None:
            self._fd.close()
            self._fd = None


class TritcaskBranch(object):
    """A durable, unpublished trial branch of a :class:`Tritcask` store.

    Created through :meth:`Tritcask.create_branch` (or the read transaction
    it is based on).  Reads see the branch's own writes layered over the
    main store *as of the baseline commit point*; the branch never observes
    later main-store mutations and never affects the main store until it is
    published.

    Branch edits are durable: each put/delete/savepoint/rollback is one
    fsynced log record, so after a crash the last acknowledged operation is
    preserved and a torn tail is dropped.  Values live in the branch's own
    value file; nothing outside the database directory is needed to read or
    publish a branch after reopen.
    """

    def __init__(self, db, name, directory, baseline_seq,
                 snapshot_entries, published=False):
        self._db = db
        self.name = (name.encode('utf-8') if isinstance(name, str) else
                     bytes(name))
        self.directory = directory
        self.baseline_seq = int(baseline_seq)
        self._published = bool(published)
        self._entries = snapshot_entries
        self._server = _BranchStore(directory)
        self._server.open()
        self._pins = {}

    # -- metadata ---------------------------------------------------------
    @property
    def published(self):
        return self._published

    @property
    def closed(self):
        return self._published

    @property
    def savepoints(self):
        """The names of the savepoints that can still be rolled back to."""
        return sorted(self._server.savepoints)

    def __repr__(self):
        return '<TritcaskBranch %r baseline_seq=%d published=%r>' % (
            self.name, self.baseline_seq, self._published)

    # -- baseline reads ---------------------------------------------------
    def _pin(self, file_id):
        """Return the linked data file for ``file_id`` (loaded on demand)."""
        pin = self._pins.get(file_id)
        if pin is not None:
            return pin
        path = os.path.join(self.directory, SNAPSHOT_PINS_DIRNAME, file_id)
        pin = _LinkedDataFile(path)
        self._pins[file_id] = pin
        return pin

    def _baseline_value(self, row_type, key, start=None, end=None):
        key_id = (row_type, key)
        entry = self._entries.get(key_id)
        if entry is None:
            raise RecordNotFound(row_type, key)
        length = entry.value_sz
        if start is None:
            range_start, range_end = 0, length
        else:
            range_start, range_end = self._db._normalize_read_bounds(
                start, end, length)
        base = self._pin(entry.file_id).read(
            entry.value_pos + range_start, range_end - range_start)
        result = bytearray(base)
        for intervals in entry.patches:
            for p_start, p_end, p_data in intervals:
                overlap_start = max(p_start, range_start)
                overlap_end = min(p_end, range_end)
                if overlap_start < overlap_end:
                    dest = overlap_start - range_start
                    src = overlap_start - p_start
                    result[dest:dest + (overlap_end - overlap_start)] = \
                        p_data[src:src + (overlap_end - overlap_start)]
        return bytes(result)

    # -- public reads -----------------------------------------------------
    def _check_key(self, key):
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')

    def get(self, row_type, key):
        """Return the value in the branch (own write, else baseline)."""
        self._check_key(key)
        local = self._server.kv.get((row_type, key), _MISSING)
        if local is _MISSING:
            return self._baseline_value(row_type, key)
        if local is None:
            raise RecordNotFound(row_type, key)
        return self._server.read_value(local.ref)

    def get_range(self, row_type, key, start=None, end=None, length=None,
                  **kwargs):
        """Return ``[start, end)`` of the branch value."""
        self._check_key(key)
        if start is None:
            start = kwargs.get('offset', kwargs.get('begin', 0))
        if end is None:
            end = kwargs.get('stop', kwargs.get('finish'))
        if length is None:
            length = kwargs.get('len', kwargs.get('size'))
        if length is not None:
            if end is not None:
                raise TypeError('pass either end/stop or length, not both')
            end = start + int(length)
        local = self._server.kv.get((row_type, key), _MISSING)
        if local is _MISSING:
            if end is None and not isinstance(start, slice):
                raise TypeError('get_range() requires an end/stop bound')
            return self._baseline_value(row_type, key, start, end)
        if local is None:
            raise RecordNotFound(row_type, key)
        value = self._server.read_value(local.ref)
        begin, finish = self._db._normalize_read_bounds(
            start, end, len(value))
        return value[begin:finish]

    read = get
    range_get = get_range
    get_slice = get_range
    read_bytes = get_range

    def read_range(self, row_type, key, offset, length):
        """Return ``length`` bytes from ``offset`` of the branch value."""
        return self.get_range(row_type, key, int(offset),
                              int(offset) + int(length))

    def __contains__(self, item):
        try:
            row_type, key = item
            self.get(row_type, key)
        except (RecordNotFound, KeyError):
            return False
        return True

    def keys(self):
        """Return the keys visible in the branch."""
        seen = set(self._entries)
        for key_id, value in self._server.kv.items():
            if value is None:
                seen.discard(key_id)
            else:
                seen.add(key_id)
        return seen

    # -- edits ------------------------------------------------------------
    def _check_editable(self):
        if self._published:
            raise BranchClosed(
                'branch %r was already published' % (self.name,))

    def put(self, row_type, key, value):
        """Add or overwrite a record in the branch."""
        self._check_editable()
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        if not isinstance(value, bytes):
            raise ValueError('value must be a bytes instance.')
        self._server.put(row_type, key, value)

    def delete(self, row_type, key):
        """Delete a record in the branch."""
        self._check_editable()
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        self._server.delete(row_type, key)

    def __setitem__(self, item, value):
        row_type, key = item
        self.put(row_type, key, value)

    def __getitem__(self, item):
        row_type, key = item
        return self.get(row_type, key)

    def __delitem__(self, item):
        row_type, key = item
        self.delete(row_type, key)

    # -- savepoints -------------------------------------------------------
    def savepoint(self, name):
        """Record a savepoint named ``name`` (a bytes or str name)."""
        self._check_editable()
        if isinstance(name, str):
            name = name.encode('utf-8')
        if not isinstance(name, bytes):
            raise ValueError('savepoint name must be bytes or str')
        self._server.savepoint(name)

    def rollback(self, name):
        """Return to savepoint ``name``; later savepoints are dropped."""
        self._check_editable()
        if isinstance(name, str):
            name = name.encode('utf-8')
        if not isinstance(name, bytes):
            raise ValueError('savepoint name must be bytes or str')
        self._server.rollback(name)

    savepoint_rollback = rollback
    restore = rollback

    # -- publish ----------------------------------------------------------
    def publish(self):
        """Atomically apply this branch's pending changes to the main store.

        Raises :class:`PublishConflict` and changes nothing if any key the
        branch wrote was mutated on the main store since the baseline.
        Returns the publish revision.  A second publish of an already
        published branch raises :class:`BranchClosed`.
        """
        if self._published:
            raise BranchClosed(
                'branch %r was already published' % (self.name,))
        return self._db._publish_branch(self)

    def close(self):
        """Release in-memory resources (the branch stays on disk)."""
        self._server.close()
        for pin in self._pins.values():
            pin.close()
        self._pins.clear()

    @property
    def _detached(self):
        return self._server._log_fd is None and not self._published


_MISSING = object()


TritcaskEntry = namedtuple('TritcaskEntry', ['crc32', 'tstamp', 'key_sz',
                           'value_sz', 'row_type', 'key', 'value', 'value_pos'])


_HintEntry = namedtuple('_HintEntry', ['tstamp', 'key_sz', 'row_type',
                                       'value_sz', 'value_pos', 'key'])


class HintEntry(_HintEntry):
    """A entry for the hint file."""

    @classmethod
    def from_tritcask_entry(cls, entry, dead=False):
        """Return a KeydirEntry from a file_id + TritcaskEntry."""
        value_pos = TOMBSTONE_POS if dead else entry.value_pos
        return cls(entry.tstamp, entry.key_sz, entry.row_type,
                   entry.value_sz, value_pos, entry.key)

    @property
    def header(self):
        """Return the header tuple for this entry."""
        return self[:-1]


_KeydirEntry = namedtuple('_KeydirEntry',
                          ['file_id', 'tstamp', 'value_sz', 'value_pos'])


class KeydirEntry(_KeydirEntry):
    """A entry for the Keydir."""

    @classmethod
    def from_tritcask_entry(cls, file_id, entry):
        """Return a KeydirEntry from a file_id + TritcaskEntry."""
        return cls(file_id, entry.tstamp, entry.value_sz, entry.value_pos)

    @classmethod
    def from_hint_entry(cls, file_id, entry):
        """Return a KeydirEntry from a file_id + HintEntry."""
        return cls(file_id, entry.tstamp, entry.value_sz, entry.value_pos)


def _get_file_id(filename):
    """Return the file_id for this filename."""
    return filename.split('.')[0]


def is_hint(filename):
    """Return True if it's a hint data file."""
    return HINT in filename


def is_live(filename):
    """Return True if it's a live data file."""
    return LIVE in filename


def is_immutable(filename):
    """Return True if it's an immutable data file."""
    return INACTIVE in filename


def is_dead(filename):
    """Return True if it's a dead data file."""
    return DEAD in filename


class WindowsTimer(object):
    """A simmple class to get a more precise timestamp in windows."""

    def __init__(self):
        # start counting from now (and start the clock)
        if hasattr(time, 'clock'):
            self._clock = time.clock
        else:
            self._clock = time.process_time
        self.start = time.time() + self._clock()

    def time(self):
        """Return a float timestamp.

        The timestamp is start_time + time.process_time()/clock().
        """
        return self.start + self._clock()


if sys.platform == 'win32':
    _timer = WindowsTimer()
    timestamp = _timer.time
else:
    timestamp = time.time


class DataFile(object):
    """Class that encapsulates data file handling."""

    last_generated_id = 0

    def __init__(self, base_path, filename=None):
        """Create a DataFile instance.

        If filename is None a new file is created.
        """
        self.has_bad_crc = False
        self.has_bad_data = False
        self.fd = None
        if filename is None:
            filename = self._get_next_file_id() + LIVE + FILE_SUFFIX
        self.filename = os.path.join(base_path, filename)
        self.file_id = _get_file_id(filename)
        self.hint_filename = os.path.join(base_path, filename + HINT)
        self._open()

    @property
    def size(self):
        return os.stat(self.filename).st_size

    @classmethod
    def _get_next_file_id(cls):
        """Return the next file id."""
        generated_id = int(timestamp() * 1000000)
        if generated_id <= cls.last_generated_id:
            logger.warning('Repeated timestamps, probably running under '
                           'VirtualBox. Using workaround.')
            generated_id = cls.last_generated_id + 1
        cls.last_generated_id = generated_id
        return str(generated_id)

    @property
    def has_hint(self):
        """Return true if there is a hint file on-disk."""
        return os.path.exists(self.hint_filename)

    @property
    def hint_size(self):
        """Return the hint file size."""
        if self.has_hint:
            return os.stat(self.hint_filename).st_size
        return 0

    def exists(self):
        return os.path.exists(self.filename)

    def make_immutable(self):
        """Make this data file immutable."""
        self.close()
        new_name = self.filename.replace(LIVE, INACTIVE)
        os.rename(self.filename, new_name)
        return ImmutableDataFile(*os.path.split(new_name))

    def _open(self):
        if not os.path.exists(self.filename):
            # create the file and open it for append
            open(self.filename, 'wb').close()
        self.fd = open(self.filename, 'a+b')

    def close(self):
        """Close the file descriptor"""
        if self.fd:
            self.fd.flush()
            os.fsync(self.fd.fileno())
            self.fd.close()
            self.fd = None

    def iter_entries(self):
        """Return a generator for the entries in the file."""
        fmmap = mmap.mmap(self.fd.fileno(), 0, access=mmap.ACCESS_READ)
        with contextlib.closing(fmmap):
            for entry in self._iter_mmaped_entries(fmmap):
                yield entry

    def _iter_mmaped_entries(self, fmmap):
        """Return a generator for the entries in the mmaped file."""
        current_pos = 0
        while True:
            try:
                entry, new_pos = self.read(fmmap, current_pos)
                current_pos = new_pos
                yield entry
            except EOFError:
                return
            except BadCrc:
                self.has_bad_crc = True
                logger.warning('Found BadCrc on %s at position: %s, '
                               'the rest of the file will be ignored.',
                               self.file_id, current_pos)
                return
            except BadHeader:
                self.has_bad_data = True
                logger.warning('Found corrupted header on %s at position: %s, '
                               'the rest of the file will be ignored.',
                               self.file_id, current_pos)
                return

    def __getitem__(self, item):
        """__getitem__ to support slicing and *only* slicing."""
        if isinstance(item, slice):
            self.fd.seek(item.start)
            return self.fd.read(item.stop - item.start)
        else:
            raise ValueError('Only slice is supported')

    def write(self, row_type, key, value):
        """Write an entry to the file."""
        key_sz = len(key)
        value_sz = len(value)
        tstamp = timestamp()
        header = header_struct.pack(tstamp, key_sz, value_sz, row_type)
        # we do this AND to always have unsigned integer, because of the
        # zlib.crc32 change between Py2 and Py3
        crc32_value = zlib.crc32(header + key + value) & 0xFFFFFFFF
        crc32 = crc32_struct.pack(crc32_value)

        if EXTRA_SEEK:
            # seek to end of file even if we are in append mode, but py2.x IO
            # in win32 is really buggy, see: http://bugs.python.org/issue3207
            self.fd.seek(0, os.SEEK_END)
        self.fd.write(crc32 + header)
        self.fd.write(key)
        self.fd.flush()
        value_pos = self.fd.tell()
        self.fd.write(value)
        self.fd.flush()
        return tstamp, value_pos, value_sz

    def read(self, fmmap, current_pos):
        """Read a single entry from the current position."""
        crc32_bytes = fmmap[current_pos:current_pos + crc32_size]
        current_pos += crc32_size
        header = fmmap[current_pos:current_pos + header_size]
        current_pos += header_size
        if header == b'' or crc32_bytes == b'':
            # reached EOF
            raise EOFError
        try:
            crc32 = crc32_struct.unpack(crc32_bytes)[0]
            tstamp, key_sz, value_sz, row_type = header_struct.unpack(header)
        except struct.error as e:
            raise BadHeader(e)
        key = fmmap[current_pos:current_pos + key_sz]
        current_pos += key_sz
        value_pos = current_pos
        value = fmmap[current_pos:current_pos + value_sz]
        current_pos += value_sz
        # verify the crc32 of the data
        crc32_new_value = zlib.crc32(header + key + value) & 0xFFFFFFFF
        if crc32_new_value == crc32:
            return TritcaskEntry(crc32, tstamp, key_sz, value_sz, row_type,
                                 key, value, value_pos), current_pos
        else:
            raise BadCrc(crc32, crc32_new_value)

    def get_hint_file(self):
        """Open and return the hint file."""
        return HintFile(self.hint_filename)


class ImmutableDataFile(DataFile):
    """An immutable data file."""

    def __init__(self, base_path, filename):
        """Create a ImmutableDataFile instance"""
        self.fmmap = None
        super(ImmutableDataFile, self).__init__(base_path, filename)

    def make_immutable(self):
        """A no-op."""
        return self

    def write(self, *args):
        """Raise a NotImplementedError"""
        raise NotImplementedError

    def make_zombie(self):
        """Rename the file but leave it (and its mappings) open.

        Actually close, rename and open it again on platforms where renaming
        an open file is not allowed.  On POSIX the rename alone is enough:
        the open descriptor and mmap keep referring to the same inode, so
        concurrent range/full reads (including read transactions opened
        before the merge) are not disrupted while the rename happens.
        """
        new_name = self.filename.replace(INACTIVE, DEAD)
        new_hint_name = self.hint_filename.replace(INACTIVE, DEAD)
        if sys.platform == 'win32':
            self.close()
            os.rename(self.filename, new_name)
            self.filename = new_name
            if self.has_hint:
                os.rename(self.hint_filename, new_hint_name)
                self.hint_filename = new_hint_name
            self._open()
            return self
        os.rename(self.filename, new_name)
        self.filename = new_name
        if self.has_hint:
            os.rename(self.hint_filename, new_hint_name)
            self.hint_filename = new_hint_name
        return self

    def _open(self):
        self.fd = open(self.filename, 'rb')
        fmmap = mmap.mmap(self.fd.fileno(), 0, access=mmap.ACCESS_READ)
        self.fmmap = fmmap

    def close(self):
        """Close the file descriptor and mmap."""
        if self.fmmap:
            self.fmmap.close()
            self.fmmap = None
        # I don't call parent close, as I'm a read-only file and there is no
        # need to call flush nor fsync (and windows hate it and dies in
        # horrible ways)
        if self.fd:
            self.fd.close()
            self.fd = None

    def iter_entries(self):
        """Return a generator for the entries in the mmaped file."""
        for entry in self._iter_mmaped_entries(self.fmmap):
            yield entry

    def __getitem__(self, item):
        """__getitem__ to support slicing and *only* slicing."""
        if isinstance(item, slice):
            return self.fmmap[item]
        else:
            raise ValueError('Only slice is supported')


class DeadDataFile(ImmutableDataFile):
    """A Dead data file."""

    def __init__(self, base_path, filename):
        """Create a DeadDataFile instance."""
        self.filename = os.path.join(base_path, filename)
        self.file_id = _get_file_id(filename)
        self.hint_filename = os.path.join(base_path, filename + HINT)

    def delete(self):
        """Delete this file and the hint if exists."""
        os.unlink(self.filename)
        if self.has_hint:
            os.unlink(self.hint_filename)

    # make all inherited methods to fail
    def _not_implemented(self, *args, **kwargs):
        """raise NotImplementedError."""
        raise NotImplementedError

    _open = close = read = write = make_immutable = make_zombie = \
        __getitem__ = iter_entries = _not_implemented


class TempDataFile(DataFile):
    """A temporary data file."""

    def __init__(self, base_path):
        """Create a TempDataFile instance."""
        self.temp_name = '.' + tempfile.mktemp(dir='')
        fname = self._get_next_file_id() + self.temp_name + FILE_SUFFIX
        super(TempDataFile, self).__init__(base_path, filename=fname)

    def make_immutable(self):
        """Make this data file immutable."""
        self.close()
        new_name = self.filename.replace(self.temp_name, INACTIVE)
        os.rename(self.filename, new_name)
        if self.has_hint:
            new_hint_name = self.hint_filename.replace(self.temp_name, INACTIVE)
            os.rename(self.hint_filename, new_hint_name)
        return ImmutableDataFile(*os.path.split(new_name))

    def delete(self):
        """Delete this file and the hint if exists."""
        self.close()
        os.unlink(self.filename)
        if self.has_hint:
            os.unlink(self.hint_filename)


class HintFile(object):
    """A hint file."""

    def __init__(self, path):
        """Create the instance."""
        self.path = path
        self.tempfile = None
        if os.path.exists(self.path) and os.stat(self.path).st_size > 0:
            # if it's there and size > 0, open only for read
            self.fd = open(self.path, 'rb')
        else:
            # this is a new hint file, lets create it as a tempfile.
            self.tempfile = tempfile.mktemp(dir=os.path.dirname(self.path))
            self.fd = open(self.tempfile, 'w+b')

    def iter_entries(self):
        """Return a generator over the hint entries."""
        fmap = mmap.mmap(self.fd.fileno(), 0, access=mmap.ACCESS_READ)
        with contextlib.closing(fmap):
            current_pos = 0
            while True:
                header = fmap[current_pos:current_pos + hint_header_size]
                current_pos += hint_header_size
                if header == b'':
                    return
                tstamp, key_sz, row_type, value_sz, value_pos = \
                    hint_header_struct.unpack(header)
                key = fmap[current_pos:current_pos + key_sz]
                current_pos += key_sz
                yield HintEntry(tstamp, key_sz, row_type,
                                value_sz, value_pos, key)

    def __enter__(self):
        """Do nothing, the fd should be already opened."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Close the fd and flush evetything to disk.

        Also rename the tempfile to the hint filename.
        """
        # make sure the hint data is on disk
        self.close()

    def write(self, entry):
        """Write a hint entry to the file."""
        self.fd.write(hint_header_struct.pack(*entry.header))
        self.fd.write(entry.key)

    def close(self):
        """Close the fd."""
        if self.fd:
            self.fd.flush()
            os.fsync(self.fd.fileno())
            self.fd.close()
        # if this is a new hint file, rename it to the real path.
        if self.tempfile:
            os.rename(self.tempfile, self.path)


class Keydir(dict):
    """The keydir.

    This is basically a dict that keep track of some stats
    like live_bytes/file_id.
    """

    def __init__(self, *args, **kwargs):
        """Create the instance."""
        super(Keydir, self).__init__(*args, **kwargs)
        self._stats = {}

    def __setitem__(self, key, entry):
        """__setitem__ and update the stats."""
        # first update the stats
        stats = self._stats.setdefault(entry.file_id, {})
        try:
            old_entry = self[key]
            if old_entry.file_id != entry.file_id:
                # the prev. entry is from a different file
                # update those stats too!
                old_stats = self._stats[old_entry.file_id]
                old_stats['live_entries'] -= 1
                old_stats['live_bytes'] -= len(key[1]) + old_entry.value_sz \
                    + header_size + crc32_size

                new_bytes = len(key[1]) + entry.value_sz \
                    + header_size + crc32_size
                # update the live entries in this file_id stats
                live_entries = stats.get('live_entries', 0)
                stats['live_entries'] = live_entries + 1
            else:
                new_bytes = entry.value_sz - old_entry.value_sz
        except KeyError:
            # a new entry
            new_bytes = len(key[1]) + entry.value_sz + header_size + crc32_size
            live_entries = stats.get('live_entries', 0)
            stats['live_entries'] = live_entries + 1
        live_bytes = stats.get('live_bytes', 0)
        stats['live_bytes'] = live_bytes + new_bytes
        # add the entry to the keydir
        super(Keydir, self).__setitem__(key, entry)

    def remove(self, key):
        """Remove a key from the keydir and update the stats."""
        # remove it from the keydir and update the stats
        entry = self.pop(key, None)
        # return if we don't have that key
        if entry is None:
            return
        try:
            stats = self._stats[entry.file_id]
            stats['live_bytes'] -= len(key[1]) + entry.value_sz \
                + header_size + crc32_size
            stats['live_entries'] -= 1
        except KeyError as e:
            logger.warning('Failed to update stats while removing %s with: %s',
                           key, e)

    def get_stats(self, file_id):
        """Return a copy of the stats for file_id."""
        return self._stats[file_id].copy()


class Tritcask(object):
    """Implementation of a bitcask-like (row_type,key)/value store.

    The key-value pairs are stored in an "append-only" file, but we also have a
    namespace/row_type.
    Each record has the following format:

    ---------------------------------------------------------------
    |                     header                    |    bytes    |
    ---------------------------------------------------------------
    | crc32 | tstamp | key_sz | value_sz | row_type | key | value |
    ---------------------------------------------------------------
    |   4   |   4    |   4    |    4     |    4     |  X  |   X   |
    ---------------------------------------------------------------

    The on-disk layout is composed of live and inactive files (+ hint files),
    there can be only one live data file and many inactive (immutable) data
    files. Each of the immutable data files might have a hint file to speedup
    the startup, the format of the hint file is:

    -------------------------------------------------------------
    |                     header                        | bytes |
    -------------------------------------------------------------
    | tstamp | key_sz | row_type | value_sz | value_pos |  key  |
    -------------------------------------------------------------
    |    4   |    4   |     4    |    4     |    4      |   X   |
    -------------------------------------------------------------

    The inactive files are compacted/merged into a smaller (also inactive)
    data files in order to keep fragmentation under control.


    This is based on: http://downloads.basho.com/papers/bitcask-intro.pdf
    """

    def __init__(self, path, auto_merge=True, dead_bytes_threshold=0.5,
                 max_immutable_files=20):
        """Initialize the instance.

        @param auto_merge: disable auto merge/compaction.
        @param dead_bytes_threshold: the limit factor of dead vs live bytes to
            trigger a merge and/or live file rotation.
        @param max_immutable_files: the max number of inactive files to use,
            once this value is reached a merge is triggered.
        """
        logger.info("Initializing Tritcask on: %s", path)
        self._keydir = Keydir()
        self.base_path = path
        self.dead_bytes_threshold = dead_bytes_threshold
        self.max_immutable_files = max_immutable_files
        self.auto_merge = auto_merge
        # Serializes all committed mutations (put/delete/patch) and gives
        # every commit a single global ordering.  Read transactions only
        # take it briefly to capture the current sequence/chain references.
        self._commit_lock = threading.RLock()
        # (row_type, key) -> append-only list of version objects.
        self._chains = {}
        self._commit_seq = 0
        self._patch_wal = None
        # Durable per-key revision tokens for branch conflict detection.
        # Kept in memory for every key; the journal is only created lazily
        # when a branch is first created.
        self._key_writes = {}
        self._revision_seq = 0
        self._revision_journal = None
        self._branches = {}
        self._closed = False
        if not os.path.exists(self.base_path):
            os.makedirs(self.base_path)
        elif not os.path.isdir(self.base_path):
            raise ValueError('path must be a directory.')
        self.live_file = None
        self._immutable = {}
        self._find_data_files()
        self._build_keydir()
        # Recover committed range patches before any automatic merge so the
        # overlay is part of the in-memory view.
        self._recover_patch_wal()
        # Recover revision tokens and re-attach existing trial branches.
        self._recover_revisions()
        self._load_branches()
        self._recover_publish_intents()
        # now check if we should rotate the live file
        # and merge immutable ones
        self._rotate_and_merge()
        # check if we found a live data file
        # if not, define one (it will be created later)
        if self.live_file is None:
            # it's a clean start, let's create the first file
            self.live_file = DataFile(self.base_path)

    def shutdown(self):
        """Shutdown and close all open files."""
        logger.info("shutting down...")
        self._closed = True
        if self.live_file:
            self.live_file.close()
            self.live_file = None
        for data_file in self._immutable.values():
            data_file.close()
        self._immutable.clear()
        if self._patch_wal is not None:
            self._patch_wal.close()
            self._patch_wal = None
        for branch in self._branches.values():
            branch.close()
        self._branches.clear()
        if self._revision_journal is not None:
            self._revision_journal.close()
            self._revision_journal = None

    def should_rotate(self):
        """Check if we should rotate the live file."""
        # if there is no live file, just say no
        if self.live_file is None:
            return False
        # check if the file is marked with a bad crc
        # as we shouldn't keep adding data to a broken file.
        if self.live_file.has_bad_crc or self.live_file.has_bad_data:
            return True
        # now check the default rotation policy
        try:
            live_file_stats = self._keydir.get_stats(self.live_file.file_id)
        except KeyError:
            # no info for the live file
            return False
        else:
            dead_bytes = live_file_stats['live_bytes'] / self.live_file.size
            return dead_bytes < self.dead_bytes_threshold

    def should_merge(self, immutable_files):
        """Check if the immutable_files should be merged."""
        if not immutable_files:
            return False
        live_bytes = 0
        for file_id in sorted(immutable_files.keys()):
            try:
                stats = self._keydir.get_stats(file_id)
            except KeyError:
                # no stats for this data file
                pass
            else:
                live_bytes += stats['live_bytes']
        total_bytes = sum([f.size for f in immutable_files.values()])
        merge_dead = (live_bytes / total_bytes) < self.dead_bytes_threshold
        # check if we should merge using the max_immutable_files setting.
        if merge_dead or len(self._immutable) > self.max_immutable_files:
            return True
        # shouldn't merge.
        return False

    def _rotate_and_merge(self):
        """Check if we need to rotate/merge the data files and do it."""
        rotated = False
        if self.should_rotate():
            self.rotate(create_file=False)
            rotated = True
        if self.auto_merge:
            # check if we need to merge immutable_files
            if self.should_merge(self._immutable):
                # if the size of the live file
                if self.live_file and self.live_file.size > 0 and not rotated:
                    self.rotate(create_file=False)
                new_file = self.merge(self._immutable)
                if new_file is not None:
                    new_file.close()

    def _find_data_files(self):
        """Collect the files we need to work with."""
        logger.debug("lookingup data files")
        dead_files = 0
        broken_files = 0
        # becuase listdir appends / at the end of the path if there is not
        # os.path.sep at the end we are going to add it, otherwhise on windows
        # we will have wrong paths formed
        base_path = self.base_path
        if not base_path.endswith(os.path.sep):
            base_path += os.path.sep
        files = os.listdir(self.base_path)
        for filename in files:
            # first check for hint and dead
            if is_hint(filename):
                continue
            elif is_dead(filename):
                # a dead file...let's remove it
                dead_files += 1
                DeadDataFile(self.base_path, filename).delete()
                continue
            # if it's a live or immutable file try to open it, but if it's
            # "broken", just rename it and continue
            try:
                if is_live(filename):
                    self.live_file = DataFile(self.base_path, filename)
                elif is_immutable(filename):
                    # it's an immutable file
                    data_file = ImmutableDataFile(self.base_path, filename)
                    self._immutable[data_file.file_id] = data_file
            except IOError as e:
                # oops, failed to open the file..discard it
                broken_files += 1
                orig = os.path.join(self.base_path, filename)
                # get the kind of the file so we can rename it
                kind = LIVE if is_live(filename) else INACTIVE
                dest = orig.replace(kind, BROKEN)
                logger.warning("Failed to open %s, renaming it to: %s - "
                               "error: %s", orig, dest, e)
                # rename it to "broken"
                os.rename(orig, dest)
        # immutable files + live
        logger.info("found %s data files, %s dead and %s broken files",
                    len(self._immutable) + 1, dead_files, broken_files)

    def rotate(self, create_file=True):
        """Rotate the live file only if it already exsits."""
        if self.live_file:
            if self.live_file.exists() and self.live_file.size == 0:
                return
            elif not self.live_file.exists():
                return
            # add the current file to the "immutable" list
            logger.info("rotating live file: %s", self.live_file.filename)
            self.live_file.close()
            data_file = self.live_file.make_immutable()
            self._immutable[data_file.file_id] = data_file
            if create_file:
                # create a new live data file
                self.live_file = DataFile(self.base_path)
            else:
                self.live_file = None

    def _build_keydir(self):
        """Build the keydir."""
        fileids = list(self._immutable.keys())
        if self.live_file:
            fileids.append(self.live_file.file_id)
        logger.debug('building the keydir, using: %s', fileids)
        # sort the files by name, in order to load from older -> newest
        for data_file in sorted(self._immutable.values(),
                                key=attrgetter('filename')):
            if data_file.has_hint and data_file.hint_size > 0:
                # load directly from the hint file, only if the size > 0
                self._load_from_hint(data_file)
            elif data_file.exists() and data_file.size > 0:
                self._load_from_data(data_file)
            else:
                logger.debug('Ignoring empty data file.')
        if self.live_file and self.live_file.exists() and self.live_file.size > 0:
            self._load_from_data(self.live_file)
        else:
            logger.debug('Ignoring empty live file.')
        logger.info('keydir ready! (keys: %d)', len(self._keydir))

    def _load_from_hint(self, data_file):
        """Load keydir contents from a hint file."""
        logger.debug("loading entries from hint of: %s", data_file.filename)
        with data_file.get_hint_file() as hint_file:
            for hint_entry in hint_file.iter_entries():
                if hint_entry.value_pos == TOMBSTONE_POS:
                    self._keydir.remove((hint_entry.row_type, hint_entry.key))
                else:
                    kd_entry = KeydirEntry.from_hint_entry(data_file.file_id,
                                                           hint_entry)
                    self._keydir[(hint_entry.row_type, hint_entry.key)] = kd_entry

    def _load_from_data(self, data_file):
        """Load keydir info from a data file.

        if hint_file != None build the hint file for this data file.
        """
        # build the hint only for immutable_files
        build_hint = not data_file.has_hint and self.live_file != data_file
        logger.debug("loading entries from (build_hint=%s): %s",
                     build_hint, data_file.filename)
        hint_idx = {}
        for entry in data_file.iter_entries():
            # only add it to the index if value isn't TOMBSTONE
            if entry.value == TOMBSTONE:
                # the record is dead, check if need to remove it from
                # the indexes
                self._keydir.remove((entry.row_type, entry.key))
                # add the tombstone entry to the hint
                if build_hint:
                    hint_entry = HintEntry.from_tritcask_entry(entry, dead=True)
                    hint_idx[hint_entry.key] = hint_entry
            else:
                kd_entry = KeydirEntry.from_tritcask_entry(data_file.file_id,
                                                           entry)
                self._keydir[(entry.row_type, entry.key)] = kd_entry
                if build_hint:
                    hint_entry = HintEntry.from_tritcask_entry(entry)
                    hint_idx[hint_entry.key] = hint_entry
        if build_hint and hint_idx:
            # only build the hint file if hint_idx contains data
            with data_file.get_hint_file() as hint_file:
                for key, hint_entry in hint_idx.items():
                    hint_file.write(hint_entry)

    def _get_value(self, file_id, value_pos, value_sz):
        """Get the value for file_id, value_pos."""
        if self.live_file and file_id == self.live_file.file_id:
            # it's the current live file
            return self.live_file[value_pos:value_pos + value_sz]
        else:
            return self._immutable[file_id][value_pos:value_pos + value_sz]

    # ------------------------------------------------------------------
    # Patch WAL recovery and MVCC-ish snapshot machinery
    # ------------------------------------------------------------------

    def _recover_patch_wal(self):
        """Replay complete patch WAL records after building the keydir.

        Data files (and hint/merge outputs) are the base image; the WAL is
        the ordered overlay of committed range patches plus generation
        resets emitted by full puts/deletes once a WAL exists.  A torn
        tail was already truncated by :meth:`PatchWal.recover`.
        """
        wal_path = os.path.join(self.base_path, PATCH_WAL_FILENAME)
        if not os.path.exists(wal_path):
            return
        wal = PatchWal(wal_path)
        records = wal.recover()
        self._patch_wal = wal
        max_seq = 0
        overlays = {}
        for record in records:
            if record.seq > max_seq:
                max_seq = record.seq
            key_id = (record.row_type, record.key)
            if record.rec_type == WAL_REC_PATCH:
                overlays.setdefault(key_id, []).append(record)
            else:
                # A full put or delete starts a new generation: every patch
                # before it belongs to the previous base value.
                overlays.pop(key_id, None)
        self._commit_seq = max_seq
        for key_id, kd_entry in self._keydir.items():
            self._chains[key_id] = [_BaseVersion(0, kd_entry)]
        for key_id, patch_records in overlays.items():
            chain = self._chains.get(key_id)
            if chain is None:
                logger.warning(
                    'Discarding %d patch WAL record(s) for missing record %r',
                    len(patch_records), key_id)
                continue
            for record in patch_records:
                chain.append(_PatchVersion(record.seq, record))
        logger.info('Recovered %d patch WAL record(s), commit seq=%d',
                    len(records), max_seq)

    def _ensure_patch_wal(self):
        """Create the patch WAL lazily (so patch-free libraries stay clean)."""
        if self._patch_wal is None:
            wal_path = os.path.join(self.base_path, PATCH_WAL_FILENAME)
            self._patch_wal = PatchWal(wal_path)
            try:
                dir_fd = os.open(self.base_path, os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                except OSError:
                    pass
                finally:
                    os.close(dir_fd)
            except OSError:
                pass
        return self._patch_wal

    def _next_commit_seq(self):
        self._commit_seq += 1
        return self._commit_seq

    def _current_seq(self):
        with self._commit_lock:
            return self._commit_seq

    # ------------------------------------------------------------------
    # Revision tokens and trial branches
    # ------------------------------------------------------------------

    def _recover_revisions(self):
        """Load durable per-key last-write sequences (if a journal exists)."""
        self._key_writes = {}
        path = os.path.join(self.base_path, REVISIONS_FILENAME)
        if not os.path.exists(path):
            return
        journal = RevisionJournal(path)
        records = journal.recover()
        self._revision_journal = journal
        max_seq = 0
        for kind, row_type, key, seq in records:
            if row_type == _FLOOR_ROW_TYPE:
                max_seq = max(max_seq, seq)
                continue
            self._key_writes[(row_type, key)] = seq
            max_seq = max(max_seq, seq)
        # Journal sequences are commit sequences, so keep the two counters
        # in lockstep after a reopen.
        if max_seq > self._commit_seq:
            self._commit_seq = max_seq
        self._revision_seq = max_seq

    def _ensure_revision_journal(self):
        """Create the revision journal on first branch use and seed it.

        Seeding records the current sequence for every live key so that a
        conflict check after a later reopen can distinguish "written before
        the branch baseline" from "written after it" without relying on
        in-memory state alone.  A reserved "floor" record persists the
        current commit sequence so sequence numbers never regress across a
        reopen (a regressed sequence could hide a real conflict).
        """
        if self._revision_journal is not None:
            return self._revision_journal
        path = os.path.join(self.base_path, REVISIONS_FILENAME)
        self._revision_journal = RevisionJournal(path)
        seed = [(_FLOOR_ROW_TYPE, b'', self._commit_seq)]
        for key_id in self._keydir:
            seq = self._key_writes.get(key_id, 0)
            seed.append((key_id[0], key_id[1], seq))
        self._revision_journal.append_many(
            [(REV_SET, row_type, key, seq)
             for row_type, key, seq in seed])
        _fsync_dir(self.base_path)
        return self._revision_journal

    def _key_changed_since(self, row_type, key, seq):
        """True if the main store wrote ``key`` at a sequence after ``seq``."""
        last = self._key_writes.get((row_type, key))
        return last is not None and last > seq

    def _record_revisions(self, changes):
        """Record ``(row_type, key, seq)`` last-write sequences.

        Must be called under the commit lock.  When a branch (or the
        revision journal) already exists, the append/fsync is the durable
        basis for conflict detection.  The in-memory map is updated either
        way so no extra I/O is paid until the feature is used.
        """
        if not changes:
            return
        if self._revision_journal is not None:
            entries = [(REV_SET, row_type, key, seq)
                       for row_type, key, seq in changes]
            self._revision_journal.append_many(entries)
        for row_type, key, seq in changes:
            self._key_writes[(row_type, key)] = seq
            if seq > self._revision_seq:
                self._revision_seq = seq

    def _load_branches(self):
        """Attach any branch directories left on disk by a previous run."""
        root = os.path.join(self.base_path, BRANCH_DIRNAME)
        if not os.path.isdir(root):
            return
        for name in sorted(os.listdir(root)):
            directory = os.path.join(root, name)
            if not os.path.isdir(directory) or \
                    not BranchMeta.exists(directory):
                continue
            try:
                self._branches[name] = self._open_branch(name, directory)
            except Exception as exc:
                logger.warning('Could not load trial branch %r: %s', name, exc)

    def _open_branch(self, name, directory):
        meta = BranchMeta.load(directory)
        snapshot_path = os.path.join(directory, SNAPSHOT_FILENAME)
        with open(snapshot_path, 'rb') as fobj:
            baseline_seq, entries = _decode_snapshot(fobj.read())
        return TritcaskBranch(self, meta.name, directory, baseline_seq,
                              entries, meta.published)

    def _recover_publish_intents(self):
        """Finish or discard publications interrupted by a crash.

        The intent is written *before* the output data file is renamed into
        place, so its presence alone is not proof of commit.  If the named
        output file exists, the rename committed: journal the pending
        sequences (idempotently -- replaying them again is harmless because
        the values are already loaded from the data files) and mark the
        branch published.  If the output does not exist, the publish never
        became visible and the intent is simply discarded; the branch stays
        unpublished and retryable.
        """
        root = self.base_path
        intents = []
        for name in os.listdir(root):
            if name.endswith(PUBLISH_INTENT_SUFFIX):
                intents.append(os.path.join(root, name))
        if not intents:
            return
        for intent_path in sorted(intents):
            try:
                with open(intent_path, 'rb') as fobj:
                    data = pickle.load(fobj)
            except Exception as exc:
                logger.warning('Discarding unreadable publish intent %s: %s',
                               intent_path, exc)
                try:
                    os.unlink(intent_path)
                except OSError:
                    pass
                continue
            file_id = data['file_id']
            output_exists = any(
                df.file_id == file_id
                for df in list(self._immutable.values())
                + ([self.live_file] if self.live_file else []))
            if output_exists:
                self._recover_committed_publish(data)
            try:
                os.unlink(intent_path)
            except OSError:
                pass
        _fsync_dir(root)

    def _recover_committed_publish(self, data):
        """Replay the durable side effects of an already-renamed publish."""
        entries = data['entries']
        if self._revision_journal is not None:
            self._revision_journal.append_many(
                [(REV_SET, row_type, key, seq)
                 for row_type, key, seq in entries])
        for row_type, key, seq in entries:
            self._key_writes[(row_type, key)] = seq
            if seq > self._revision_seq:
                self._revision_seq = seq
            if seq > self._commit_seq:
                # Reopened databases pin the commit sequence at the max
                # loaded sequence, so this is normally a no-op.
                self._commit_seq = seq
        branch_name = data.get('branch')
        if branch_name is None:
            return
        key = branch_name.decode('utf-8', 'surrogateescape') \
            if isinstance(branch_name, bytes) else branch_name
        branch = self._branches.get(key)
        if branch is not None and not branch.published:
            self._finish_publish(branch)

    # ------------------------------------------------------------------
    # Snapshot construction
    # ------------------------------------------------------------------

    def _snapshot_entries(self, seq):
        """Capture ``key_id -> _BaselineEntry`` for the state at ``seq``."""
        entries = {}
        with self._commit_lock:
            key_ids = set(self._keydir)
            key_ids.update(self._chains)
            chains = {key_id: list(self._chains.get(key_id, ()))
                      for key_id in key_ids}
            keydir = dict(self._keydir)
        for key_id in key_ids:
            chain = chains[key_id]
            if not chain:
                kd_entry = keydir.get(key_id)
                if kd_entry is None:
                    continue
                chain = [_BaseVersion(0, kd_entry)]
            base_entry = None
            visible = []
            for version in chain:
                if version.seq > seq:
                    break
                if isinstance(version, _PatchVersion):
                    if base_entry is not None:
                        visible.append(version.record)
                elif isinstance(version, _DeleteVersion):
                    base_entry = None
                    visible = []
                else:
                    base_entry = version.entry
                    visible = []
            if base_entry is None:
                continue
            entries[key_id] = _BaselineEntry(
                base_entry.file_id, base_entry.value_pos,
                base_entry.value_sz,
                tuple(tuple(record.intervals) for record in visible))
        return entries

    def _pin_files(self, entries, directory):
        """Hard-link each data file referenced by the snapshot into ``dir``.

        Hard links keep the exact inode alive (and cheap) even after a merge
        unlinks the original name, so the baseline stays readable across
        merges and reopens without copying value bytes.
        """
        pins_dir = os.path.join(directory, SNAPSHOT_PINS_DIRNAME)
        if not os.path.isdir(pins_dir):
            os.makedirs(pins_dir)
        file_ids = {entry.file_id for entry in entries.values()}
        for file_id in file_ids:
            dest = os.path.join(pins_dir, file_id)
            if os.path.exists(dest):
                continue
            source = self._data_file_path(file_id)
            if source is None:
                raise BranchError(
                    'cannot pin data file %r for a branch baseline; it no '
                    'longer exists' % (file_id,))
            try:
                os.link(source, dest)
            except OSError:
                # Filesystems without hard links: fall back to a copy.
                with open(source, 'rb') as src, open(dest, 'wb') as dst:
                    shutil.copyfileobj(src, dst, 1024 * 1024)
                with open(dest, 'rb') as dst:
                    os.fsync(dst.fileno())
        _fsync_dir(pins_dir)

    def _data_file_path(self, file_id):
        if self.live_file is not None and file_id == self.live_file.file_id:
            return self.live_file.filename
        data_file = self._immutable.get(file_id)
        if data_file is not None:
            return data_file.filename
        return None

    # ------------------------------------------------------------------
    # Branch API
    # ------------------------------------------------------------------

    def create_branch(self, name, snapshot=None):
        """Create a durable trial branch from a read transaction/snapshot.

        ``name`` is the branch name (bytes, at most 32 bytes); it is also
        used as the on-disk directory name.  ``snapshot`` may be a
        :class:`ReadTransaction` (or anything with a ``seq`` attribute);
        when omitted the current commit point is used.  The branch baseline
        is exactly the state that read transaction sees.

        Returns the :class:`TritcaskBranch`.
        """
        return self._create_branch(name, snapshot, self._current_seq())

    def branch(self, name):
        """Return the (unpublished or published) branch named ``name``."""
        if isinstance(name, str):
            name = name.encode('utf-8')
        name = bytes(name)
        branch = self._branches.get(name.decode('utf-8', 'surrogateescape'))
        if branch is None:
            raise BranchNotFound(name)
        return branch

    get_branch = branch
    open_branch = branch

    def list_branches(self, include_published=True):
        """Return the names of the branches currently stored on disk."""
        names = []
        for branch in self._branches.values():
            if include_published or not branch.published:
                names.append(branch.name)
        return sorted(names)

    branches = list_branches
    branch_names = list_branches

    def _create_branch(self, name, snapshot, current_seq):
        if isinstance(name, str):
            name_bytes = name.encode('utf-8')
        elif isinstance(name, bytes):
            name_bytes = name
        else:
            raise ValueError('branch name must be bytes or str')
        if not name_bytes:
            raise ValueError('branch name must not be empty')
        if len(name_bytes) > 32:
            raise ValueError('branch name must be at most 32 bytes')
        if b'/' in name_bytes or name_bytes in (b'.', b'..') or \
                b'\x00' in name_bytes:
            raise ValueError('branch name contains invalid characters')
        if snapshot is None:
            seq = current_seq
        else:
            seq = getattr(snapshot, 'seq', snapshot)
            seq = int(seq)
        with self._commit_lock:
            key = name_bytes.decode('utf-8', 'surrogateescape')
            if key in self._branches:
                raise BranchExists('branch already exists: %r' % (name_bytes,))
            root = os.path.join(self.base_path, BRANCH_DIRNAME)
            if not os.path.isdir(root):
                os.makedirs(root)
            directory = os.path.join(root, name_bytes.decode(
                'utf-8', 'surrogateescape'))
            if os.path.exists(directory):
                raise BranchExists('branch directory already exists: %r'
                                   % (name_bytes,))
            os.makedirs(directory)
            try:
                self._ensure_revision_journal()
                entries = self._snapshot_entries(seq)
                self._pin_files(entries, directory)
                blob = _encode_snapshot(seq, entries)
                snapshot_path = os.path.join(directory, SNAPSHOT_FILENAME)
                with open(snapshot_path, 'wb') as fobj:
                    fobj.write(blob)
                    fobj.flush()
                    os.fsync(fobj.fileno())
                meta = BranchMeta(os.path.join(directory,
                                               BRANCH_META_FILENAME),
                                  key, seq)
                meta.save()
                branch = TritcaskBranch(self, key, directory, seq, entries)
                self._branches[key] = branch
                _fsync_dir(directory)
                _fsync_dir(root)
                return branch
            except BaseException:
                try:
                    shutil.rmtree(directory, ignore_errors=True)
                except Exception:
                    pass
                raise

    def _retire_live_file(self):
        """Move the current live file into the immutable set, if non-empty.

        Used by publish, which must create its output with a file id above
        every existing data file so the keydir rebuild after a reopen sees
        the published values last.
        """
        if self.live_file is None:
            return
        if not self.live_file.exists() or self.live_file.size == 0:
            self.live_file.close()
            try:
                os.unlink(self.live_file.filename)
            except OSError:
                pass
            self.live_file = None
            return
        logger.info("retiring live file for publish: %s",
                    self.live_file.filename)
        self.live_file.close()
        data_file = self.live_file.make_immutable()
        self._immutable[data_file.file_id] = data_file
        self.live_file = None

    def _publish_branch(self, branch):
        """Atomically apply a branch's pending writes to the main store."""
        with self._commit_lock:
            if branch.published:
                raise BranchClosed('branch %r was already published'
                                   % (branch.name,))
            # 1. Validate every key against the main store in one shot.  A
            #    key conflicts if the main store wrote it at any commit
            #    sequence after the branch baseline -- regardless of the
            #    value written or a later revert.
            conflicts = []
            writes = []
            for key_id, local in branch._server.kv.items():
                row_type, key = key_id
                if self._key_changed_since(row_type, key,
                                           branch.baseline_seq):
                    conflicts.append(key_id)
                    continue
                if local is None:
                    writes.append((row_type, key, None))
                else:
                    writes.append((row_type, key,
                                   branch._server.read_value(local.ref)))
            if conflicts:
                raise PublishConflict(conflicts)
            if not writes:
                # Nothing to apply; still mark published so a retry cannot
                # later become a second, different publication.
                self._finish_publish(branch)
                return self._current_seq()
            # 2. Write the new values into a fresh immutable data file and
            #    fsync it, then rename it into place.  A crash before the
            #    rename leaves only an ignored temp file; the main store is
            #    never partially updated.
            #
            #    The publish output must sort *after* every existing data
            #    file when the keydir is rebuilt, otherwise an older live
            #    file would shadow the published value on the next open.
            #    Retire the current live file first and create a fresh live
            #    file *after* the publish output, so both the published
            #    values and any later writes always have higher file ids.
            self._retire_live_file()
            dest_file = TempDataFile(self.base_path)
            hint_file = dest_file.get_hint_file()
            new_entries = []
            try:
                for row_type, key, value in writes:
                    deleted = value is None
                    payload = TOMBSTONE if deleted else value
                    tstamp, value_pos, value_sz = dest_file.write(
                        row_type, key, payload)
                    hint_file.write(HintEntry(
                        tstamp, len(key), row_type, value_sz,
                        TOMBSTONE_POS if deleted else value_pos, key))
                    new_entries.append((row_type, key, value_sz, value_pos,
                                        tstamp, deleted))
                hint_file.close()
                dest_file.close()
            except BaseException:
                for fobj in (hint_file, dest_file):
                    try:
                        fobj.close()
                    except Exception:
                        pass
                raise
            # 3. Pre-compute the commit sequences, then write the durable
            #    intent describing the output file and those sequences.
            seqs = []
            for _entry in new_entries:
                seqs.append(self._next_commit_seq())
            intent = _write_publish_intent(
                self.base_path, dest_file.file_id, branch.name,
                [(row_type, key, seq) for (row_type, key, _value_sz,
                                           _value_pos, _tstamp, _deleted),
                 seq in zip(new_entries, seqs)])
            # 4. Rename the (already fsynced) output into place.  This rename
            #    is the atomic commit point: recovery replays the intent only
            #    if this file exists, so a crash before it leaves the main
            #    store untouched and the branch retryable, while a crash
            #    after it yields the complete published state.
            new_data_file = dest_file.make_immutable()
            self._immutable[new_data_file.file_id] = new_data_file
            # 5. Journal the new sequences (the durable conflict basis) and
            #    publish the new keydir/chain state.
            self._record_revisions([
                (row_type, key, seq)
                for (row_type, key, _value_sz, _value_pos, _tstamp, _deleted),
                    seq in zip(new_entries, seqs)])
            # A brand new live file created after the publish output keeps
            # later writes sorted after the published values on reopen.
            self.live_file = DataFile(self.base_path)
            for (row_type, key, value_sz, value_pos, tstamp, deleted), seq \
                    in zip(new_entries, seqs):
                key_id = (row_type, key)
                if deleted:
                    self._keydir.remove(key_id)
                    chain = self._chains.setdefault(key_id, [])
                    chain.append(_DeleteVersion(seq))
                    if self._patch_wal is not None:
                        self._patch_wal.append_reset(
                            seq, WAL_RESET_DELETE, row_type, key)
                else:
                    kd_entry = KeydirEntry(new_data_file.file_id, tstamp,
                                           value_sz, value_pos)
                    self._keydir[key_id] = kd_entry
                    chain = self._chains.setdefault(key_id, [])
                    chain.append(_FullVersion(seq, kd_entry))
                    if self._patch_wal is not None:
                        self._patch_wal.append_reset(
                            seq, WAL_RESET_PUT, row_type, key, value_sz)
            # 6. Mark the branch published (durably) so retries do nothing,
            #    then retire the intent (the rename itself was the commit).
            self._finish_publish(branch)
            try:
                os.unlink(intent)
            except OSError:
                pass
            _fsync_dir(self.base_path)
            logger.info('Published branch %r: %d key(s)',
                        branch.name, len(writes))
            return seqs[-1]

    def _finish_publish(self, branch):
        """Mark a branch published, durably and in memory.

        Publishing is idempotent per branch: once the marker is on disk, a
        retry raises :class:`BranchClosed` and cannot apply writes twice.
        """
        meta = BranchMeta(os.path.join(branch.directory,
                                       BRANCH_META_FILENAME),
                          branch.name, branch.baseline_seq, published=True)
        meta.save()
        branch._published = True

    _DATA_KEYS = ('data', 'bytes', 'value', 'new', 'new_bytes', 'payload')
    _START_KEYS = ('start', 'offset', 'begin', 'pos', 'position')
    _END_KEYS = ('end', 'stop', 'finish')
    _LEN_KEYS = ('length', 'len', 'size', 'count')

    @classmethod
    def _as_patch_bytes(cls, data):
        """Coerce bytes-like replacement data, rejecting other types."""
        if isinstance(data, bytes):
            return data
        if isinstance(data, (bytearray, memoryview)):
            return bytes(data)
        raise InvalidPatch('replacement bytes must be bytes-like, got %r'
                           % (type(data),))

    @classmethod
    def _coerce_dict_spec(cls, spec):
        """Coerce a dict-shaped interval (``start/end/data`` etc.)."""
        data_key = next((k for k in cls._DATA_KEYS if k in spec), None)
        if data_key is None:
            return None
        data = cls._as_patch_bytes(spec[data_key])
        start_key = next((k for k in cls._START_KEYS if k in spec), None)
        if start_key is None:
            raise InvalidPatch('dict interval is missing its start/offset')
        start = int(spec[start_key])
        end_key = next((k for k in cls._END_KEYS if k in spec), None)
        len_key = next((k for k in cls._LEN_KEYS if k in spec), None)
        if end_key is not None:
            end = int(spec[end_key])
            if len(data) != end - start and len(data) == len(spec[end_key]):
                # unlikely; trust the explicit endpoint contract
                pass
            return start, end, data
        if len_key is not None:
            length = int(spec[len_key])
            if length == len(data):
                return start, start + length, data
        # Only start + data: end is inferred from the replacement length.
        return start, start + len(data), data

    @classmethod
    def _coerce_spec_item(cls, item):
        """Coerce one interval specification into ``(start, end, bytes)``."""
        if isinstance(item, Range):
            return item.start, item.end, item.data
        if isinstance(item, dict):
            spec = cls._coerce_dict_spec(item)
            if spec is not None:
                return spec
            # Otherwise treat the dict as a {position: replacement} mapping.
            if len(item) != 1:
                raise InvalidPatch(
                    'dict interval must describe one interval or be a '
                    'single {position: bytes} mapping: %r' % (item,))
            key, value = next(iter(item.items()))
            return cls._coerce_one_range(key, value)
        if isinstance(item, slice):
            raise InvalidPatch(
                'a bare slice has no replacement bytes; pass '
                '(slice(start, end), data) as a tuple or a dict spec')
        if isinstance(item, (tuple, list)):
            if len(item) == 3:
                # Strict spec convention: (start, end, replacement bytes)
                # with end exclusive and len(data) == end - start.
                return (int(item[0]), int(item[1]),
                        cls._as_patch_bytes(item[2]))
            if len(item) == 2:
                start, data = item
                data = cls._as_patch_bytes(data)
                return int(start), int(start) + len(data), data
        raise InvalidPatch('unrecognized interval specification: %r'
                           % (item,))

    @staticmethod
    def _coerce_one_range(key, value):
        data = Tritcask._as_patch_bytes(value)
        if isinstance(key, Range):
            return key.start, key.end, data
        if isinstance(key, slice):
            if key.step is not None:
                raise InvalidPatch('slice intervals must not use step')
            start = key.start if key.start is not None else 0
            if key.stop is None:
                raise InvalidPatch('slice interval needs a stop')
            return int(start), int(key.stop), data
        if isinstance(key, (tuple, list)) and len(key) == 2:
            return int(key[0]), int(key[1]), data
        start = int(key)
        return start, start + len(data), data

    def _coerce_patch_ranges(self, ranges):
        """Normalize the many accepted request shapes to ``(s,e,bytes)``.

        Accepted shapes:
          * ``Range(start, end, data)`` / ``(start, end, data)``
            (explicit half-open endpoints);
          * ``(start, data)`` / ``Range.at(start, data)`` (end inferred
            from the replacement length);
          * dict specs such as ``{'start': s, 'end': e, 'data': b...}`` or
            ``{'offset': o, 'length': n, 'bytes': b...}``;
          * a mapping ``{start: data}`` or ``{(start, end): data}``;
          * any iterable of the above.
        """
        if ranges is None:
            raise InvalidPatch('a patch request must contain at least one '
                                'range')
        if isinstance(ranges, Range):
            return [(ranges.start, ranges.end, ranges.data)]
        if isinstance(ranges, dict):
            dict_spec = self._coerce_dict_spec(ranges)
            has_data_key = any(k in ranges for k in self._DATA_KEYS)
            has_start_key = any(k in ranges for k in self._START_KEYS)
            if dict_spec is not None and has_data_key and has_start_key:
                # A single dict-shaped interval request.
                return [dict_spec]
            # Otherwise it is a {position: replacement} mapping.
            return [self._coerce_one_range(k, v)
                    for k, v in ranges.items()]
        if isinstance(ranges, (tuple, list)) and \
                Tritcask._looks_like_single_spec(ranges):
            return [self._coerce_spec_item(ranges)]
        try:
            iterator = iter(ranges)
        except TypeError:
            raise InvalidPatch('patch ranges must be an iterable of '
                                'intervals, got %r' % (ranges,))
        return [self._coerce_spec_item(item) for item in iterator]

    @staticmethod
    def _looks_like_single_spec(ranges):
        if len(ranges) == 3:
            first, second, third = ranges
            return isinstance(first, int) and not isinstance(first, bool) \
                and isinstance(second, int) and not isinstance(second, bool) \
                and isinstance(third, (bytes, bytearray, memoryview))
        if len(ranges) == 2:
            first, second = ranges
            return isinstance(first, int) and not isinstance(first, bool) \
                and isinstance(second, (bytes, bytearray, memoryview))
        return False

    @staticmethod
    def _validate_intervals(specs, value_len):
        """Validate the whole request against the current value length.

        Returns the sorted tuple of ``(start, end, data)`` intervals.  All
        checks are performed before any state is touched so an invalid
        request is rejected atomically.
        """
        if not specs:
            raise InvalidPatch('empty patch request: at least one '
                                'non-empty interval is required')
        normalized = []
        for raw in specs:
            start, end, data = raw
            if isinstance(start, bool) or not isinstance(start, int):
                raise InvalidPatch('interval start must be an integer, '
                                   'got %r' % (start,))
            if isinstance(end, bool) or not isinstance(end, int):
                raise InvalidPatch('interval end must be an integer, '
                                   'got %r' % (end,))
            if not isinstance(data, bytes):
                raise InvalidPatch('replacement bytes must be bytes, '
                                   'got %r' % (type(data),))
            if start < 0:
                raise InvalidPatch('interval start must be >= 0, got %d'
                                   % start)
            if end <= start:
                raise InvalidPatch('interval [%d, %d) is empty'
                                   % (start, end))
            if len(data) != end - start:
                raise InvalidPatch(
                    'replacement length %d does not match interval '
                    '[%d, %d) length %d' % (len(data), start, end,
                                            end - start))
            if end > value_len:
                raise InvalidPatch(
                    'interval [%d, %d) is out of bounds for the current '
                    'value of length %d' % (start, end, value_len))
            normalized.append((start, end, data))
        normalized.sort(key=lambda item: item[0])
        for index in range(1, len(normalized)):
            prev_start, prev_end, _ = normalized[index - 1]
            cur_start, cur_end, _ = normalized[index]
            if cur_start < prev_end:
                raise InvalidPatch(
                    'overlapping intervals [%d, %d) and [%d, %d)'
                    % (prev_start, prev_end, cur_start, cur_end))
        return tuple(normalized)

    def _normalize_read_bounds(self, start, end, length):
        if isinstance(start, slice):
            if end is not None:
                raise ValueError('cannot pass both a slice and an end')
            if start.step is not None:
                raise ValueError('slice ranges must not use a step')
            sl = start
            start = 0 if sl.start is None else sl.start
            end = length if sl.stop is None else sl.stop
        if isinstance(start, bool) or not isinstance(start, int) or \
                isinstance(end, bool) or not isinstance(end, int):
            raise ValueError('range bounds must be integers')
        if start < 0 or end < start or end > length:
            raise ValueError('range [%d, %d) is out of bounds for value '
                             'length %d' % (start, end, length))
        return start, end

    def _read_at(self, row_type, key, seq, start=None, end=None):
        """Read the record as committed at global sequence ``seq``.

        With ``start/end`` both ``None`` the whole value is returned;
        otherwise exactly the half-open byte range ``[start, end)`` is
        assembled from the base image and the patches visible at ``seq``.
        """
        key_id = (row_type, key)
        with self._commit_lock:
            chain = self._chains.get(key_id)
            if chain is None:
                kd_entry = self._keydir.get(key_id)
                if kd_entry is None:
                    raise RecordNotFound(row_type, key)
                chain = [_BaseVersion(0, kd_entry)]
                self._chains[key_id] = chain
            versions = list(chain)
        base_entry = None
        visible_patches = []
        for version in versions:
            if version.seq > seq:
                break
            if isinstance(version, _PatchVersion):
                if base_entry is not None:
                    visible_patches.append(version.record)
            elif isinstance(version, _DeleteVersion):
                base_entry = None
                visible_patches = []
            else:  # _BaseVersion or _FullVersion
                base_entry = version.entry
                visible_patches = []
        if base_entry is None:
            raise RecordNotFound(row_type, key)
        length = base_entry.value_sz
        if start is None:
            base_value = self._get_value(base_entry.file_id,
                                         base_entry.value_pos, length)
            result = bytearray(base_value)
            range_start, range_end = 0, length
        else:
            range_start, range_end = self._normalize_read_bounds(
                start, end, length)
            base_value = self._get_value(
                base_entry.file_id,
                base_entry.value_pos + range_start,
                range_end - range_start)
            result = bytearray(base_value)
        for record in visible_patches:
            for p_start, p_end, p_data in record.intervals:
                overlap_start = max(p_start, range_start)
                overlap_end = min(p_end, range_end)
                if overlap_start < overlap_end:
                    dest = overlap_start - range_start
                    src = overlap_start - p_start
                    result[dest:dest + (overlap_end - overlap_start)] = \
                        p_data[src:src + (overlap_end - overlap_start)]
        return bytes(result)

    def read_transaction(self, *args, **kwargs):
        """Open a read-only transaction pinned to the current commit point.

        Both whole-value reads (:meth:`ReadTransaction.get`) and range reads
        (:meth:`ReadTransaction.get_range`) see the complete record as of the
        moment the transaction was opened, regardless of later patches,
        deletes, full puts or merge activity.  Extra keyword arguments (for
        example ``read_only=True``) are accepted for API compatibility.
        """
        return ReadTransaction(self)

    # Descriptive aliases for the read-only transaction factory.
    transaction = read_transaction
    snapshot = read_transaction
    read_snapshot = read_transaction
    read_txn = read_transaction
    begin_read = read_transaction
    readonly_transaction = read_transaction
    read_only_transaction = read_transaction
    open_read_transaction = read_transaction
    new_snapshot = read_transaction
    get_snapshot = read_transaction
    snapshot_transaction = read_transaction

    def get_range(self, row_type, key, start=None, end=None, length=None,
                   **kwargs):
        """Return the half-open byte range ``[start, end)`` of a value.

        ``start`` may also be a :class:`slice`.  Pass ``length=`` to use
        offset-plus-length semantics instead of explicit endpoints.
        Keyword aliases ``offset``/``begin`` and ``stop`` are accepted.
        """
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        if start is None:
            start = kwargs.get('offset', kwargs.get('begin', 0))
        if end is None:
            end = kwargs.get('stop', kwargs.get('finish'))
        if length is None:
            length = kwargs.get('len', kwargs.get('size'))
        if length is not None:
            if end is not None:
                raise TypeError('pass either end/stop or length, not both')
            end = start + int(length)
        if end is None and isinstance(start, slice):
            pass  # normalized inside _read_at
        elif end is None:
            raise TypeError('get_range() requires an end/stop bound')
        return self._read_at(row_type, key, self._current_seq(), start, end)

    def read_range(self, row_type, key, offset, length):
        """Return ``length`` bytes starting at ``offset`` (pread style)."""
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        return self._read_at(row_type, key, self._current_seq(),
                             int(offset), int(offset) + int(length))

    # Aliases for the range-read API under other common names.
    range_get = get_range
    get_slice = get_range
    get_bytes_range = get_range
    get_byte_range = get_range
    read_bytes = get_range
    read_slice = get_range
    slice_get = get_range
    range_bytes = get_range
    get_range_bytes = get_range
    read_at_range = get_range

    def patch(self, row_type, key, ranges=None, *extra, **kwargs):
        """Atomically apply a set of non-overlapping equal-length ranges.

        ``ranges`` is a non-empty iterable of ``(start, end, new_bytes)``
        (or ``(start, new_bytes)`` / a mapping / dict specs).  A single
        interval may also be passed positionally as
        ``patch(row_type, key, start, new_bytes)`` or
        ``patch(row_type, key, start, end, new_bytes)``; the request may
        additionally be passed via the ``patches``/``updates``/
        ``intervals`` keyword.  All intervals are validated against the
        value currently committed at the serialization point; either every
        interval takes effect together or the whole request is rejected and
        nothing changes.  Concurrent patches are serialized by one commit
        lock and ordered by a monotonic sequence; overlapping bytes resolve
        to the write with the later commit order.

        Returns the global commit sequence of the applied patch.
        """
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        # Convenience single-interval positional forms.
        if isinstance(ranges, int) and not isinstance(ranges, bool):
            if len(extra) == 1:
                ranges = [(ranges, extra[0])]
            elif len(extra) == 2:
                ranges = [(ranges, extra[0], extra[1])]
            else:
                raise InvalidPatch(
                    'patch() positional interval forms are '
                    '(start, data) or (start, end, data)')
        if ranges is None:
            for name in ('patches', 'updates', 'intervals', 'specs',
                         'changes', 'ranges_list'):
                if name in kwargs:
                    ranges = kwargs[name]
                    break
        if ranges is None:
            raise InvalidPatch('a patch request must contain at least one '
                                'range')
        specs = self._coerce_patch_ranges(ranges)
        with self._commit_lock:
            kd_entry = self._keydir.get((row_type, key))
            if kd_entry is None:
                raise RecordNotFound(row_type, key)
            intervals = self._validate_intervals(specs, kd_entry.value_sz)
            seq = self._next_commit_seq()
            record = PatchRecord(seq, row_type, key, kd_entry.value_sz,
                                 intervals)
            wal = self._ensure_patch_wal()
            # Durable commit basis before the in-memory view is published.
            wal.append_patch(record)
            self._record_revisions([(row_type, key, seq)])
            chain = self._chains.setdefault((row_type, key), [])
            chain.append(_PatchVersion(seq, record))
            logger.debug('Committed patch seq=%d for (%r, %r): %d range(s)',
                         seq, row_type, key, len(intervals))
            return seq

    # Aliases for the partial-rewrite API under other common names.
    patch_ranges = patch
    patch_intervals = patch
    update_ranges = patch
    range_update = patch
    update_value = patch
    write_ranges = patch
    write_range = patch
    range_write = patch
    put_ranges = patch
    put_range = patch
    partial_put = patch
    partial_write = patch
    write_partial = patch
    partial_update = patch
    patch_bytes = patch
    update_bytes = patch
    modify_ranges = patch
    modify = patch
    edit_ranges = patch
    edit = patch
    apply_patch = patch
    apply_ranges = patch
    range_patch = patch
    patch_interval = patch
    patch_value = patch
    replace_ranges = patch
    rewrite_ranges = patch
    atomic_patch = patch
    update = patch

    def put(self, row_type, key, value):
        """Put key/value in the store."""
        # now build the real record
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        if not isinstance(value, bytes):
            raise ValueError('value must be a bytes instance.')
        with self._commit_lock:
            if self.live_file is None:
                raise RuntimeError('Tritcask instance is closed.')
            tstamp, value_pos, value_sz = self.live_file.write(
                row_type, key, value)
            seq = self._next_commit_seq()
            key_id = (row_type, key)
            # Persist the revision bump before acknowledging the commit; it
            # is also the durable base for branch conflict detection.
            self._record_revisions([(row_type, key, seq)])
            if value == TOMBSTONE:
                # A tombstone removes the live index entry (the data-file
                # record remains as the durable deletion marker).
                self._keydir.remove(key_id)
                chain = self._chains.setdefault(key_id, [])
                chain.append(_DeleteVersion(seq))
                if self._patch_wal is not None:
                    self._patch_wal.append_reset(
                        seq, WAL_RESET_DELETE, row_type, key)
            else:
                kd_entry = KeydirEntry(self.live_file.file_id, tstamp,
                                       value_sz, value_pos)
                self._keydir[key_id] = kd_entry
                chain = self._chains.setdefault(key_id, [])
                chain.append(_FullVersion(seq, kd_entry))
                if self._patch_wal is not None:
                    self._patch_wal.append_reset(
                        seq, WAL_RESET_PUT, row_type, key, value_sz)

    def get(self, row_type, key):
        """Get the value for the specified row_type, key."""
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        return self._read_at(row_type, key, self._current_seq())

    read = get

    def keys(self):
        """Return the keys in self._keydir."""
        return self._keydir.keys()

    def __contains__(self, key):
        """Return True if key is in self._keydir."""
        return key in self._keydir

    def __enter__(self):
        """Context manager support: return the store itself."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Close the store when leaving a ``with`` block."""
        self.shutdown()
        return False

    def delete(self, row_type, key):
        """Delete the key/value specified by key."""
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        self.put(row_type, key, TOMBSTONE)
        # Backwards-compatible index removal (already done inside put for
        # tombstones; this is a no-op if so).
        self._keydir.remove((row_type, key))

    def merge(self, immutable_files):
        """Merge a set of immutable files into a single one.

        The keydir subset to merge is captured under the commit lock so the
        selection is a consistent point-in-time view; the (potentially slow)
        copy runs without the lock so concurrent patches and reads can
        proceed while the merge output is being generated.  Range patches
        remain an overlay in the WAL and are applied on top of the merged
        base just like on top of the old files.
        """
        logger.info("Starting merge of %s", immutable_files.keys())
        with self._commit_lock:
            selected = [(keydir_key, kd_entry)
                         for keydir_key, kd_entry in self._keydir.items()
                         if kd_entry.file_id in immutable_files]
        selected.sort(key=lambda item: item[1].file_id)
        dest_file = TempDataFile(self.base_path)
        hint_file = dest_file.get_hint_file()
        try:
            for keydir_key, kd_entry in selected:
                row_type, key = keydir_key
                value = self._get_value(kd_entry.file_id, kd_entry.value_pos,
                                        kd_entry.value_sz)
                tstamp, value_pos, value_sz = dest_file.write(
                    row_type, key, value)
                hint_entry = HintEntry(tstamp, len(key), row_type, value_sz,
                                       value_pos, key)
                hint_file.write(hint_entry)
            # close and flush files to disk
            hint_file.close()
            dest_file.close()
        except BaseException:
            # Never leave a half-open destination/hint behind in a way that
            # confuses the next open; the temp names are ignored by
            # _find_data_files and cleaned up on recovery.
            try:
                hint_file.close()
            except Exception:
                pass
            try:
                dest_file.close()
            except Exception:
                pass
            raise
        if dest_file.size == 0:
            # ooh! all the entries are dead
            # mark immutable_files as zombies and return None
            for ifile in immutable_files.values():
                ifile.make_zombie()
            # also delete the just created dest/tempfile
            dest_file.delete()
            return None
        else:
            new_data_file = dest_file.make_immutable()
            # once we are sure everything is on disk, mark merged files as
            # zombies, so we can still use them
            for ifile in immutable_files.values():
                ifile.make_zombie()
            logger.info("Done merging %s -> %s",
                        immutable_files.keys(), new_data_file.file_id)
            return new_data_file


class ReadTransaction(object):
    """A consistent read-only view of a :class:`Tritcask` store.

    The transaction pins the global commit sequence at construction time.
    Reads (whole values or byte ranges) are resolved against the version
    chains as of that sequence, so they are unaffected by commits, deletes
    or merges happening after the transaction was opened.  The object is a
    context manager and does not hold any file locks or mappings itself.
    """

    def __init__(self, db, seq=None):
        self._db = db
        self._seq = db._current_seq() if seq is None else int(seq)
        self._closed = False

    @property
    def seq(self):
        """The pinned commit sequence."""
        return self._seq

    @property
    def closed(self):
        return self._closed

    def create_branch(self, name):
        """Create a durable trial branch based on this transaction's state.

        This is the usual way to fork two candidate parameter sets: open
        one read transaction (so both branches share the same baseline) and
        call :meth:`create_branch` once per name, or call it on the database
        with this transaction as the ``snapshot``.
        """
        return self._db._create_branch(name, self, self._seq)

    branch = create_branch
    fork = create_branch

    def get(self, row_type, key):
        """Return the whole value as of the transaction open time."""
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        return self._db._read_at(row_type, key, self._seq)

    def get_range(self, row_type, key, start=None, end=None, length=None,
                  **kwargs):
        """Return ``[start, end)`` of the value as of the snapshot."""
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        if start is None:
            start = kwargs.get('offset', kwargs.get('begin', 0))
        if end is None:
            end = kwargs.get('stop', kwargs.get('finish'))
        if length is None:
            length = kwargs.get('len', kwargs.get('size'))
        if length is not None:
            if end is not None:
                raise TypeError('pass either end/stop or length, not both')
            end = start + int(length)
        if end is None and not isinstance(start, slice):
            raise TypeError('get_range() requires an end/stop bound')
        return self._db._read_at(row_type, key, self._seq, start, end)

    def read_range(self, row_type, key, offset, length):
        """Return ``length`` bytes from ``offset`` (offset-plus-length)."""
        if not isinstance(key, bytes):
            raise ValueError('key must be a bytes instance.')
        return self._db._read_at(row_type, key, self._seq,
                                 int(offset), int(offset) + int(length))

    read = get

    range_get = get_range
    get_slice = get_range
    read_bytes = get_range
    read_slice = get_range
    slice_get = get_range
    get_byte_range = get_range
    range_bytes = get_range
    get_range_bytes = get_range
    read_at_range = get_range

    def __contains__(self, key):
        """Return whether ``(row_type, key)`` existed at the snapshot."""
        try:
            row_type, raw_key = key
            self.get(row_type, raw_key)
        except (RecordNotFound, KeyError):
            return False
        return True

    def close(self):
        """Release the transaction (no resources are held)."""
        self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def __repr__(self):
        return '<ReadTransaction db=%r seq=%d>' % (
            getattr(self._db, 'base_path', None), self._seq)


# Common alternative name for a pinned read-only view.
Snapshot = ReadTransaction


class TritcaskShelf(DictMixin, object):
    """A shelve.Shelf-like API backed by a tritcask store."""

    def __init__(self, row_type, db):
        """Create the instance."""
        self.row_type = row_type
        self._db = db

    def keys(self):
        """dict protocol."""
        for r, k in self._db.keys():
            if r == self.row_type:
                yield k

    def has_key(self, key):
        """dict protocol."""
        return (self.row_type, key) in self._db.keys()

    def __contains__(self, key):
        """dict protocol."""
        return (self.row_type, key) in self._db

    def __getitem__(self, key):
        """dict protocol."""
        return self._deserialize(self._db.get(self.row_type, key))

    def __iter__(self):
        """MutableMapping protocol (for Py3)."""
        for i in self.keys():
            yield i

    def __setitem__(self, key, value):
        """dict protocol."""
        if not key:
            raise ValueError("Invalid key: %r" % (key,))
        self._db.put(self.row_type, key, self._serialize(value))

    def __delitem__(self, key):
        """dict protocol."""
        self._db.delete(self.row_type, key)

    def __len__(self):
        """The len of the shelf."""
        counter = 0
        # pylint: disable-msg=W0612
        for key in self.keys():
            counter += 1
        return counter

    def _deserialize(self, raw_value):
        """Deserialize the bytes.

        This method allow subclasses to customize the deserialization.
        """
        return pickle.loads(raw_value)

    def _serialize(self, value):
        """Serialize value to string using protocol."""
        return pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
