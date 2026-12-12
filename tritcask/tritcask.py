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
import hashlib
import json
import logging
import mmap
import os
import re
import shutil
import struct
import sys
import threading
import time
import tempfile
import uuid
import zlib
from bisect import bisect_right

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


def _write_publish_intent(base_path, file_id, branch_name, entries,
                          change_frame=None):
    """Durably record a publish just before its output is renamed.

    ``change_frame`` optionally carries the encoded single subscription
    commit for the whole multi-key publication; recovery replays it into the
    change log exactly once if the rename committed but the live append did
    not happen.
    """
    data = {'file_id': file_id, 'branch': bytes(branch_name),
            'entries': list(entries), 'change_frame': change_frame}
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


# ---------------------------------------------------------------------------
# Named official-change subscriptions.
#
# A subscription is a durable, named consumer of the *official* commit
# stream -- the stream the inspection terminal replays to keep its local
# copy of the formal parameters.  Every main-store commit that changes
# formal parameters is appended as ONE self-contained, CRC-framed commit
# record to ``changes/changelog.log`` and fsynced before the operation is
# acknowledged:
#
#   * a whole ``put`` is one commit carrying the full new value;
#   * a ``patch`` (atomic length-preserving interval rewrite) is one commit
#     carrying its interval deltas;
#   * a ``delete`` is one commit carrying a deletion marker;
#   * one multi-key branch ``publish`` is ONE commit carrying all of its
#     key changes together (it is never split across pages).
#
# Unpublished trial branches, rejected publishes and compaction/merge
# activity never produce a commit.  Even a write whose bytes equal the
# current value is delivered, because the commit itself is the event.
#
# Each named subscription keeps its own durable high-water acknowledgement
# in ``changes/state.json``.  History at or below the slowest acknowledgement
# is reclaimed by atomically rewriting the log; a read cursor older than the
# durable reclaim watermark raises :class:`CursorExpired` instead of being
# clamped to a newer position.
# ---------------------------------------------------------------------------

CHANGES_DIRNAME = 'changes'
CHANGE_LOG_FILENAME = 'changelog.log'
SUBSCRIPTION_STATE_FILENAME = 'state.json'
CHANGE_REWRITE_TMP = 'changelog.log.rewrite.tmp'

CHANGE_MAGIC = b'TCLG'  # Tritcask Change Log
CHANGE_VERSION = 1

# A single frame payload may carry a large full value (the workloads use
# multi-MiB images); the outer length prefix is uint32.
CHANGE_MAX_PAYLOAD = 2 * 1024 * 1024 * 1024

# On-disk operation codes (wire format only).
_WIRE_PUT = 1
_WIRE_PATCH = 2
_WIRE_DELETE = 3
_WIRE_COMMIT_PUBLISH = 4

# Public, self-describing operation tags.  ``ChangeRecord.kind`` (and the
# many attribute aliases) carries one of these strings; the same names are
# exported as the ``CHANGE_*`` constants so callers may compare either way.
CHANGE_PUT = 'put'
CHANGE_PATCH = 'patch'
CHANGE_DELETE = 'delete'
CHANGE_PUBLISH = 'publish'

_WIRE_TO_KIND = {
    _WIRE_PUT: CHANGE_PUT,
    _WIRE_PATCH: CHANGE_PATCH,
    _WIRE_DELETE: CHANGE_DELETE,
}
_KIND_TO_WIRE = {
    CHANGE_PUT: _WIRE_PUT,
    CHANGE_PATCH: _WIRE_PATCH,
    CHANGE_DELETE: _WIRE_DELETE,
}
_COMMIT_CODE_TO_KIND = {
    _WIRE_PUT: CHANGE_PUT,
    _WIRE_PATCH: CHANGE_PATCH,
    _WIRE_DELETE: CHANGE_DELETE,
    _WIRE_COMMIT_PUBLISH: CHANGE_PUBLISH,
}


class SubscriptionError(Exception):
    """Base class for named subscription failures."""


class SubscriptionNotFound(KeyError, SubscriptionError):
    """The named subscription has no durable state."""

    def __init__(self, name):
        self.name = name
        super(SubscriptionNotFound, self).__init__(
            'no subscription named %r; create it with db.subscribe(%r)'
            % (name, name))


class SubscriptionExists(SubscriptionError):
    """A subscription with that name already exists."""


class CursorExpired(SubscriptionError):
    """A read cursor points at commit history that has been reclaimed.

    The cursor is not silently advanced: the caller must obtain a current
    baseline/cursor (or resume from its persisted acknowledgement).
    """

    def __init__(self, cursor=None, reclaim_floor=None, message=None):
        self.cursor = cursor
        self.reclaim_floor = reclaim_floor
        if message is None:
            message = (
                'subscription cursor %r is older than the reclaimed history '
                'watermark %r; those commits no longer exist'
                % (cursor, reclaim_floor))
        super(CursorExpired, self).__init__(message)


# Compatibility aliases for the "history invalidated" failure.  Any of these
# names exported from :mod:`tritcask` denotes the same exception type.
SubscriptionCursorExpired = CursorExpired
SubscriptionCursorExpiredError = CursorExpired
ChangeCursorExpired = CursorExpired
ChangeCursorExpiredError = CursorExpired
HistoryCursorExpired = CursorExpired
CursorInvalidated = CursorExpired
CursorStale = CursorExpired
StaleCursor = CursorExpired
StaleCursorError = CursorExpired
CursorOutOfRange = CursorExpired
CursorExpiredError = CursorExpired
ChangeHistoryExpired = CursorExpired
ChangeHistoryExpiredError = CursorExpired
HistoryExpired = CursorExpired
HistoryReclaimed = CursorExpired
HistoryCompacted = CursorExpired
HistoryGone = CursorExpired
ChangeHistoryReclaimed = CursorExpired
ChangeLogReclaimed = CursorExpired
CommitHistoryExpired = CursorExpired
ChangeStreamExpired = CursorExpired
OffsetExpired = CursorExpired
SubscriptionHistoryExpired = CursorExpired
CursorReclaimed = CursorExpired
ExpiredCursor = CursorExpired


class InvalidCursor(SubscriptionError):
    """A cursor value is malformed or cannot be used."""


class ChangeRecord(object):
    """One key-level change inside a :class:`ChangeCommit`.

    Attributes (with several naming aliases for the record categories used
    across the API):

    * ``kind``/``op``/``type``: ``'put'``, ``'patch'`` or ``'delete'``;
    * ``row_type``: the original integer record category;
    * ``key``: the original binary key;
    * ``value``: the full new bytes for a put (``None`` for delete/patch);
    * ``intervals``: the ``(start, end, data)`` deltas for a patch.
    """

    __slots__ = ('_kind', '_row_type', '_key', '_value', '_intervals')

    def __init__(self, kind, row_type, key, value=None, intervals=()):
        if kind in _KIND_TO_WIRE:
            self._kind = kind
        elif kind in _WIRE_TO_KIND:
            self._kind = _WIRE_TO_KIND[kind]
        else:
            raise InvalidCursor('unknown change kind: %r' % (kind,))
        self._row_type = int(row_type)
        self._key = bytes(key)
        self._value = None if value is None else bytes(value)
        self._intervals = tuple(
            (int(s), int(e), bytes(d)) for s, e, d in (intervals or ()))

    # -- category tags ----------------------------------------------------
    @property
    def kind(self):
        return self._kind

    @property
    def op(self):
        return self._kind

    @property
    def operation(self):
        return self._kind

    @property
    def action(self):
        return self._kind

    @property
    def type(self):
        return self._kind

    @property
    def change_type(self):
        return self._kind

    @property
    def event(self):
        return self._kind

    @property
    def kind_name(self):
        return self._kind

    @property
    def code(self):
        return _KIND_TO_WIRE[self._kind]

    @property
    def kind_code(self):
        return _KIND_TO_WIRE[self._kind]

    @property
    def op_code(self):
        return _KIND_TO_WIRE[self._kind]

    @property
    def type_code(self):
        return _KIND_TO_WIRE[self._kind]

    @property
    def is_put(self):
        return self._kind == CHANGE_PUT

    @property
    def is_patch(self):
        return self._kind == CHANGE_PATCH

    @property
    def is_delete(self):
        return self._kind == CHANGE_DELETE

    # -- identity / payload ----------------------------------------------
    @property
    def row_type(self):
        return self._row_type

    @property
    def rowtype(self):
        return self._row_type

    @property
    def row(self):
        return self._row_type

    @property
    def category(self):
        return self._row_type

    @property
    def record_type(self):
        return self._row_type

    @property
    def key(self):
        return self._key

    @property
    def name(self):
        return self._key

    @property
    def key_bytes(self):
        return self._key

    @property
    def value(self):
        return self._value

    @property
    def data(self):
        return self._value

    @property
    def bytes(self):
        return self._value

    @property
    def new_bytes(self):
        return self._value

    @property
    def new_value(self):
        return self._value

    @property
    def payload(self):
        return self._value

    @property
    def content(self):
        return self._value

    @property
    def intervals(self):
        return self._intervals

    @property
    def ranges(self):
        return self._intervals

    @property
    def patches(self):
        return self._intervals

    @property
    def edits(self):
        return self._intervals

    @property
    def range_patches(self):
        return self._intervals

    @property
    def interval_list(self):
        return self._intervals

    def as_tuple(self):
        """Return ``(kind, row_type, key, value, intervals)``."""
        return (self._kind, self._row_type, self._key, self._value,
                self._intervals)

    def apply_to(self, state):
        """Apply this change to a ``(row_type, key) -> bytes`` replay map."""
        key_id = (self._row_type, self._key)
        if self._kind == CHANGE_PUT:
            state[key_id] = self._value
        elif self._kind == CHANGE_DELETE:
            state.pop(key_id, None)
        elif self._kind == CHANGE_PATCH:
            current = state.get(key_id)
            if current is None:
                raise RecordNotFound(self._row_type, self._key)
            result = bytearray(current)
            for start, end, data in self._intervals:
                result[start:end] = data
            state[key_id] = bytes(result)
        return state

    def __iter__(self):
        return iter(self.as_tuple())

    def __getitem__(self, item):
        if isinstance(item, str):
            return getattr(self, item)
        return self.as_tuple()[item]

    def __eq__(self, other):
        if isinstance(other, ChangeRecord):
            return self.as_tuple() == other.as_tuple()
        if isinstance(other, tuple):
            return self.as_tuple() == other
        return NotImplemented

    def __ne__(self, other):
        result = self.__eq__(other)
        if result is NotImplemented:
            return NotImplemented
        return not result

    def __hash__(self):
        return hash(self.as_tuple())

    def __repr__(self):
        if self._kind == CHANGE_PATCH:
            detail = '%d interval(s)' % len(self._intervals)
        elif self._kind == CHANGE_DELETE:
            detail = 'deleted'
        else:
            detail = '%d bytes' % (len(self._value or b''),)
        return '<ChangeRecord %s row_type=%d key=%r %s>' % (
            self._kind, self._row_type, self._key, detail)


class ChangeCommit(object):
    """One ordered official commit.

    A commit is the atomic delivery unit: a multi-key branch publication is
    a single :class:`ChangeCommit` with several :class:`ChangeRecord` entries
    and can never be split across pages.

    The cursor of a commit is its monotonic global commit sequence
    (``seq``); reading with cursor ``c`` returns exactly the commits whose
    ``seq`` is greater than ``c``.
    """

    __slots__ = ('_seq', '_kind', '_changes')

    def __init__(self, seq, kind, changes):
        self._seq = int(seq)
        if kind in _COMMIT_CODE_TO_KIND.values():
            self._kind = kind
        elif kind in _COMMIT_CODE_TO_KIND:
            self._kind = _COMMIT_CODE_TO_KIND[int(kind)]
        else:
            raise InvalidCursor('unknown commit kind: %r' % (kind,))
        self._changes = tuple(changes)

    @property
    def seq(self):
        return self._seq

    @property
    def cursor(self):
        return self._seq

    @property
    def id(self):
        return self._seq

    @property
    def commit_seq(self):
        return self._seq

    @property
    def sequence(self):
        return self._seq

    @property
    def seq_no(self):
        return self._seq

    @property
    def position(self):
        return self._seq

    @property
    def offset(self):
        return self._seq

    @property
    def kind(self):
        return self._kind

    @property
    def type(self):
        return self._kind

    @property
    def op(self):
        return self._kind

    @property
    def commit_kind(self):
        return self._kind

    @property
    def event_type(self):
        return self._kind

    @property
    def changes(self):
        return self._changes

    @property
    def entries(self):
        return self._changes

    @property
    def records(self):
        return self._changes

    @property
    def items(self):
        return self._changes

    @property
    def operations(self):
        return self._changes

    @property
    def events(self):
        return self._changes

    @property
    def modifications(self):
        return self._changes

    @property
    def is_publish(self):
        return self._kind == CHANGE_PUBLISH or len(self._changes) > 1

    @property
    def is_put(self):
        return self._kind == CHANGE_PUT

    @property
    def is_patch(self):
        return self._kind == CHANGE_PATCH

    @property
    def is_delete(self):
        return self._kind == CHANGE_DELETE

    @property
    def change(self):
        """The sole change for ordinary (single-key) commits."""
        if len(self._changes) != 1:
            raise SubscriptionError(
                'commit %d has %d changes; use .changes'
                % (self._seq, len(self._changes)))
        return self._changes[0]

    # Convenience proxies for the common single-change commit shape.
    @property
    def row_type(self):
        return self.change.row_type

    @property
    def key(self):
        return self.change.key

    @property
    def value(self):
        return self.change.value

    @property
    def intervals(self):
        return self.change.intervals

    def apply_to(self, state):
        """Replay every key change of this commit onto a replay map."""
        for change in self._changes:
            change.apply_to(state)
        return state

    def keys(self):
        """Return the ``(row_type, key)`` pairs touched by this commit."""
        return [(c.row_type, c.key) for c in self._changes]

    def __len__(self):
        return len(self._changes)

    def __iter__(self):
        return iter(self._changes)

    def __getitem__(self, item):
        if isinstance(item, str):
            return getattr(self, item)
        return self._changes[item]

    def __repr__(self):
        return '<ChangeCommit seq=%d kind=%s changes=%d>' % (
            self._seq, self._kind, len(self._changes))


class ChangePage(object):
    """An ordered page of commits plus the cursor for the next read.

    The page behaves like the list of :class:`ChangeCommit` objects it
    carries (``len``/index/iteration).  ``next_cursor`` (also exposed as
    ``cursor``/``next``) is the cursor to pass to the following read; it is
    also the cursor a terminal acknowledges after processing the page.
    """

    def __init__(self, commits, next_cursor, start_cursor=None,
                 has_more=False):
        self._commits = tuple(commits)
        self._next_cursor = int(next_cursor)
        self._start_cursor = (int(start_cursor)
                              if start_cursor is not None else None)
        self._has_more = bool(has_more)

    @property
    def commits(self):
        return self._commits

    @property
    def changes(self):
        return self._commits

    @property
    def entries(self):
        return self._commits

    @property
    def records(self):
        return self._commits

    @property
    def items(self):
        return self._commits

    @property
    def results(self):
        return self._commits

    @property
    def page(self):
        return self._commits

    @property
    def next_cursor(self):
        return self._next_cursor

    @property
    def next(self):
        return self._next_cursor

    @property
    def next_position(self):
        return self._next_cursor

    @property
    def next_seq(self):
        return self._next_cursor

    @property
    def cursor(self):
        # The cursor that identifies the end of this page and starts the
        # next read (cursor semantics are "last committed sequence seen").
        return self._next_cursor

    @property
    def end_cursor(self):
        return self._next_cursor

    @property
    def ack_cursor(self):
        return self._next_cursor

    @property
    def start_cursor(self):
        return self._start_cursor if self._start_cursor is not None \
            else (self._commits[0].seq if self._commits else self._next_cursor)

    @property
    def from_cursor(self):
        return self.start_cursor

    @property
    def has_more(self):
        return self._has_more

    @property
    def has_next(self):
        return self._has_more

    @property
    def more(self):
        return self._has_more

    @property
    def is_empty(self):
        return not self._commits

    def __len__(self):
        return len(self._commits)

    def __iter__(self):
        return iter(self._commits)

    def __getitem__(self, item):
        if isinstance(item, str):
            return getattr(self, item)
        return self._commits[item]

    def __bool__(self):
        return bool(self._commits)

    def __repr__(self):
        return '<ChangePage commits=%d next_cursor=%d has_more=%r>' % (
            len(self._commits), self._next_cursor, self._has_more)


def _encode_change_frame(commit):
    """Encode one :class:`ChangeCommit` as a length-prefixed CRC frame."""
    body = bytearray()
    body += CHANGE_MAGIC
    body += struct.pack('>B', CHANGE_VERSION)
    if commit.kind == CHANGE_PUBLISH:
        commit_code = _WIRE_COMMIT_PUBLISH
    else:
        commit_code = _KIND_TO_WIRE[commit.kind]
    body += struct.pack('>B', commit_code)
    body += struct.pack('>Q', int(commit.seq))
    body += struct.pack('>I', len(commit.changes))
    for change in commit.changes:
        body += struct.pack('>B', _KIND_TO_WIRE[change.kind])
        body += struct.pack('>i', int(change.row_type))
        key_bytes = bytes(change.key)
        body += struct.pack('>I', len(key_bytes))
        body += key_bytes
        if change.kind == CHANGE_PUT:
            value = bytes(change.value or b'')
            body += struct.pack('>Q', len(value))
            body += value
        elif change.kind == CHANGE_PATCH:
            intervals = change.intervals
            body += struct.pack('>Q', 0)  # base value length (informational)
            body += struct.pack('>I', len(intervals))
            for start, end, data in intervals:
                data = bytes(data)
                body += struct.pack('>QQ', int(start), int(end))
                body += struct.pack('>I', len(data))
                body += data
        else:  # delete: no payload
            pass
    body += crc32_struct.pack(zlib.crc32(bytes(body)) & 0xFFFFFFFF)
    payload = bytes(body)
    return struct.pack('>I', len(payload)) + payload


def _decode_change_payload(payload):
    """Decode a change-log payload (including its trailing CRC)."""
    if len(payload) < 4 + 1 + 1 + 8 + 4 + 4:
        raise ValueError('change record too short')
    pos = 0
    if payload[pos:pos + 4] != CHANGE_MAGIC:
        raise ValueError('bad change log magic')
    pos += 4
    version = payload[pos]
    pos += 1
    if version != CHANGE_VERSION:
        raise ValueError('unsupported change log version: %r' % (version,))
    commit_code = payload[pos]
    pos += 1
    commit_kind = _COMMIT_CODE_TO_KIND.get(commit_code)
    if commit_kind is None:
        raise ValueError('unknown commit kind code: %r' % (commit_code,))
    seq = struct.unpack_from('>Q', payload, pos)[0]
    pos += 8
    n_changes = struct.unpack_from('>I', payload, pos)[0]
    pos += 4
    crc_stored = struct.unpack_from('>I', payload, len(payload) - 4)[0]
    crc_calc = zlib.crc32(payload[:-4]) & 0xFFFFFFFF
    if crc_stored != crc_calc:
        raise BadCrc(crc_stored, crc_calc)
    changes = []
    for _ in range(n_changes):
        op_code = payload[pos]
        pos += 1
        kind = _WIRE_TO_KIND.get(op_code)
        if kind is None:
            raise ValueError('unknown change op code: %r' % (op_code,))
        row_type = struct.unpack_from('>i', payload, pos)[0]
        pos += 4
        key_len = struct.unpack_from('>I', payload, pos)[0]
        pos += 4
        if pos + key_len > len(payload) - 4:
            raise ValueError('truncated change key')
        key = payload[pos:pos + key_len]
        pos += key_len
        value = None
        intervals = ()
        if kind == CHANGE_PUT:
            value_len = struct.unpack_from('>Q', payload, pos)[0]
            pos += 8
            if pos + value_len > len(payload) - 4:
                raise ValueError('truncated change value')
            value = payload[pos:pos + value_len]
            pos += value_len
        elif kind == CHANGE_PATCH:
            _value_len = struct.unpack_from('>Q', payload, pos)[0]
            pos += 8
            n_ranges = struct.unpack_from('>I', payload, pos)[0]
            pos += 4
            ranges = []
            for _r in range(n_ranges):
                start, end = struct.unpack_from('>QQ', payload, pos)
                pos += 16
                data_len = struct.unpack_from('>I', payload, pos)[0]
                pos += 4
                if pos + data_len > len(payload) - 4:
                    raise ValueError('truncated patch interval data')
                data = payload[pos:pos + data_len]
                pos += data_len
                ranges.append((start, end, data))
            intervals = tuple(ranges)
        changes.append(ChangeRecord(kind, row_type, key, value, intervals))
    return ChangeCommit(seq, commit_kind, changes)


def _coerce_cursor_value(cursor):
    """Normalize a cursor argument (int / page-like / None) to an int."""
    if cursor is None:
        return None
    if isinstance(cursor, bool):
        return int(cursor)
    if isinstance(cursor, ChangePage):
        return int(cursor.next_cursor)
    if isinstance(cursor, ChangeCommit):
        return int(cursor.seq)
    for attr in ('next_cursor', 'cursor', 'next_position', 'next'):
        if hasattr(cursor, attr):
            value = getattr(cursor, attr)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return int(value)
    return int(cursor)


def _first_non_none(*values):
    for value in values:
        if value is not None:
            return value
    return None


class ChangeLog(object):
    """Durable ordered commit log plus per-subscription ack state.

    Layout (all inside ``<db>/changes/``)::

        changelog.log   append-only CRC-framed commit frames
        state.json      reclaim watermark + {name: {ack, baseline_seq}}
        *.rewrite.tmp   transient prefix-rewrite output (crash leftovers
                        are removed on open)

    The log is recovered like the other framed logs: a torn/corrupt tail is
    truncated to the last valid frame boundary.  History reclamation rewrites
    the log atomically (temp file + ``os.replace``), so a crash mid-rewrite
    leaves the previous log intact and the temp file is discarded on reopen.
    """

    def __init__(self, base_path):
        self.base_path = base_path
        self.root = os.path.join(base_path, CHANGES_DIRNAME)
        self.log_path = os.path.join(self.root, CHANGE_LOG_FILENAME)
        self.state_path = os.path.join(self.root, SUBSCRIPTION_STATE_FILENAME)
        self.rewrite_path = os.path.join(self.root, CHANGE_REWRITE_TMP)
        self.fd = None
        self._lock = threading.RLock()
        # (seq, frame_offset, frame_total_bytes) for every valid frame.
        self._index = []
        self.state = {'version': CHANGE_VERSION, 'reclaim_floor': 0,
                      'subs': {}}
        self.handles = {}

    # -- lifecycle --------------------------------------------------------
    @property
    def is_open(self):
        return self.fd is not None

    def open(self, create=False):
        """Open/recover the log.

        With ``create=False`` (database open) an absent ``changes/`` directory
        means the feature has never been used and the log stays closed.
        With ``create=True`` (first ``subscribe``) the directory and files
        are created.
        """
        with self._lock:
            if self.fd is not None:
                return
            if not os.path.isdir(self.root):
                if not create:
                    return
                os.makedirs(self.root)
            self._load_state_locked()
            # Remove leftovers from an interrupted prefix rewrite.
            for stale in (self.rewrite_path, self.state_path + '.tmp'):
                try:
                    os.unlink(stale)
                except OSError:
                    pass
            if not os.path.exists(self.log_path):
                with open(self.log_path, 'wb'):
                    pass
            self.fd = open(self.log_path, 'a+b')
            self._recover_locked()
            if create and not os.path.exists(self.state_path):
                self._save_state_locked()

    def close(self):
        with self._lock:
            if self.fd is not None:
                try:
                    self.fd.flush()
                    os.fsync(self.fd.fileno())
                except OSError:
                    pass
                self.fd.close()
                self.fd = None

    # -- durable state -----------------------------------------------------
    def _load_state_locked(self):
        try:
            with open(self.state_path, 'rb') as fobj:
                data = json.loads(fobj.read().decode('utf-8'))
        except OSError:
            return
        except (ValueError, UnicodeDecodeError) as exc:
            logger.warning('Subscription state %s is unreadable (%s); '
                          'starting with empty ack state',
                          self.state_path, exc)
            return
        if not isinstance(data, dict):
            return
        subs = data.get('subs')
        self.state = {
            'version': int(data.get('version', CHANGE_VERSION) or
                           CHANGE_VERSION),
            'reclaim_floor': int(data.get('reclaim_floor', 0) or 0),
            'subs': dict(subs) if isinstance(subs, dict) else {},
        }

    def _save_state_locked(self):
        tmp = self.state_path + '.tmp'
        payload = json.dumps(self.state, ensure_ascii=True, sort_keys=True,
                             indent=2).encode('utf-8')
        with open(tmp, 'wb') as fobj:
            fobj.write(payload)
            fobj.flush()
            os.fsync(fobj.fileno())
        os.replace(tmp, self.state_path)
        _fsync_dir(self.root)

    # -- recovery / indexing ---------------------------------------------
    def _recover_locked(self):
        index = []
        valid_size = 0
        try:
            current_size = os.stat(self.log_path).st_size
        except OSError:
            current_size = 0
        with open(self.log_path, 'rb') as reader:
            while True:
                frame_offset = reader.tell()
                header = _read_exact(reader, crc32_size)
                if len(header) < crc32_size:
                    break
                (payload_len,) = crc32_struct.unpack(header)
                if payload_len == 0 or payload_len > CHANGE_MAX_PAYLOAD:
                    logger.warning(
                        'Change log %s has invalid frame length %d at %d; '
                        'ignoring tail', self.log_path, payload_len,
                        frame_offset)
                    break
                payload = _read_exact(reader, payload_len)
                if len(payload) < payload_len:
                    logger.warning(
                        'Change log %s has a short final frame (%d/%d bytes); '
                        'discarding the incomplete commit',
                        self.log_path, len(payload), payload_len)
                    break
                try:
                    commit = _decode_change_payload(payload)
                except Exception as exc:
                    logger.warning(
                        'Change log %s has an unreadable frame at %d (%s); '
                        'discarding the tail', self.log_path, frame_offset,
                        exc)
                    break
                index.append((commit.seq, frame_offset,
                              crc32_size + payload_len))
                valid_size = reader.tell()
        self._index = index
        if current_size != valid_size and self.fd is not None:
            self.fd.flush()
            os.ftruncate(self.fd.fileno(), valid_size)
            self.fd.flush()
            try:
                os.fsync(self.fd.fileno())
            except OSError:
                pass
            logger.info('Truncated change log %s to %d valid bytes',
                        self.log_path, valid_size)

    def _read_frame_at_locked(self, entry):
        _seq, offset, _total = entry
        with open(self.log_path, 'rb') as reader:
            reader.seek(offset)
            header = _read_exact(reader, crc32_size)
            (payload_len,) = crc32_struct.unpack(header)
            payload = _read_exact(reader, payload_len)
        return _decode_change_payload(payload)

    def _all_commits_locked(self):
        return [self._read_frame_at_locked(entry) for entry in self._index]

    def seq_present(self, seq):
        with self._lock:
            return any(entry[0] == int(seq) for entry in self._index)

    # -- appends -----------------------------------------------------------
    def _write_frame_locked(self, frame, seq):
        if self.fd is None:
            raise SubscriptionError('subscription change log is not open')
        offset = os.fstat(self.fd.fileno()).st_size
        view = memoryview(frame)
        while len(view):
            written = self.fd.write(view)
            if not written:
                raise IOError('short write appending to change log')
            view = view[written:]
        self.fd.flush()
        os.fsync(self.fd.fileno())
        self._index.append((int(seq), offset, len(frame)))

    def append_commit(self, commit):
        frame = _encode_change_frame(commit)
        with self._lock:
            self._write_frame_locked(frame, commit.seq)

    def append_raw_frame(self, frame, seq=None):
        """Append a pre-encoded frame (used by publish crash recovery)."""
        if seq is None:
            header_len = crc32_size
            (payload_len,) = crc32_struct.unpack(frame[:header_len])
            payload = frame[header_len:header_len + payload_len]
            seq = _decode_change_payload(payload).seq
        with self._lock:
            if any(entry[0] == int(seq) for entry in self._index):
                return False
            self._write_frame_locked(frame, seq)
            return True

    def reconcile_frame(self, frame):
        """Append ``frame`` if its commit seq is not already in the log."""
        return self.append_raw_frame(frame)

    # -- reads -------------------------------------------------------------
    def read_commits(self, cursor, limit=None):
        """Return a :class:`ChangePage` of commits with ``seq > cursor``.

        Raises :class:`CursorExpired` when ``cursor`` is below the durable
        reclaim watermark.  ``limit`` caps the number of whole commits
        returned; a multi-change commit is never split.
        """
        cursor = _coerce_cursor_value(cursor)
        with self._lock:
            floor = int(self.state.get('reclaim_floor', 0) or 0)
            if cursor < floor:
                raise CursorExpired(cursor=cursor, reclaim_floor=floor)
            seqs = [entry[0] for entry in self._index]
            start = bisect_right(seqs, cursor)
            if limit is None:
                end = len(self._index)
            else:
                limit = max(0, int(limit))
                end = min(len(self._index), start + limit)
            commits = [self._read_frame_at_locked(self._index[i])
                       for i in range(start, end)]
            has_more = end < len(self._index)
            next_cursor = commits[-1].seq if commits else cursor
            return ChangePage(commits, next_cursor, start_cursor=cursor,
                              has_more=has_more)

    # -- subscription registry / acks ------------------------------------
    def register(self, db, key, name_bytes, baseline_seq):
        """Create durable state for a brand-new subscription."""
        with self._lock:
            self.open(create=True)
            if key in self.state['subs']:
                raise SubscriptionExists(
                    'subscription already exists: %r' % (name_bytes,))
            seq = int(baseline_seq)
            # The initial ack is the baseline cursor: the subscription is
            # only interested in commits strictly after the baseline.
            self.state['subs'][key] = {
                'ack': seq, 'baseline_seq': seq}
            self._save_state_locked()
            return self._build_handle(db, key, name_bytes, seq, seq)

    def attach(self, db, key, name_bytes):
        """Attach a handle to an existing durable subscription."""
        with self._lock:
            self.open(create=True)
            state = self.state['subs'].get(key)
            if state is None:
                raise SubscriptionNotFound(name_bytes)
            baseline_seq = int(state.get('baseline_seq',
                                          state.get('ack', 0)))
            ack = int(state.get('ack', baseline_seq))
            return self._build_handle(db, key, name_bytes,
                                      baseline_seq, ack)

    def _build_handle(self, db, key, name_bytes, baseline_seq, ack):
        existing = self.handles.get(key)
        if existing is not None:
            return existing
        baseline = _SubscriptionBaseline(db, seq=baseline_seq)
        sub = Subscription(db, key, name_bytes, baseline,
                           baseline_seq, ack, self)
        self.handles[key] = sub
        return sub

    def acknowledge(self, key, cursor):
        cursor = _coerce_cursor_value(cursor)
        with self._lock:
            self.open(create=True)
            state = self.state['subs'].setdefault(key, {
                'ack': int(cursor), 'baseline_seq': int(cursor)})
            # Acknowledgement is a monotonic high-water mark: duplicate or
            # older confirmations can never move progress backwards.
            new_ack = max(int(state.get('ack', 0)), int(cursor))
            state['ack'] = new_ack
            self._save_state_locked()
            handle = self.handles.get(key)
            if handle is not None:
                handle._ack = new_ack
                if handle._cursor < new_ack:
                    handle._cursor = new_ack
            return new_ack

    def ack_floor(self):
        """The smallest durable ack across all named subscriptions."""
        with self._lock:
            acks = [int(state.get('ack', 0))
                    for state in self.state['subs'].values()]
            return min(acks) if acks else int(
                self.state.get('reclaim_floor', 0) or 0)

    def list_names(self):
        with self._lock:
            return sorted(
                key.encode('utf-8', 'surrogateescape')
                for key in self.state['subs'])

    def reclaim_to_min_ack(self, floor=None):
        """Reclaim log commits at or below ``floor`` (default: slowest ack).

        The reclaim watermark is monotonic.  The log is rewritten atomically
        to contain only commits with ``seq > floor``.  Returns the watermark.
        """
        with self._lock:
            if self.fd is None:
                self.open(create=False)
            if self.fd is None:
                return int(self.state.get('reclaim_floor', 0) or 0)
            old_floor = int(self.state.get('reclaim_floor', 0) or 0)
            if floor is None:
                floor = self.ack_floor()
            floor = max(old_floor, int(floor))
            all_commits = self._all_commits_locked()
            kept = [commit for commit in all_commits if commit.seq > floor]
            removed = len(all_commits) - len(kept)
            if removed > 0:
                tmp = self.rewrite_path
                with open(tmp, 'wb') as fobj:
                    for commit in kept:
                        fobj.write(_encode_change_frame(commit))
                    fobj.flush()
                    os.fsync(fobj.fileno())
                try:
                    self.fd.flush()
                except OSError:
                    pass
                self.fd.close()
                self.fd = None
                os.replace(tmp, self.log_path)
                _fsync_dir(self.root)
                self.fd = open(self.log_path, 'a+b')
                self._recover_locked()
                logger.info(
                    'Reclaimed %d subscription commit(s) through seq %d; '
                    '%d commit(s) retained', removed, floor, len(kept))
            self.state['reclaim_floor'] = floor
            self._save_state_locked()
            return floor


class Subscription(object):
    """A named consumer handle for the official-change stream.

    Obtain one through :meth:`Tritcask.subscribe` (create-or-open),
    :meth:`Tritcask.create_subscription` or :meth:`Tritcask.subscription`.

    Typical terminal loop::

        sub = db.subscribe(b'inspection-terminal')
        baseline = sub.baseline          # traversable read-only snapshot
        cursor = sub.start_cursor        # == baseline.seq
        while True:
            page = sub.read(cursor, max_commits=16)
            for commit in page:           # ordered, whole commits
                for change in commit.changes:
                    replay(change)
            if not page:
                break
            sub.ack(page.next_cursor)     # durable per-name progress
            cursor = page.next_cursor
    """

    def __init__(self, db, name_key, name, baseline, start_cursor, ack,
                 manager):
        self._db = db
        self._name_key = name_key
        self._name = bytes(name)
        self._baseline = baseline
        self._start_cursor = int(start_cursor)
        self._ack = int(ack)
        self._cursor = int(ack)
        self._manager = manager
        self._closed = False

    # -- identity ----------------------------------------------------------
    @property
    def name(self):
        """The subscription name as originally supplied (bytes)."""
        return self._name

    @property
    def name_bytes(self):
        return self._name

    @property
    def name_text(self):
        return self._name_key

    @property
    def closed(self):
        return self._closed

    def __repr__(self):
        return '<Subscription %r start_cursor=%d ack=%d>' % (
            self._name, self._start_cursor, self._ack)

    # -- baseline ----------------------------------------------------------
    @property
    def baseline(self):
        """A traversable read-only baseline pinned at the start point."""
        return self._baseline

    def get_baseline(self):
        return self._baseline

    def read_baseline(self):
        return self._baseline

    def baseline_transaction(self):
        return self._baseline

    def baseline_snapshot(self):
        return self._baseline

    def snapshot(self):
        return self._baseline

    def transaction(self):
        return self._baseline

    # -- cursors -----------------------------------------------------------
    @property
    def start_cursor(self):
        """The cursor corresponding to the subscription's baseline."""
        return self._start_cursor

    @property
    def start(self):
        return self._start_cursor

    @property
    def initial_cursor(self):
        return self._start_cursor

    @property
    def baseline_cursor(self):
        return self._start_cursor

    @property
    def cursor(self):
        """The handle's current stateful read position (last ack/advance)."""
        return self._cursor

    @property
    def position(self):
        return self._cursor

    @property
    def ack_cursor(self):
        """The last durably acknowledged cursor."""
        return self._ack

    @property
    def last_ack(self):
        return self._ack

    @property
    def acknowledged_cursor(self):
        return self._ack

    # -- on-disk locations / internals (useful for recovery tooling) -------
    @property
    def log(self):
        return self._manager

    @property
    def change_log(self):
        return self._manager

    @property
    def directory(self):
        return self._manager.root

    @property
    def dir(self):
        return self._manager.root

    @property
    def changes_dir(self):
        return self._manager.root

    @property
    def log_path(self):
        return self._manager.log_path

    @property
    def changelog_path(self):
        return self._manager.log_path

    @property
    def state_path(self):
        return self._manager.state_path

    # -- reading -----------------------------------------------------------
    def read(self, cursor=None, limit=None, max_commits=None, count=None,
             max_count=None, batch_size=None, page_size=None, n=None,
             max_results=None, **kwargs):
        """Read up to ``limit`` whole commits after ``cursor``.

        ``cursor`` defaults to the handle's current position (its last
        acknowledged cursor after a reopen).  ``limit``/``max_commits``
        cap the number of commits; ``None`` returns every commit currently
        available.  Returns a :class:`ChangePage` in commit order with the
        next usable cursor.  A commit containing several key changes (a
        published branch) is always returned whole.

        A cursor whose history was reclaimed raises :class:`CursorExpired`.
        """
        cur = _coerce_cursor_value(cursor)
        if cur is None:
            cur = self._cursor
        lim = _first_non_none(
            limit, max_commits, count, max_count, batch_size, page_size, n,
            max_results, kwargs.get('max'), kwargs.get('max_n'),
            kwargs.get('num'))
        page = self._manager.read_commits(cur, lim)
        self._cursor = page.next_cursor
        return page

    def read_page(self, limit=None, cursor=None, **kwargs):
        """Limit-first variant of :meth:`read`."""
        return self.read(cursor=cursor, limit=limit, **kwargs)

    def read_from(self, cursor=None, limit=None, max_commits=None, **kwargs):
        """Read commits strictly after ``cursor`` (cursor-first form)."""
        return self.read(cursor=cursor, limit=limit,
                         max_commits=max_commits, **kwargs)

    read_after = read_from
    read_since = read_from
    get_page = read_from
    read_batch = read_page

    def fetch(self, limit=None, cursor=None, max_commits=None, **kwargs):
        """Poll-style read: fetch up to ``limit`` commits."""
        return self.read(cursor=cursor, limit=limit,
                         max_commits=max_commits, **kwargs)

    def next_page(self, limit=None, **kwargs):
        """Read the next page from the handle's stateful position."""
        return self.read(limit=limit, **kwargs)

    next_batch = next_page
    fetch_page = fetch

    def read_commits(self, cursor=None, limit=None, **kwargs):
        return self.read(cursor=cursor, limit=limit, **kwargs)

    def get_changes(self, cursor=None, limit=None, **kwargs):
        return self.read(cursor=cursor, limit=limit, **kwargs)

    def changes(self, cursor=None, limit=None, **kwargs):
        return self.read(cursor=cursor, limit=limit, **kwargs)

    def poll(self, limit=None, cursor=None, **kwargs):
        return self.fetch(limit=limit, cursor=cursor, **kwargs)

    def drain(self, limit=None, cursor=None, **kwargs):
        return self.fetch(limit=limit, cursor=cursor, **kwargs)

    def page(self, limit=None, cursor=None, **kwargs):
        return self.read_page(limit=limit, cursor=cursor, **kwargs)

    def iter_pages(self, limit=100, cursor=None):
        """Yield pages until an empty page is returned."""
        cur = _coerce_cursor_value(cursor)
        if cur is None:
            cur = self._cursor
        while True:
            page = self._manager.read_commits(cur, limit)
            yield page
            if not page.commits:
                return
            cur = page.next_cursor

    def iter_commits(self, cursor=None, limit=None):
        """Yield commits from the cursor (pages of ``limit`` if given)."""
        if limit is None:
            page = self.read(cursor=cursor)
            for commit in page:
                yield commit
            return
        for page in self.iter_pages(limit=limit, cursor=cursor):
            for commit in page:
                yield commit

    # -- acknowledgement ---------------------------------------------------
    def ack(self, cursor=None):
        """Durably confirm that all commits through ``cursor`` are processed.

        The cursor is monotonic: acknowledging an older/duplicate cursor
        never regresses the stored position.  Returns the new high-water
        cursor.
        """
        if cursor is None:
            cursor = self._cursor
        cursor = _coerce_cursor_value(cursor)
        return self._manager.acknowledge(self._name_key, cursor)

    acknowledge = ack
    confirm = ack
    acknowledge_cursor = ack
    acknowledge_page = ack
    ack_page = ack
    confirm_cursor = ack
    mark_acked = ack
    mark_read = ack
    mark_processed = ack
    save_ack = ack
    save_checkpoint = ack
    checkpoint = ack
    commit_position = ack
    set_ack = ack
    update_ack = ack
    persist_ack = ack

    # -- retention ---------------------------------------------------------
    def reclaim(self, floor=None):
        """Reclaim change history up to the slowest subscriber ack."""
        return self._manager.reclaim_to_min_ack(floor)

    def compact(self, floor=None):
        """Alias for :meth:`reclaim` on the change log."""
        return self.reclaim(floor)

    # -- lifecycle ---------------------------------------------------------
    def close(self):
        """Release the baseline transaction (durable state stays on disk)."""
        self._closed = True
        baseline = self._baseline
        if baseline is not None and hasattr(baseline, 'close'):
            try:
                baseline.close()
            except Exception:
                pass

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False


# API naming aliases for the subscription handle and its on-disk pieces.
ChangeSubscription = Subscription
NamedSubscription = Subscription
SubscriptionHandle = Subscription
ChangeFeed = Subscription
ChangeReader = Subscription
SubscriptionReader = Subscription

# The durable log/registry is sometimes referred to by these names.
SubscriptionManager = ChangeLog
SubscriptionLog = ChangeLog
CommitLog = ChangeLog
ChangeJournal = ChangeLog
SubscriptionJournal = ChangeLog

SUBSCRIPTION_DIRNAME = CHANGES_DIRNAME
CHANGELOG_FILENAME = CHANGE_LOG_FILENAME
SUBSCRIPTION_LOG_FILENAME = CHANGE_LOG_FILENAME
SUBSCRIPTION_STATE_FILE = SUBSCRIPTION_STATE_FILENAME
CHANGELOG_MAGIC = CHANGE_MAGIC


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
        # Named official-change subscription log/registry (lazily created by
        # the first subscribe(); recovered read-only when the directory exists).
        self._change_log = ChangeLog(self.base_path)
        self._closed = False
        if not os.path.exists(self.base_path):
            os.makedirs(self.base_path)
        elif not os.path.isdir(self.base_path):
            raise ValueError('path must be a directory.')
        self.live_file = None
        self._immutable = {}
        self._find_data_files()
        # Remove temp files left by interrupted merges/publishes/log rewrites.
        # A torn final live-data record is intentionally left to the existing
        # scan/rotation recovery (BadCrc -> rotate the live file).
        self._cleanup_stray_temp_files()
        self._build_keydir()
        # Recover committed range patches before any automatic merge so the
        # overlay is part of the in-memory view.
        self._recover_patch_wal()
        # Recover the official-change subscription log and its ack state.
        self._recover_change_log()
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
        if self._change_log is not None:
            for sub in list(self._change_log.handles.values()):
                try:
                    sub.close()
                except Exception:
                    pass
            self._change_log.close()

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
    # Official-change subscription integration
    # ------------------------------------------------------------------

    @property
    def change_log(self):
        """The :class:`ChangeLog` backing all named subscriptions."""
        return self._change_log

    def _recover_change_log(self):
        """Open/recover the subscription change log if it exists on disk."""
        self._change_log.open(create=False)
        if self._change_log.is_open:
            max_seq = max((entry[0] for entry in self._change_log._index),
                          default=0)
            if max_seq > self._commit_seq:
                # Change commits use the same global commit sequence space.
                self._commit_seq = max_seq
            logger.info('Recovered %d subscription commit record(s), '
                        'reclaim floor=%d',
                        len(self._change_log._index),
                        self._change_log.state.get('reclaim_floor', 0))

    def _append_official_commit(self, commit):
        """Durably append one official commit to the subscription stream.

        Must be called while holding ``_commit_lock`` and only after the
        official store has durably accepted the commit; the change-log
        append itself is framed, flushed and fsynced, so a complete frame
        is the subscription commit basis.
        """
        log = self._change_log
        if log is not None and log.is_open:
            log.append_commit(commit)

    def _reclaim_subscription_history(self, floor=None):
        """Reclaim subscription history up to the slowest durable ack."""
        log = getattr(self, '_change_log', None)
        if log is None or not log.is_open:
            return 0
        return log.reclaim_to_min_ack(floor)

    def _keys_at_seq(self, seq):
        """Return the set of ``(row_type, key)`` alive at commit ``seq``."""
        with self._commit_lock:
            key_ids = set(self._keydir)
            key_ids.update(self._chains)
            keydir = dict(self._keydir)
            chains = {key_id: list(chain)
                      for key_id, chain in self._chains.items()}
        alive = set()
        for key_id in key_ids:
            chain = chains.get(key_id)
            if not chain:
                kd_entry = keydir.get(key_id)
                if kd_entry is None:
                    continue
                chain = [_BaseVersion(0, kd_entry)]
            exists = False
            for version in chain:
                if version.seq > seq:
                    break
                if isinstance(version, _DeleteVersion):
                    exists = False
                elif isinstance(version, (_BaseVersion, _FullVersion)):
                    exists = True
                # _PatchVersion does not change existence.
            if exists:
                alive.add(key_id)
        return alive

    def _repair_live_tail(self):
        """Truncate a torn/corrupt final record of the live data file.

        A process killed while appending the last official commit can leave a
        partial record at the tail of the live file.  The normal entry scan
        stops at the first bad record, which would also hide any later
        records in the same file; repairing the tail to the last complete,
        CRC-valid boundary makes reopening and subsequent appends clean.
        """
        live = self.live_file
        if live is None or getattr(live, 'fd', None) is None:
            return
        path = live.filename
        try:
            file_size = os.stat(path).st_size
        except OSError:
            return
        valid_end = 0
        with open(path, 'rb') as reader:
            while True:
                frame_start = reader.tell()
                crc_bytes = _read_exact(reader, crc32_size)
                if len(crc_bytes) < crc32_size:
                    break
                try:
                    (crc_stored,) = crc32_struct.unpack(crc_bytes)
                except struct.error:
                    break
                header = _read_exact(reader, header_size)
                if len(header) < header_size:
                    break
                try:
                    _tstamp, key_sz, value_sz, _row_type = \
                        header_struct.unpack(header)
                except struct.error:
                    break
                if key_sz < 0 or value_sz < 0 or \
                        key_sz > 512 * 1024 * 1024 or \
                        value_sz > 2 * 1024 * 1024 * 1024:
                    logger.warning(
                        'Live file %s has implausible record sizes at %d; '
                        'repairing tail', path, frame_start)
                    break
                key = _read_exact(reader, key_sz)
                if len(key) < key_sz:
                    break
                value = _read_exact(reader, value_sz)
                if len(value) < value_sz:
                    break
                crc_calc = zlib.crc32(header + key + value) & 0xFFFFFFFF
                if crc_calc != crc_stored:
                    logger.warning(
                        'Live file %s has a bad CRC at %d; truncating the '
                        'torn tail', path, frame_start)
                    break
                valid_end = reader.tell()
        if valid_end < file_size:
            logger.warning('Repairing live data file %s: truncating %d '
                          'tail bytes at offset %d',
                          path, file_size - valid_end, valid_end)
            live.fd.flush()
            os.ftruncate(live.fd.fileno(), valid_end)
            live.fd.flush()
            try:
                os.fsync(live.fd.fileno())
            except OSError:
                pass

    def _cleanup_stray_temp_files(self):
        """Remove temp files left by interrupted merges/publishes/log rewrites.

        ``TempDataFile`` outputs are named
        ``<id>.tmp<random>.tritcask-v1.data`` (plus a ``.hint``); hint
        builders use a bare ``tmp<random>`` name in the database directory;
        publish intents use ``.publish-intent.tmp``.  A crash mid-operation
        leaves these behind and they must not count as live data or consume
        disk indefinitely.
        """
        try:
            names = os.listdir(self.base_path)
        except OSError:
            return
        for name in names:
            path = os.path.join(self.base_path, name)
            if not os.path.isfile(path):
                continue
            remove = False
            if name == '.publish-intent.tmp':
                remove = True
            elif name.endswith(FILE_SUFFIX) and '.tmp' in name:
                remove = True
            elif name.endswith(FILE_SUFFIX + HINT) and '.tmp' in name:
                remove = True
            elif re.match(r'^tmp[A-Za-z0-9_]{8,}$', name):
                remove = True
            if remove:
                try:
                    os.unlink(path)
                    logger.info('Removed stray temporary file %s', name)
                except OSError as exc:
                    logger.warning('Could not remove stray temp file %s: %s',
                                   name, exc)

    @staticmethod
    def _normalize_subscription_name(name):
        if isinstance(name, str):
            name_bytes = name.encode('utf-8')
        elif isinstance(name, bytes):
            name_bytes = bytes(name)
        elif isinstance(name, bytearray, memoryview):
            name_bytes = bytes(name)
        else:
            raise ValueError('subscription name must be bytes or str')
        if not name_bytes:
            raise ValueError('subscription name must not be empty')
        if b'\x00' in name_bytes:
            raise ValueError('subscription name contains NUL')
        if len(name_bytes) > 255:
            raise ValueError('subscription name must be at most 255 bytes')
        return name_bytes, name_bytes.decode('utf-8', 'surrogateescape')

    def _open_subscription(self, name, snapshot=None, create=True):
        name_bytes, key = self._normalize_subscription_name(name)
        log = self._change_log
        with self._commit_lock:
            # Ensure the log/state exist (no-op when already open).
            log.open(create=True)
            if create == 'new' and key in log.state['subs']:
                raise SubscriptionExists(
                    'subscription already exists: %r' % (name_bytes,))
            if create is False and key not in log.state['subs']:
                raise SubscriptionNotFound(name_bytes)
            snapshot_seq = None
            if snapshot is not None:
                snapshot_seq = int(getattr(snapshot, 'seq', snapshot))
            if key in log.state['subs']:
                return log.attach(self, key, name_bytes)
            baseline_seq = self._commit_seq if snapshot_seq is None \
                else snapshot_seq
            return log.register(self, key, name_bytes, baseline_seq)

    def subscribe(self, name, snapshot=None, baseline=None, **kwargs):
        """Open an existing named subscription or create a new one.

        A new subscription is pinned to the current commit point (or to
        ``snapshot``/``baseline``, which may be a :class:`ReadTransaction`
        or a sequence number): it returns a :class:`Subscription` whose
        ``baseline`` is a traversable read-only view and whose
        ``start_cursor`` is exactly the baseline sequence.  Commits read
        from that cursor are precisely the commits after the baseline, even
        when writes happen while the baseline is being traversed.

        Reopening the database and calling ``subscribe(same_name)`` returns
        the durable subscription resumed from its last acknowledged cursor.
        """
        snap = snapshot if snapshot is not None else baseline
        return self._open_subscription(name, snapshot=snap, create=True)

    def create_subscription(self, name, snapshot=None, baseline=None,
                            **kwargs):
        """Create a new named subscription; raise :class:`SubscriptionExists`
        if the name is already in use."""
        snap = snapshot if snapshot is not None else baseline
        return self._open_subscription(name, snapshot=snap, create='new')

    def subscription(self, name):
        """Return the durable subscription named ``name`` (must exist)."""
        return self._open_subscription(name, create=False)

    get_subscription = subscription
    open_subscription = subscription
    load_subscription = subscription
    get_change_subscription = subscription
    change_subscription = subscribe
    watch = subscribe
    watch_changes = subscribe
    create_change_subscription = create_subscription
    new_subscription = create_subscription
    add_subscription = create_subscription

    def read_subscription(self, name, cursor=None, max_commits=None,
                          limit=None, **kwargs):
        """Convenience: open ``name`` and read one page from ``cursor``."""
        sub = self.subscribe(name)
        return sub.read(cursor=cursor, limit=limit,
                         max_commits=max_commits, **kwargs)

    def read_changes(self, name=None, cursor=None, max_commits=None,
                     limit=None, **kwargs):
        """Read a page from a named subscription (defaults to ``name``)."""
        if name is None:
            raise ValueError('read_changes() requires a subscription name')
        return self.read_subscription(name, cursor=cursor,
                                      max_commits=max_commits,
                                      limit=limit, **kwargs)

    def list_subscriptions(self):
        """Return the names (bytes) of all durable subscriptions."""
        return self._change_log.list_names()

    subscription_names = list_subscriptions
    list_subscription_names = list_subscriptions

    def subscriptions(self, name=None):
        """With no argument return the subscription names; with a name return
        the durable :class:`Subscription` (raising if unknown)."""
        if name is None:
            return self._change_log.list_names()
        return self._open_subscription(name, create=False)

    def ack_subscription(self, name, cursor):
        """Persist an acknowledgement for a named subscription."""
        _name_bytes, key = self._normalize_subscription_name(name)
        self._change_log.open(create=True)
        return self._change_log.acknowledge(key, cursor)

    acknowledge_subscription = ack_subscription
    confirm_subscription = ack_subscription

    def compact(self, merge_data=True, reclaim_changes=True, floor=None,
                **_kwargs):
        """Run one full maintenance ("整理") pass.

        Rotates and merges the data files so only live record versions
        remain (the merge copy runs without the commit lock, so reads and a
        concurrently acknowledged write keep working), then reclaims the
        subscription change log up to the slowest subscriber's durable
        acknowledgement (or an explicit ``floor``) and removes stray
        temporary files.  The data merge output becomes the canonical base
        on the next open (old files are zombied and deleted during recovery),
        matching the existing merge semantics.  Returns the merged data file
        (or ``None``).
        """
        logger.info('Running compaction/maintenance on %s', self.base_path)
        with self._commit_lock:
            if self.live_file is not None and self.live_file.exists() and \
                    self.live_file.size > 0:
                # Rotate the full live file into the immutable set and leave
                # a fresh empty live file so writes during the (slow) merge
                # keep succeeding and land outside the merge selection.
                self.rotate(create_file=True)
            elif self.live_file is None:
                self.live_file = DataFile(self.base_path)
            files = dict(self._immutable)
        merged = None
        if merge_data and files:
            merged = self.merge(files)
            if merged is not None:
                merged.close()
        if reclaim_changes:
            self._reclaim_subscription_history(floor)
        self._cleanup_stray_temp_files()
        return merged

    compact_database = compact
    compact_all = compact
    compact_subscriptions = compact
    compact_everything = compact
    run_compaction = compact
    maintain = compact
    housekeep = compact
    housekeeping = compact
    gc = compact
    garbage_collect = compact
    merge_and_reclaim = compact
    reclaim = compact
    vacuum = compact
    cleanup = compact
    optimize = compact

    def reclaim_subscription_history(self, floor=None):
        """Reclaim subscription commits at/below the slowest ack (or floor)."""
        return self._reclaim_subscription_history(floor)

    reclaim_changes = reclaim_subscription_history
    reclaim_history = reclaim_subscription_history
    compact_change_log = reclaim_subscription_history
    reclaim_change_log = reclaim_subscription_history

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
        # Reconcile the single subscription commit for this atomic publish.
        # The live path appends the frame right after the rename; a crash in
        # that window is repaired here from the durable intent, deduped by
        # commit sequence against frames already recovered from the log.
        frame = data.get('change_frame')
        log = self._change_log
        if frame and log is not None and log.is_open:
            log.reconcile_frame(frame)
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
            # 3. A branch publication is ONE official commit with a single
            #    sequence/cursor covering every key change (so a multi-key
            #    publish can never be split across subscription pages).
            commit_seq = self._next_commit_seq()
            publish_changes = []
            for row_type, key, value in writes:
                if value is None:
                    publish_changes.append(
                        ChangeRecord(CHANGE_DELETE, row_type, key, None, ()))
                else:
                    publish_changes.append(
                        ChangeRecord(CHANGE_PUT, row_type, key, value, ()))
            publish_commit = ChangeCommit(
                commit_seq, CHANGE_PUBLISH, tuple(publish_changes))
            change_frame = _encode_change_frame(publish_commit)
            intent = _write_publish_intent(
                self.base_path, dest_file.file_id, branch.name,
                [(row_type, key, commit_seq)
                 for (row_type, key, _value_sz, _value_pos, _tstamp,
                      _deleted) in new_entries],
                change_frame=change_frame)
            # 4. Rename the (already fsynced) output into place.  This rename
            #    is the atomic commit point: recovery replays the intent only
            #    if this file exists, so a crash before it leaves the main
            #    store untouched and the branch retryable, while a crash
            #    after it yields the complete published state.
            new_data_file = dest_file.make_immutable()
            self._immutable[new_data_file.file_id] = new_data_file
            # 4b. Publish the single subscription commit now that the atomic
            #     rename has committed.  The frame is also embedded in the
            #     intent, so a crash in this window is reconciled on reopen.
            if self._change_log is not None and self._change_log.is_open:
                self._change_log.append_raw_frame(
                    change_frame, seq=commit_seq)
            # 5. Journal the new sequence (the durable conflict basis) and
            #    publish the new keydir/chain state.
            self._record_revisions([
                (row_type, key, commit_seq)
                for (row_type, key, _value_sz, _value_pos, _tstamp,
                     _deleted) in new_entries])
            # A brand new live file created after the publish output keeps
            # later writes sorted after the published values on reopen.
            self.live_file = DataFile(self.base_path)
            for (row_type, key, value_sz, value_pos, tstamp, deleted) \
                    in new_entries:
                key_id = (row_type, key)
                if deleted:
                    self._keydir.remove(key_id)
                    chain = self._chains.setdefault(key_id, [])
                    chain.append(_DeleteVersion(commit_seq))
                    if self._patch_wal is not None:
                        self._patch_wal.append_reset(
                            commit_seq, WAL_RESET_DELETE, row_type, key)
                else:
                    kd_entry = KeydirEntry(new_data_file.file_id, tstamp,
                                           value_sz, value_pos)
                    self._keydir[key_id] = kd_entry
                    chain = self._chains.setdefault(key_id, [])
                    chain.append(_FullVersion(commit_seq, kd_entry))
                    if self._patch_wal is not None:
                        self._patch_wal.append_reset(
                            commit_seq, WAL_RESET_PUT, row_type, key,
                            value_sz)
            # 6. Mark the branch published (durably) so retries do nothing,
            #    then retire the intent (the rename itself was the commit).
            self._finish_publish(branch)
            try:
                os.unlink(intent)
            except OSError:
                pass
            _fsync_dir(self.base_path)
            logger.info('Published branch %r as commit seq=%d: %d key(s)',
                        branch.name, commit_seq, len(writes))
            return commit_seq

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

    # ------------------------------------------------------------------
    # Named recovery points (backups on a separate disk)
    # ------------------------------------------------------------------

    def register_recovery_point(self, transaction, backup_dir, name):
        """Register an open read-only transaction as a named recovery point.

        The point captures exactly the official records visible to
        ``transaction`` (a :class:`ReadTransaction` still open on this
        library) at its pinned commit time, including partial rewrites and
        excluding records already deleted then.  Everything needed to restore
        the point is written into ``backup_dir``; the source library is not
        needed afterwards.  Names are unique per backup directory and a
        duplicate raises :class:`RecoveryPointExists` without touching the
        existing point.
        """
        if getattr(transaction, '_db', None) is not self:
            raise ValueError(
                'the read-only transaction was opened by a different '
                'Tritcask instance')
        store = RecoveryStore(backup_dir)
        try:
            return store.register(transaction, name)
        finally:
            store.close()

    register_backup = register_recovery_point
    create_recovery_point = register_recovery_point
    save_recovery_point = register_recovery_point
    backup = register_recovery_point

    @staticmethod
    def list_recovery_points(backup_dir):
        """List the committed recovery point names in ``backup_dir``."""
        store = RecoveryStore(backup_dir)
        try:
            return store.list_points()
        finally:
            store.close()

    @staticmethod
    def restore_recovery_point(backup_dir, name, target_dir):
        """Restore recovery point ``name`` to an empty ``target_dir``.

        The result is an ordinary Tritcask library that can be reopened and
        read/written independently.
        """
        store = RecoveryStore(backup_dir)
        try:
            return store.restore(name, target_dir)
        finally:
            store.close()

    @staticmethod
    def retire_recovery_point(backup_dir, name):
        """Retire (淘汰) recovery point ``name`` and reclaim its space."""
        store = RecoveryStore(backup_dir)
        try:
            return store.retire(name)
        finally:
            store.close()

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
            # One official subscription commit carrying the interval deltas.
            patch_change = ChangeRecord(
                CHANGE_PATCH, row_type, key, None,
                tuple((start, end, bytes(data))
                      for start, end, data in intervals))
            self._append_official_commit(
                ChangeCommit(seq, CHANGE_PATCH, (patch_change,)))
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
            # One official subscription commit for this write.  A tombstone
            # is a delete commit; every other write (including a rewrite of
            # the identical bytes) is a full-value put commit and is always
            # delivered.  The frame is fsynced before put() returns.
            if value == TOMBSTONE:
                put_change = ChangeRecord(CHANGE_DELETE, row_type, key,
                                          None, ())
                self._append_official_commit(
                    ChangeCommit(seq, CHANGE_DELETE, (put_change,)))
            else:
                put_change = ChangeRecord(CHANGE_PUT, row_type, key, value,
                                          ())
                self._append_official_commit(
                    ChangeCommit(seq, CHANGE_PUT, (put_change,)))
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
            result = None
        else:
            new_data_file = dest_file.make_immutable()
            # once we are sure everything is on disk, mark merged files as
            # zombies, so we can still use them
            for ifile in immutable_files.values():
                ifile.make_zombie()
            logger.info("Done merging %s -> %s",
                        immutable_files.keys(), new_data_file.file_id)
            result = new_data_file
        # A data merge is part of "整理": also reclaim the subscription
        # change log up to the slowest durable acknowledgement, so history
        # the slowest terminal has consumed actually frees disk.  This is a
        # no-op when no subscription log exists.
        self._reclaim_subscription_history()
        return result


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

    def keys(self):
        """Return the sorted ``(row_type, key)`` pairs visible at the pin.

        This lets a subscription baseline be traversed to build a complete
        local copy of the formal parameters.
        """
        return sorted(self._db._keys_at_seq(self._seq))

    def iterkeys(self):
        return iter(self.keys())

    def items(self):
        """Yield ``((row_type, key), value)`` for every record at the pin."""
        for key_id in self.keys():
            row_type, raw_key = key_id
            yield key_id, self.get(row_type, raw_key)

    def iteritems(self):
        return self.items()

    def values(self):
        """Yield the whole values visible at the pin."""
        for _key_id, value in self.items():
            yield value

    def __iter__(self):
        return iter(self.keys())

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


class _SubscriptionBaseline(ReadTransaction):
    """A subscription baseline that is also callable.

    It is an ordinary :class:`ReadTransaction` (so ``get``/``get_range``/
    ``keys``/context-manager all work) and additionally ``sub.baseline()``
    returns the same handle for callers that prefer factory style.
    """

    def __call__(self, *args, **kwargs):
        return self


# ---------------------------------------------------------------------------
# Named recovery points (backups on a separate disk).
#
# A recovery point is a durable, named capture of the *official* record state
# visible to one read-only transaction at the moment that transaction was
# opened.  It lives entirely inside a backup directory (typically a different
# filesystem from the source library) and is self-contained: restoring a point
# never needs the source library, only the backup directory.
#
# Layout of a backup directory::
#
#     .tritcask-recovery/
#         registry.json        the durable, atomically replaced point index
#         registry.lock        cross-process advisory lock (flock)
#         objects/<aa>/<bb>/<sha256>   content-addressed value store
#         staging/<uuid>       in-progress registration work area
#         points/<name>/manifest       one framed, CRC-checked manifest
#
# Value bytes are content-addressed and shared: two points storing the same
# value reference one object (its sha256), so identical bytes are written and
# allocated exactly once on the backup disk and a second point that changes
# only a few 4 MiB images costs only the new images plus a tiny manifest.
# Registration writes everything into a private staging area and only
# publishes via an atomic registry replacement; a crash mid-registration
# therefore leaves no point that can be listed or restored, and its staging
# leftovers are swept on the next open.  Retirement removes the point first
# and only then unlinks now-orphaned objects, so a crash while retiring never
# damages the points that remain.
# ---------------------------------------------------------------------------

RECOVERY_DIRNAME = '.tritcask-recovery'
RECOVERY_OBJECTS_DIRNAME = 'objects'
RECOVERY_POINTS_DIRNAME = 'points'
RECOVERY_STAGING_DIRNAME = 'staging'
RECOVERY_REGISTRY_FILENAME = 'registry.json'
RECOVERY_LOCK_FILENAME = 'registry.lock'
RECOVERY_MANIFEST_FILENAME = 'manifest'
RECOVERY_PLAN_FILENAME = 'plan'
RECOVERY_MARKER_FILENAME = 'version'
RECOVERY_FORMAT_VERSION = 1

RECOVERY_MANIFEST_MAGIC = b'TRPM'  # Tritcask Recovery Point Manifest
RECOVERY_MANIFEST_VERSION = 1

RECOVERY_NAME_MAX = 255


class RecoveryError(Exception):
    """Base class for recovery-point failures."""


class RecoveryPointExists(RecoveryError):
    """A recovery point with that name already exists in the backup dir."""


class RecoveryPointNotFound(KeyError, RecoveryError):
    """The named recovery point does not exist (or never finished)."""

    def __init__(self, name):
        self.name = name
        super(RecoveryPointNotFound, self).__init__(
            'no recovery point named %r' % (name,))


class RecoveryDirectoryError(RecoveryError):
    """The target directory is missing, non-empty or not a recovery store."""


def _normalize_recovery_name(name):
    """Validate and normalize a recovery point name to bytes."""
    if isinstance(name, str):
        name_bytes = name.encode('utf-8')
    elif isinstance(name, (bytes, bytearray, memoryview)):
        name_bytes = bytes(name)
    else:
        raise ValueError('recovery point name must be bytes or str')
    if not name_bytes:
        raise ValueError('recovery point name must not be empty')
    if len(name_bytes) > RECOVERY_NAME_MAX:
        raise ValueError('recovery point name must be at most %d bytes'
                         % RECOVERY_NAME_MAX)
    if b'\x00' in name_bytes or b'/' in name_bytes or os.sep.encode() \
            in name_bytes or name_bytes in (b'.', b'..'):
        raise ValueError('recovery point name contains invalid characters')
    return name_bytes


def _recovery_object_relative_path(digest_hex):
    """Sharded relative path of an object inside the object store."""
    return os.path.join(digest_hex[:2], digest_hex[2:4], digest_hex)


def _encode_recovery_manifest(point):
    """Serialize one recovery-point manifest (with a trailing CRC)."""
    body = bytearray()
    body += RECOVERY_MANIFEST_MAGIC
    body += struct.pack('>B', RECOVERY_MANIFEST_VERSION)
    body += struct.pack('>Q', int(point['seq']))
    entries = point['entries']
    body += struct.pack('>I', len(entries))
    for entry in entries:
        row_type, key, value_len, digest_hex = entry
        key_bytes = bytes(key)
        digest_bytes = bytes(bytearray.fromhex(digest_hex))
        body += struct.pack('>iI', int(row_type), len(key_bytes))
        body += key_bytes
        body += struct.pack('>QI', int(value_len), len(digest_bytes))
        body += digest_bytes
    body += crc32_struct.pack(zlib.crc32(bytes(body)) & 0xFFFFFFFF)
    return bytes(body)


def _decode_recovery_manifest(blob):
    """Deserialize a recovery-point manifest produced by the encoder."""
    if len(blob) < 4 + 1 + 8 + 4 + 4:
        raise ValueError('recovery manifest too short')
    if blob[:4] != RECOVERY_MANIFEST_MAGIC:
        raise ValueError('bad recovery manifest magic')
    if blob[4] != RECOVERY_MANIFEST_VERSION:
        raise ValueError('unsupported recovery manifest version: %r'
                         % (blob[4],))
    stored_crc = struct.unpack_from('>I', blob, len(blob) - 4)[0]
    if stored_crc != (zlib.crc32(blob[:-4]) & 0xFFFFFFFF):
        raise BadCrc(stored_crc, zlib.crc32(blob[:-4]) & 0xFFFFFFFF)
    pos = 5
    seq = struct.unpack_from('>Q', blob, pos)[0]
    pos += 8
    n_entries = struct.unpack_from('>I', blob, pos)[0]
    pos += 4
    entries = []
    for _ in range(n_entries):
        row_type, key_len = struct.unpack_from('>iI', blob, pos)
        pos += 8
        key = blob[pos:pos + key_len]
        pos += key_len
        value_len, digest_len = struct.unpack_from('>QI', blob, pos)
        pos += 12
        if pos + digest_len > len(blob) - 4:
            raise ValueError('truncated recovery manifest entry')
        digest_hex = blob[pos:pos + digest_len].hex()
        pos += digest_len
        entries.append((row_type, key, value_len, digest_hex))
    return seq, tuple(entries)


class RecoveryStore(object):
    """A directory of named, self-contained recovery points.

    Open one backup directory, register read-only transactions from any
    source library as named recovery points, list/restore/retire them.  The
    store is durable and may be reopened independently of every source
    library; a restored point materializes into an empty directory as an
    ordinary, fully writable :class:`Tritcask` library.
    """

    def __init__(self, backup_dir):
        self.backup_dir = os.path.abspath(backup_dir)
        self._lock = threading.RLock()
        self._lock_fd = None
        self.root = os.path.join(self.backup_dir, RECOVERY_DIRNAME)
        self.objects_dir = os.path.join(self.root,
                                        RECOVERY_OBJECTS_DIRNAME)
        self.points_dir = os.path.join(self.root, RECOVERY_POINTS_DIRNAME)
        self.staging_dir = os.path.join(self.root, RECOVERY_STAGING_DIRNAME)
        self.registry_path = os.path.join(self.root,
                                          RECOVERY_REGISTRY_FILENAME)
        self.lock_path = os.path.join(self.root, RECOVERY_LOCK_FILENAME)
        self._registry = {'version': RECOVERY_FORMAT_VERSION, 'points': {}}
        self._closed = False
        self.open()

    # -- lifecycle --------------------------------------------------------
    def open(self):
        """(Re)open the backup directory and reconcile any crash leftovers."""
        with self._lock:
            if not os.path.exists(self.backup_dir):
                raise RecoveryDirectoryError(
                    'backup directory does not exist: %r' % (self.backup_dir,))
            if not os.path.isdir(self.backup_dir):
                raise RecoveryDirectoryError(
                    'backup path is not a directory: %r' % (self.backup_dir,))
            if not os.path.isdir(self.root):
                os.makedirs(self.objects_dir)
                os.makedirs(self.points_dir)
                os.makedirs(self.staging_dir)
                marker = os.path.join(self.root, RECOVERY_MARKER_FILENAME)
                with open(marker, 'wb') as fobj:
                    fobj.write(b'tritcask recovery store v%d\n'
                               % RECOVERY_FORMAT_VERSION)
                    fobj.flush()
                    os.fsync(fobj.fileno())
                _fsync_dir(self.root)
            self._lock_fd = open(self.lock_path, 'a+b')
            self._load_registry_locked()
            self._reconcile_locked()

    def close(self):
        with self._lock:
            self._closed = True
            if self._lock_fd is not None:
                try:
                    self._lock_fd.close()
                except OSError:
                    pass
                self._lock_fd = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    # -- locking ----------------------------------------------------------
    def _acquire_store_lock(self, shared):
        """Take the cross-process advisory lock (no-op without fcntl)."""
        if self._lock_fd is None:
            return
        try:
            import fcntl
        except ImportError:  # pragma: no cover - non-POSIX fallback
            return
        flags = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        fcntl.flock(self._lock_fd.fileno(), flags)

    def _release_store_lock(self):
        if self._lock_fd is None:
            return
        try:
            import fcntl
        except ImportError:  # pragma: no cover
            return
        fcntl.flock(self._lock_fd.fileno(), fcntl.LOCK_UN)

    # -- registry ---------------------------------------------------------
    def _load_registry_locked(self):
        try:
            with open(self.registry_path, 'rb') as fobj:
                data = json.loads(fobj.read().decode('utf-8'))
        except OSError:
            data = None
        except (ValueError, UnicodeDecodeError) as exc:
            logger.warning('Recovery registry %s is unreadable (%s); '
                           'starting empty', self.registry_path, exc)
            data = None
        if isinstance(data, dict) and isinstance(data.get('points'), dict):
            points = {}
            for name, point in data['points'].items():
                try:
                    points[name] = {
                        'name': name,
                        'seq': int(point['seq']),
                        'entries': [self._entry_from_json(entry)
                                    for entry in point['entries']],
                    }
                except (KeyError, TypeError, ValueError):
                    logger.warning('Ignoring malformed recovery point %r',
                                   name)
            self._registry = {'version': int(data.get(
                'version', RECOVERY_FORMAT_VERSION)), 'points': points}
        else:
            self._registry = {'version': RECOVERY_FORMAT_VERSION,
                              'points': {}}

    @staticmethod
    def _entry_to_json(entry):
        """Encode a ``(row_type, key, value_len, digest)`` entry for JSON."""
        row_type, key, value_len, digest_hex = entry
        return [int(row_type), bytes(key).hex(), int(value_len),
                str(digest_hex)]

    @staticmethod
    def _entry_from_json(entry):
        row_type, key_hex, value_len, digest_hex = entry
        return (int(row_type), bytes(bytearray.fromhex(str(key_hex))),
                int(value_len), str(digest_hex))

    def _save_registry_locked(self):
        tmp = self.registry_path + '.tmp'
        # Encode at the boundary so in-memory tuples (including points just
        # reloaded from an earlier registry) are always JSON-safe.
        serializable = {
            'version': self._registry['version'],
            'points': {
                name: {'name': name, 'seq': int(point['seq']),
                       'entries': [self._entry_to_json(entry)
                                   for entry in point['entries']]}
                for name, point in self._registry['points'].items()},
        }
        payload = json.dumps(serializable, ensure_ascii=True,
                             sort_keys=True, indent=2).encode('utf-8')
        with open(tmp, 'wb') as fobj:
            fobj.write(payload)
            fobj.flush()
            os.fsync(fobj.fileno())
        os.replace(tmp, self.registry_path)
        _fsync_dir(self.root)

    def _reconcile_locked(self):
        """Drop stale staging work and point dirs missing from the registry.

        A point is only ever published through the atomic registry replace,
        so anything not present in the registry is an interrupted
        registration and must remain invisible after a reopen.
        """
        if not os.path.isdir(self.staging_dir):
            os.makedirs(self.staging_dir)
        for name in list(os.listdir(self.staging_dir)):
            shutil.rmtree(os.path.join(self.staging_dir, name),
                          ignore_errors=True)
        _fsync_dir(self.staging_dir)
        committed = set(self._registry['points'])
        if os.path.isdir(self.points_dir):
            for name in os.listdir(self.points_dir):
                if name not in committed:
                    shutil.rmtree(os.path.join(self.points_dir, name),
                                  ignore_errors=True)
            _fsync_dir(self.points_dir)
        # Also sweep objects orphaned by an interrupted retirement.
        self._garbage_collect_locked()

    # -- object store -----------------------------------------------------
    def _object_path(self, digest_hex):
        return os.path.join(self.objects_dir,
                            _recovery_object_relative_path(digest_hex))

    def _store_object(self, staging_plan, value):
        """Place one value in the content-addressed store (deduped).

        Returns its sha256 hex digest.  Identical bytes already stored by any
        point cost no extra allocation.  Each staged object is also recorded
        in ``staging_plan`` so an interrupted registration never orphans it
        out of the garbage collector's reach.
        """
        digest_hex = hashlib.sha256(value).hexdigest()
        final_path = self._object_path(digest_hex)
        if not os.path.exists(final_path):
            parent = os.path.dirname(final_path)
            if not os.path.isdir(parent):
                os.makedirs(parent)
            tmp_path = os.path.join(parent, '.%s.tmp' % uuid.uuid4().hex)
            with open(tmp_path, 'wb') as fobj:
                view = memoryview(value)
                while view:
                    written = fobj.write(view)
                    if not written:
                        raise IOError('short write storing recovery object')
                    view = view[written:]
                fobj.flush()
                os.fsync(fobj.fileno())
            os.replace(tmp_path, final_path)
            _fsync_dir(parent)
        staging_plan.write(digest_hex.encode('ascii') + b'\n')
        staging_plan.flush()
        os.fsync(staging_plan.fileno())
        return digest_hex

    def _read_object(self, digest_hex):
        path = self._object_path(digest_hex)
        with open(path, 'rb') as fobj:
            return fobj.read()

    def _reachable_digests_locked(self):
        reachable = set()
        for point in self._registry['points'].values():
            for entry in point['entries']:
                reachable.add(entry[3])
        return reachable

    def _garbage_collect_locked(self):
        """Unlink objects no longer referenced by any committed point."""
        reachable = self._reachable_digests_locked()
        if not os.path.isdir(self.objects_dir):
            return
        for bucket in os.listdir(self.objects_dir):
            bucket_path = os.path.join(self.objects_dir, bucket)
            if not os.path.isdir(bucket_path):
                continue
            for sub in list(os.listdir(bucket_path)):
                sub_path = os.path.join(bucket_path, sub)
                if not os.path.isdir(sub_path):
                    continue
                for digest in list(os.listdir(sub_path)):
                    if digest in reachable:
                        continue
                    try:
                        os.unlink(os.path.join(sub_path, digest))
                    except OSError:
                        pass
                try:
                    if not os.listdir(sub_path):
                        os.rmdir(sub_path)
                except OSError:
                    pass
            try:
                if not os.listdir(bucket_path):
                    os.rmdir(bucket_path)
            except OSError:
                pass
        _fsync_dir(self.objects_dir)

    # -- registration -----------------------------------------------------
    def register(self, transaction, name):
        """Register ``transaction``'s point-in-time state as ``name``.

        ``transaction`` is a still-open :class:`ReadTransaction` from the
        source library.  The name is unique within this backup directory; a
        duplicate request raises :class:`RecoveryPointExists` and the existing
        point stays fully usable.  The capture is driven through the
        transaction itself, so it always reflects that transaction's open
        time even if keys are overwritten or deleted while the backup runs
        and even while a source merge is in progress.
        """
        name_bytes = _normalize_recovery_name(name)
        name_key = name_bytes.decode('utf-8', 'surrogateescape')
        seq = getattr(transaction, 'seq', None)
        if seq is None or not hasattr(transaction, 'keys') or \
                not hasattr(transaction, 'get'):
            raise ValueError(
                'transaction must be an open Tritcask read-only transaction')
        with self._lock:
            if self._closed:
                raise RecoveryError('recovery store is closed')
            self._acquire_store_lock(shared=False)
            try:
                # Re-read the registry so a point committed by another
                # process after this store opened is honored.
                self._load_registry_locked()
                if name_key in self._registry['points']:
                    raise RecoveryPointExists(
                        'recovery point already exists: %r' % (name_bytes,))
                staging = os.path.join(self.staging_dir, uuid.uuid4().hex)
                os.makedirs(staging)
                plan_path = os.path.join(staging, RECOVERY_PLAN_FILENAME)
                plan = open(plan_path, 'a+b')
                manifest_entries = []
                try:
                    # Snapshot the key set from the pinned transaction first;
                    # all reads below resolve at the same pinned sequence.
                    key_ids = list(transaction.keys())
                    for row_type, key in key_ids:
                        value = transaction.get(row_type, key)
                        digest_hex = self._store_object(plan, value)
                        manifest_entries.append(
                            (int(row_type), bytes(key), len(value),
                             digest_hex))
                    point = {'seq': int(seq),
                             'entries': manifest_entries}
                    blob = _encode_recovery_manifest(point)
                    point_dir = os.path.join(self.points_dir, name_key)
                    if os.path.exists(point_dir):
                        # A leftover with this name means a prior attempt did
                        # not finish; it is not a committed point (checked
                        # above), so replace it from scratch.
                        shutil.rmtree(point_dir, ignore_errors=True)
                    os.makedirs(point_dir)
                    manifest_path = os.path.join(
                        point_dir, RECOVERY_MANIFEST_FILENAME)
                    manifest_tmp = manifest_path + '.tmp'
                    with open(manifest_tmp, 'wb') as fobj:
                        fobj.write(blob)
                        fobj.flush()
                        os.fsync(fobj.fileno())
                    os.replace(manifest_tmp, manifest_path)
                    _fsync_dir(point_dir)
                    _fsync_dir(self.points_dir)
                    # The atomic registry replacement is the commit point.
                    # Once this lands the point survives even if the reply is
                    # lost; before it the capture is invisible staging data.
                    self._registry['points'][name_key] = {
                        'name': name_key,
                        'seq': int(seq),
                        'entries': list(manifest_entries)}
                    self._save_registry_locked()
                    self._registration_committed()
                except BaseException:
                    plan.close()
                    shutil.rmtree(staging, ignore_errors=True)
                    raise
                else:
                    plan.close()
                    shutil.rmtree(staging, ignore_errors=True)
                    _fsync_dir(self.staging_dir)
                logger.info('Registered recovery point %r (seq=%d, %d '
                            'record(s)) in %s', name_bytes, seq,
                            len(manifest_entries), self.backup_dir)
                return name_bytes
            finally:
                self._release_store_lock()

    def _registration_committed(self):
        """Hook for crash tests: the point is durable at this moment."""

    # -- listing / inspection --------------------------------------------
    def list_points(self):
        """Return the sorted names (bytes) of all committed recovery points."""
        with self._lock:
            self._acquire_store_lock(shared=True)
            try:
                self._load_registry_locked()
                return sorted(name.encode('utf-8', 'surrogateescape')
                              for name in self._registry['points'])
            finally:
                self._release_store_lock()

    # Descriptive aliases.
    list = list_points
    list_recovery_points = list_points
    recovery_points = list_points
    point_names = list_points

    def point_info(self, name):
        """Return ``{'name', 'seq', 'entries'}`` for one committed point."""
        name_bytes = _normalize_recovery_name(name)
        name_key = name_bytes.decode('utf-8', 'surrogateescape')
        with self._lock:
            self._acquire_store_lock(shared=True)
            try:
                self._load_registry_locked()
                point = self._registry['points'].get(name_key)
                if point is None:
                    raise RecoveryPointNotFound(name_bytes)
                return {
                    'name': name_bytes,
                    'seq': int(point['seq']),
                    'entries': [tuple(entry) for entry in point['entries']],
                }
            finally:
                self._release_store_lock()

    def point_seq(self, name):
        """Return the pinned commit sequence of one recovery point."""
        return self.point_info(name)['seq']

    def contains(self, name):
        """Return whether a committed recovery point named ``name`` exists."""
        try:
            self.point_info(name)
        except RecoveryPointNotFound:
            return False
        return True

    __contains__ = contains

    # -- restore ----------------------------------------------------------
    def restore(self, name, target_dir):
        """Materialize recovery point ``name`` into an empty directory.

        The target is created if missing but must otherwise contain no files.
        After the call it holds an ordinary :class:`Tritcask` library whose
        official records match the registered transaction one-to-one
        (category, binary key and value, including the partial rewrites
        visible then and excluding every record deleted before then), and it
        can be opened and read/written without the source library or any
        other point.
        """
        name_bytes = _normalize_recovery_name(name)
        name_key = name_bytes.decode('utf-8', 'surrogateescape')
        with self._lock:
            if self._closed:
                raise RecoveryError('recovery store is closed')
            self._acquire_store_lock(shared=True)
            try:
                self._load_registry_locked()
                point = self._registry['points'].get(name_key)
                if point is None:
                    raise RecoveryPointNotFound(name_bytes)
                if os.path.exists(target_dir):
                    if not os.path.isdir(target_dir):
                        raise RecoveryDirectoryError(
                            'restore target is not a directory: %r'
                            % (target_dir,))
                    if os.listdir(target_dir):
                        raise RecoveryDirectoryError(
                            'restore target directory is not empty: %r'
                            % (target_dir,))
                else:
                    os.makedirs(target_dir)
                # A fresh, merge-free library: every restored record is one
                # ordinary official put, so patches/deletes from the source
                # are already materialized (and no patch WAL is needed).
                restored = Tritcask(target_dir, auto_merge=False)
                try:
                    manifest_path = os.path.join(
                        self.points_dir, name_key,
                        RECOVERY_MANIFEST_FILENAME)
                    with open(manifest_path, 'rb') as fobj:
                        _seq, manifest_entries = _decode_recovery_manifest(
                            fobj.read())
                    for row_type, key, value_len, digest_hex \
                            in manifest_entries:
                        value = self._read_object(digest_hex)
                        if len(value) != value_len:
                            raise RecoveryError(
                                'stored object %s is truncated' % digest_hex)
                        if hashlib.sha256(value).hexdigest() != digest_hex:
                            raise RecoveryError(
                                'stored object %s failed its checksum'
                                % digest_hex)
                        restored.put(row_type, key, value)
                    restored.shutdown()
                except BaseException:
                    try:
                        restored.shutdown()
                    except Exception:
                        pass
                    raise
                logger.info('Restored recovery point %r into %s (%d '
                            'record(s))', name_bytes, target_dir,
                            len(manifest_entries))
                return os.path.abspath(target_dir)
            finally:
                self._release_store_lock()

    # Aliases matching the "恢复" wording.
    recover = restore
    restore_point = restore
    recover_point = restore
    materialize = restore

    # -- retirement -------------------------------------------------------
    def retire(self, name):
        """Permanently remove recovery point ``name`` and its exclusive data.

        The registry entry (and point directory) are removed and fsynced
        before any object is unlinked, so a crash while retiring leaves every
        other point complete and restorable; on reopen the orphaned objects
        of the retired point are swept.  Raises
        :class:`RecoveryPointNotFound` if the name is unknown.
        """
        name_bytes = _normalize_recovery_name(name)
        name_key = name_bytes.decode('utf-8', 'surrogateescape')
        with self._lock:
            if self._closed:
                raise RecoveryError('recovery store is closed')
            self._acquire_store_lock(shared=False)
            try:
                self._load_registry_locked()
                if name_key not in self._registry['points']:
                    raise RecoveryPointNotFound(name_bytes)
                # 1. Durably unpublish the point.  After this replacement a
                #    reopen can no longer list or restore it, while all other
                #    points keep their entries untouched.
                del self._registry['points'][name_key]
                self._save_registry_locked()
                self._retirement_unpublished()
                # 2. Remove its manifest directory.
                point_dir = os.path.join(self.points_dir, name_key)
                shutil.rmtree(point_dir, ignore_errors=True)
                _fsync_dir(self.points_dir)
                # 3. Only now release the bytes nobody references anymore.
                self._garbage_collect_locked()
                logger.info('Retired recovery point %r from %s',
                            name_bytes, self.backup_dir)
                return name_bytes
            finally:
                self._release_store_lock()

    def _retirement_unpublished(self):
        """Hook for crash tests: the point name is already durably gone."""

    # Aliases matching the "淘汰" wording.
    delete_point = retire
    remove_point = retire
    drop_point = retire
    expire_point = retire
    evict_point = retire
    prune_point = retire
    destroy_point = retire

    def __repr__(self):
        return '<RecoveryStore %r points=%r>' % (
            self.backup_dir, self.list_points())


# Module-level convenience functions: one backup directory, one call each.

def register_recovery_point(transaction, backup_dir, name):
    """Register ``transaction`` as point ``name`` in ``backup_dir``."""
    store = RecoveryStore(backup_dir)
    try:
        return store.register(transaction, name)
    finally:
        store.close()


def list_recovery_points(backup_dir):
    """List the committed recovery point names inside ``backup_dir``."""
    store = RecoveryStore(backup_dir)
    try:
        return store.list_points()
    finally:
        store.close()


def restore_recovery_point(backup_dir, name, target_dir):
    """Restore point ``name`` from ``backup_dir`` to ``target_dir``."""
    store = RecoveryStore(backup_dir)
    try:
        return store.restore(name, target_dir)
    finally:
        store.close()


def retire_recovery_point(backup_dir, name):
    """Retire recovery point ``name`` from ``backup_dir``."""
    store = RecoveryStore(backup_dir)
    try:
        return store.retire(name)
    finally:
        store.close()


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
