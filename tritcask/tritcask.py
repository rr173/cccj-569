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
