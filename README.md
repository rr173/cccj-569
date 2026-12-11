# Tritcask

You can never have enough key value stores that are:
* 100% python
* based on [bitcask](https://github.com/basho/bitcask)
* very fast (3x to 100x vs SQLite)
* crash friendly
* tested on millions of desktops for the Ubuntu One file sync client

## Sample usage

Create a database

```
import tritcask
db = tritcask.Tritcask("/tmp/tcask")
```

Put and get and kill some database

```
>>> db.put(0, "hello", "data")
>>> db.keys()
[(0, 'hello')]
>>> db.get(0, "hello")
'data'
>>> db.delete(0, 'hello')
>>> db.keys()
[]
```

And it's fast:
```
In [1]: time for i in xrange(10000): db.put(0, str(i), str(i))
CPU times: user 124 ms, sys: 52 ms, total: 176 ms
Wall time: 175 ms

```

## In-value range reads and atomic partial rewrites

Besides whole-value `get`/`put`/`delete`, a value can be read and patched at
byte intervals. Intervals are zero-based, half-open `[start, end)` positions
and every replacement has exactly the same length as the interval it replaces,
so the length of a record never changes.

```
import tritcask

db = tritcask.Tritcask("/tmp/tcask")
db.put(0, b"calibration-mirror", huge_128MiB_bytes)

# Read just one interval (end-exclusive):
ONE_MIB = 1 << 20
db.get_range(0, b"calibration-mirror", 1_000_003, 1_000_003 + ONE_MIB)
# ...or offset-plus-length:
db.read_range(0, b"calibration-mirror", offset=1_000_003, length=ONE_MIB)

# Atomically replace a set of disjoint, non-empty intervals in one commit.
# Each interval is (start, end, new_bytes); (start, new_bytes),
# {start: new_bytes}, {(start, end): new_bytes} and dict specs are accepted.
db.patch(0, b"calibration-mirror", [
    (1_000_003, 1_000_003 + ONE_MIB, new_zone_a),
    (133_120_559, 133_120_559 + ONE_MIB, new_zone_b),
])
```

A patch is validated as a whole against the record that exists at its commit
point: a missing record, an empty request, overlapping intervals or an
out-of-bounds interval raise `RecordNotFound` (a `KeyError`) or
`InvalidPatch` (a `ValueError`) and nothing is written. Successful patches are
serialized by a single commit lock with a monotonic order; concurrent patches
on the same record therefore apply in one consistent order, disjoint intervals
all survive and overlapping bytes resolve to the later commit.

Patches are appended as framed, CRC-checked, fsynced records to a small
write-ahead log (`patches.wal`) as an overlay on the unchanged data files --
a two-times-1 MiB edit on a 128 MiB image allocates only about 2 MiB of WAL
space instead of a second 128 MiB data file. A torn final WAL frame is
discarded (and the tail truncated) when the database is reopened, while a
fully committed patch is always replayed; interrupted merge outputs (temporary
files) are ignored and the previous data files remain usable.

### Read-only transactions / snapshots

`read_transaction()` (also available as `transaction()` / `snapshot()`) pins
the complete record state at opening time. Both `get` and `get_range` on the
transaction keep seeing that point-in-time content even after later patches,
deletes, full puts or a merge, including ranges read for the first time after
the merge finishes:

```
txn_old = db.read_transaction()   # sees the original mirror
db.patch(..., [...])             # a new commit
txn_new = db.read_transaction()   # sees the patched mirror

txn_old.get_range(0, key, start, end)  # original bytes, forever
txn_new.get(0, key)                      # revised full image
```

The transactions are lightweight (they hold no file locks) and are context
managers. All existing whole-value `get`/`put`/`delete`, merge and hint
behavior continues to work alongside the new operations, and databases created
by older versions (no `patches.wal`) open and operate normally; the WAL is
created lazily by the first patch.

