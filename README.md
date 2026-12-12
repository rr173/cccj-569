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

### Named recovery points (backups on a separate disk)

A still-open read-only transaction can be registered as a *named recovery
point* inside a backup directory (for example a spare disk mounted on a
different filesystem). The point captures exactly the official records visible
to that transaction at its open time — category, binary key and value, with
the partial rewrites visible then already materialized and without any record
that had been deleted. A backup is self-contained: restoring a point needs
only the backup directory, never the source library, and produces an ordinary
Tritcask library that can be reopened and read/written.

```
import tritcask

backup_dir = "/mnt/spare/calibration"

txn_before = db.read_transaction()
db.register_recovery_point(txn_before, backup_dir, b"before-maintenance")
# ... maintenance work, including merges, patches and deletes ...
txn_after = db.read_transaction()
db.register_recovery_point(txn_after, backup_dir, b"after-maintenance")

tritcask.list_recovery_points(backup_dir)   # [b'after-maintenance', b'before-maintenance']

# Names are unique per backup directory: a duplicate raises
# RecoveryPointExists and the existing point stays fully usable.
try:
    db.register_recovery_point(txn_after, backup_dir, b"before-maintenance")
except tritcask.RecoveryPointExists:
    pass

# Restore into an empty directory; the result is a normal read/write library.
tritcask.restore_recovery_point(backup_dir, b"before-maintenance", "/tmp/restore")
restored = tritcask.Tritcask("/tmp/restore")

# Retire an expired point and reclaim the space it exclusively used.
tritcask.retire_recovery_point(backup_dir, b"before-maintenance")
```

The same operations are available on a `tritcask.RecoveryStore(backup_dir)`
handle (`register`, `list_points`, `restore`, `retire`, plus aliases such as
`recover`/`evict_point`). Each transaction is pinned at its own commit
sequence, so two transactions opened at different times register two distinct
points even if a key is overwritten or deleted while a backup is running, and
even while a source merge is in progress; writes to the source are not blocked
by an ongoing backup.

Value bytes are stored content-addressed and shared between points (the same
bytes occupy one object on the backup disk), so a second point that replaces
only 4 of 16 four-MiB values adds just the four new images plus small
manifests: on the reference workload the two points together allocate at most
~80 MiB, and after retiring the first point at most ~64 MiB remain.
Registration is staged and only published by an atomic registry replacement,
so a crash mid-registration leaves no listable/restorable point (its partial
files are swept on the next open), while a point that finished committing but
whose reply was lost is fully available. Retirement unpublishes the name
before deleting any bytes, so a crash while retiring leaves every remaining
point complete and restorable. Recovery points cover official records only.

### Durable trial branches

A read-only transaction can spawn a named, durable trial branch whose baseline
is exactly the transaction's point in time. Two (or more) candidate parameter
sets can therefore be tried side by side without touching the main store:

```
txn = db.read_transaction()          # one baseline
trial_a = txn.create_branch(b"trial-a")
trial_b = db.create_branch(b"trial-b", snapshot=txn)  # same baseline
# or: txn.create_branch(b"trial-b")

trial_a.put(0, b"zone-gain", new_a)  # add / overwrite
trial_b.delete(0, b"old-key")        # delete
trial_b.savepoint(b"before-gain")    # named savepoint
trial_b.put(0, b"zone-gain", alt)
trial_b.rollback(b"before-gain")     # later savepoints become invalid
```

A branch sees only its own writes layered over the baseline; later main-store
writes and other branches are invisible to it and never affected by it. Branch
edits are persisted per operation (CRC-framed, fsynced log records plus a
branch-local value file), so branches survive a reopen, can be listed
(`db.list_branches()` / `db.branch(name)`), read and edited again. Unpublished
branches remain readable after a merge and after the library is reopened: the
data files their baseline references are hard-linked into the branch
directory, which keeps the bytes alive at no extra allocated space.

`branch.publish()` applies the branch's un-reverted changes to the main store
in one atomic step. It is rejected as a whole (raising `PublishConflict`,
leaving the branch intact) if any key the branch wrote was changed on the main
store after the baseline -- even if it was later restored to the same value.
Changes confined to other keys, or to other branches' keys, do not block a
publish and are never overwritten. A published branch is closed to further
edits, and re-publishing it raises `BranchClosed` instead of applying twice.
Publication writes the new values into a fresh immutable data file which is
fsynced and renamed into place, so a crash mid-publish leaves either the
complete old state or the complete new state, never a half-applied set, and
the branch remains retryable.

### Named official-change subscriptions

An inspection terminal keeps a local replica of the official parameters.
To stay in sync across disconnects it subscribes to the *official* commit
stream with a durable name:

```python
import tritcask

db = tritcask.Tritcask("/tmp/tcask", auto_merge=False)
db.put(0, b"calibration-mirror", image_4MiB)

sub = db.subscribe(b"inspection-terminal")   # create-or-open by name
baseline = sub.baseline                      # traversable ReadTransaction
start = sub.start_cursor                     # == baseline.seq
image = baseline.get(0, b"calibration-mirror")
for row_type, key in baseline.keys():        # traverse the whole baseline
    local_copy[(row_type, key)] = baseline.get(row_type, key)
baseline.close()
```

The baseline is a normal pinned read-only transaction (`get`, `get_range`,
`keys`, `items`, context manager); the starting cursor is exactly its commit
sequence.  Even if the workstation writes while the baseline is being read,
reading from that cursor joins the commits strictly after the baseline with
no gap and no overlap.

Each read returns an ordered page of whole commits and the cursor for the
next read:

```python
page = sub.read(start, max_commits=16)       # cursor-first form
for commit in page:                          # Commit objects, in commit order
    for change in commit.changes:            # one or more key changes
        if change.kind == tritcask.CHANGE_PUT:      # 'put'
            replica[(change.row_type, change.key)] = change.value
        elif change.kind == tritcask.CHANGE_DELETE: # 'delete'
            replica.pop((change.row_type, change.key), None)
        elif change.kind == tritcask.CHANGE_PATCH:  # 'patch'
            buf = bytearray(replica[(change.row_type, change.key)])
            for start, end, data in change.intervals:
                buf[start:end] = data
            replica[(change.row_type, change.key)] = bytes(buf)
if page:
    sub.ack(page.next_cursor)                # durable per-name progress
    cursor = page.next_cursor
```

`page.commits` (also `page.changes`/`page.entries`) is a tuple of
`ChangeCommit`; each commit has `.seq`/`.cursor` and `.changes`, and the page
has `.next_cursor` (also `.cursor`/`.next`) and `.has_more`.  The limit
counts **commits**, never key changes: one atomic multi-key branch
publication is a single `publish` commit whose `changes` list holds every
put/delete together and is never split across pages.  Ordinary `put`,
`patch` and `delete` are each one commit, and a write that stores the same
bytes as the current value is still delivered.  Unpublished trial branches,
rejected publications and compaction/merge activity produce no commits.
Every delivered put carries its full value and every patch carries its
interval deltas, so the replica can be rebuilt from the baseline plus the
commits without querying the current store.

Acknowledgement is durable and monotonic per subscription name:

```python
sub.ack(page.next_cursor)     # also accepts a page object or its cursor
sub.ack(older_cursor)         # duplicate/older ack never moves progress back
db.shutdown()

db = tritcask.Tritcask("/tmp/tcask", auto_merge=False)
sub = db.subscribe(b"inspection-terminal")
sub.ack_cursor                # last confirmed cursor, persisted in changes/state.json
page = sub.read()             # resumes from the last ack
```

Two named subscriptions acknowledge independently at different speeds.
History is reclaimed by `db.compact()` (which rotates/merges the data files
and rewrites `changes/changelog.log`) and automatically at the end of
`db.merge(...)`: commits at or below the **slowest** subscription's ack are
removed, so a fast subscriber confirming everything never frees history a
slow subscriber still needs.  A cursor older than the durable reclaim
watermark raises `tritcask.CursorExpired` (aliases `HistoryReclaimed`,
`ChangeHistoryExpired`, ...) instead of silently jumping to a newer
position; the caller re-baselines or resumes from its own ack.

The change log is a CRC-framed, fsynced append log with torn-tail recovery
and atomic prefix rewrites, so a process killed mid-commit never delivers a
partial commit and acknowledged commits are never lost; a crash mid-compaction
leaves ack state intact and stale temporary files are removed on reopen.
