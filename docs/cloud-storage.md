# Cloud copy and cleanup: design decisions

The README covers commands and recovery. This note explains the constraints behind
cloud deduplication and cleanup.
For guidance on evolving these mechanisms, see
[Architecture direction for backup metadata](architecture-direction.md).

## Preserve references to a completed owner

If B links to A, restore reads A's disk archive and the objects it names. The
original encryption settings must still decode those bytes. Copy therefore skips
a completed A even with `--no-resume`. An unfinished backup can still complete
its scopes in separate runs.

## Publish parts of an unfinished external copy

With a positive copy deduplication window, the copier uploads destination disk
archives before transferring payload objects. It keeps a temporary reverse index
from each destination key to the parts that need it. A shared key counts once per
part. After all files are accounted for and all required keys are confirmed, the
copier appends a completion record to a batch under
`copy_context/parts/<generation>/`. Only durable batches count for discovery.

The pending manifest keeps the original source for resume. Its
`meta.copy.cloud_part_journal` identifies the generation, destination and encryption
used for linked reads. A retry pins committed parts to that representation and
checks their destination objects before writing. Linked restore decrypts only the
requested parts because other members of the same archive may be incomplete.
Once both scopes complete, the normal full manifest supersedes the part journal.

## Separate source identity from stored representation

Copy can skip transferring a part if the destination already has the same source
objects in a form that restore can read. To discover a new owner, copy uses the same
`copy.deduplication_age_limit` as the files scope. Zero disables discovery. A positive
window includes completed copies, surviving parts of partially deleted copies
and parts published by unfinished copies. Copy checks both the light and full
manifests because a failed deletion can leave stale full metadata. Reuse requires
an explicitly completed cloud scope or a durable record for the specific part.
The window starts at the physical owner’s original start time. A newer reference
does not extend it. A freeze or a mutation can change part
metadata while leaving those objects unchanged. A fingerprint identifies the original
object references, including their storage namespace: equal suffixes in different
buckets or prefixes are not equal sources. Each file contributes the SHA-256 of its name and ordered
object references to a sum modulo 2^256. Files can appear in any order. A repeated
filename (including an empty TAR member) or inline data makes the part ineligible
for fingerprint reuse.
Persisting fingerprints prevents destination
rewrites from replacing source identity. They are not content hashes or authentication.

Equal source data can require different ciphertext. Restore uses one configured key,
so reusing cloud parts requires complete matching encryption descriptors.
For local parts, copy accepts a missing key identifier. After a key rotation,
a legacy part may require the old key at restore. Set `copy.deduplication_start_time`
after the rotation to exclude older local owners. [Copy settings](../README.md#copying-backups-to-another-storage)

## Restore a part under its requested name

A backup can request a renamed part whose files still have the old name.
Restore progress uses the requested part identity to keep mutation-renamed parts'
states separate. File access and retention use the stored identity and owner to find
and protect the actual files.

## Reclaim unused parts of a copied cloud backup

Suppose A contains partitions 1 and 2, and delta B still links to partition 1.
When A leaves the retention window, explicit external cleanup can release objects
used only by partition 2. It checks all of A's disk archives because parts on
different disks can share a key. It preserves unidentified entries and their objects.

Cleanup records the exact keys in `copy_context/pending-prune.jsonl.gz`, then
publishes the trimmed archives before deleting those keys. For completed owners, encrypted restore
reads every object named by a selected archive, including entries for other parts.
If cleanup stops between archive uploads or during object deletion, the next
explicit cleanup reads the journal and checks surviving references again.

Copy records planned destination keys before transfer. If A uploads X, stops, then
retries and links to B's object Y, A's manifest still identifies X and its original
destination. After the last cloud reference to A is gone, explicit cleanup uses
A's disk archives and recorded attempts to reclaim its objects. B still owns Y.
Cleanup uses the same compressed transfer records as the files scope. It keeps one
merged manifest per destination under `copy_context/cleanup/`. A small location
list records each destination prefix so deletion can validate every key before use.

Cleanup validates the batch before deletion and retains metadata needed to retry
after a storage failure. Recorded destinations must pass the configured endpoint
checks. Metadata writers must be trusted because those records identify keys
that cleanup can delete. Copy and cleanup on different hosts need matching
ZooKeeper locks or external serialization to prevent new references during deletion.

## Validate restore preparation before writes

Restore uses the source prefix for staging in a different bucket. In the source
bucket it appends `_decrypted`. When the default is unique within the restore,
cleanup clears that directory directly, including plaintext from an earlier attempt.

If multiple owner/disk pairs share a default on the same storage, or the operator
sets a staging path, each pair uses a stable subdirectory. Equal relative object
keys can then coexist. Cleanup leaves other files under the shared root alone.
Before cleanup or writes, restore checks every root against all selected encrypted
sources and rejects overlapping final staging directories. Serialize restores that
use overlapping staging directories.

In-place restore would leave live tables using backup-owned objects. Later cleanup
could delete those objects, so copied cloud data requires ordinary restore.

## Report evidence rather than assume success or failure

When deletion retains shared parts, the retention log identifies the dependent backups.

A failed command does not prove publication failed. The manifest write can succeed
before its response or a later journal write fails. Reports therefore distinguish
acknowledged publication from uncertainty. The full manifest is authoritative because
a later light-metadata write can fail.

Deletion acknowledgments do not prove keys existed, and failed requests can have
partial effects. Logs distinguish plans, acknowledged deletions, and completed operations
without claiming reclaimed bytes. Resume counts differ from reuse counts because
confirming an earlier transfer differs from avoiding one. Staging cleanup failures
use ERROR because decrypted data can remain after restore fails.

## Bound metadata reads during copy

Copy overlaps a bounded number of candidate reads and processes results in order.
This limits the number of full manifests in memory and keeps owner selection
independent of network timing.
