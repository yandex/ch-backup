# Architecture direction for backup metadata

Use this note when choosing between changes of similar cost and risk. Keep each
change useful on its own. The current [cloud copy design](cloud-storage.md)
can reuse completed parts within the existing repository format. A shared part
pool and a write-ahead log (WAL) are possible next steps, independent of each
other. Neither is required to ship part reuse.

## Let parts outlive the operation that copied them

Suppose copy A publishes P2 but fails while transferring P1. Copy B can reuse
P2 and supply its own P1. Deleting A must preserve everything B needs to read
P2. Even if A's disk archive describes both parts, restoring B must work without
reading A's missing P1 objects.

Today B links to A, and A survives as `partially_deleted`. In a shared pool,
B would reference the stored P2 directly. A's manifest could then disappear
without changing how B reads P2.

When touching this path, keep three decisions separate.

- **Publication.** Which parts have durable evidence that all required objects
  arrived? A disk archive alone describes planned work. Keep the rules for
  interpreting manifests and completion records together so callers can ask
  for published parts without reconstructing the copy's history.
- **Reuse.** Does a published part match the source, encryption requirements
  and deduplication window? Keep the lookup independent of how restore locates
  the bytes. A future pool index could replace the scan of backup manifests
  without changing restore.
- **Reclamation.** Which objects are safe to delete? Expiry of the reuse window
  leaves existing references valid. Account for objects shared by several parts
  and coordinate deletion with operations that can create new references.

## Separate operation progress from published state

Today the transfer journal helps resume a copy, while a durable part record
lets another backup use the result. A completed manifest supersedes those part
records. Preserve that distinction when adding recovery information.

For example, after a crash between uploading an object and recording success,
a retry may need to verify the upload. Another copy can only reuse the part
once publication is durable. Restore should be able to resolve that part
without replaying individual transfers.

If several operations need the same recovery mechanism, move toward a metadata
WAL and periodic snapshots. Record intent before an external effect and make
replay safe after an uncertain outcome. A snapshot should capture enough state
at a known log position to recover from the remaining entries alone.

## Questions for review

- Could a pool reference replace the owner name without changing the caller?
- After an interruption, what can a retry resume and what can another backup
  safely reuse?
- If we discard old operation records, can we still restore every referenced
  part and finish pending cleanup?
