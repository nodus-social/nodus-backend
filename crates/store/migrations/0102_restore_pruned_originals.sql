-- Restore local originals that the retired age-based prune marked as removed.
--
-- The hourly prune used to set `original_pruned = true` and unlink the blob after 24 hours
-- whenever no lossless variant existed, even while the attachment was still referenced by
-- a live status or another holder. Originals are now pruned only when the reference graph
-- says the attachment is unreferenced. Reset the flag for rows that can hold real local
-- bytes so restored or already-present originals are served again. Remote placeholder rows
-- carry synthetic `remote:*` digests and never had local bytes, so they are left alone.

UPDATE media_attachment
   SET original_pruned = false
 WHERE original_pruned = true
   AND NOT remote
   AND digest NOT LIKE 'remote:%';
