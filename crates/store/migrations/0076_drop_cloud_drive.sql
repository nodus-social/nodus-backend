-- Remove the cloud drive. Media uploads are direct now: an attachment no longer projects a
-- listing row, so the drive tables and the join column go together. Drop the child first
-- so its foreign key to `drive_folder` does not block the parent's removal.
ALTER TABLE media_attachment DROP COLUMN IF EXISTS stored_object_id;
DROP TABLE IF EXISTS drive_object;
DROP TABLE IF EXISTS drive_folder;
