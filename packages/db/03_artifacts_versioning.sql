-- Migration: Artifact Versioning Support
-- Changes artifacts primary key from (id) to (id, version) to support multiple versions
-- of the same artifact ID.

-- Drop the existing primary key constraint
ALTER TABLE artifacts DROP CONSTRAINT artifacts_pkey;

-- Add composite primary key on (id, version)
ALTER TABLE artifacts ADD PRIMARY KEY (id, version);

-- Update the unique constraint to match the new primary key
-- The existing UNIQUE (project_id, artifact_type, id, version) is fine as is
-- but we should ensure it doesn't conflict with the new PK

-- Add index for version lookups
CREATE INDEX IF NOT EXISTS idx_artifacts_id_version ON artifacts(id, version);

-- Update the tasks.output_artifact_ids column comment if needed
-- (no schema change needed, still UUID[])

-- Add trigger to auto-update updated_at if not exists
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger 
        WHERE tgname = 'update_artifacts_updated_at'
    ) THEN
        CREATE TRIGGER update_artifacts_updated_at
        BEFORE UPDATE ON artifacts
        FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
    END IF;
END $$;