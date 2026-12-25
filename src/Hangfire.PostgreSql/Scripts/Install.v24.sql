SET search_path = 'hangfire';

DO $$
BEGIN
    IF EXISTS(SELECT 1 FROM "schema" WHERE "version"::integer >= 24) THEN
        RAISE EXCEPTION 'version-already-applied';
    END IF;
END $$;

-- Migrations run in a transaction, so CREATE INDEX CONCURRENTLY cannot be used here.
CREATE INDEX IF NOT EXISTS ix_hangfire_set_key_id ON "set" (key, id);

RESET search_path;
