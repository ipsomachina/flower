CREATE SCHEMA IF NOT EXISTS delivery_stage;
CREATE TABLE IF NOT EXISTS delivery_stage.control(
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    ready boolean NOT NULL, boundary jsonb, serial bigint, digest text);
INSERT INTO delivery_stage.control(ready) VALUES(false) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS delivery_stage.plans(
    id text COLLATE "C" PRIMARY KEY, route text, stops bigint NOT NULL,
    command_id text, version integer NOT NULL);
CREATE TABLE IF NOT EXISTS delivery_stage.receipts(
    command_id text COLLATE "C" PRIMARY KEY,id text COLLATE "C" NOT NULL,
    version integer NOT NULL, UNIQUE(id,version));
CREATE OR REPLACE FUNCTION delivery_stage.expect_one(affected bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF affected<>1 THEN RAISE EXCEPTION 'Change references a missing plan'; END IF;
END $$;
