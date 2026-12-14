-- One continuous sequence per topic. Stopping and starting preserves progress.
CREATE TABLE IF NOT EXISTS streams (
    topic text PRIMARY KEY, started bigint, sent bigint NOT NULL DEFAULT 0,
    writer text NOT NULL DEFAULT 'legacy', clean boolean DEFAULT true,
    paused boolean DEFAULT true, last_ack timestamptz
);
INSERT INTO streams(topic) VALUES ('points-earned'), ('page-views') ON CONFLICT DO NOTHING;

-- The event number is unique for loyalty credits only.
CREATE TABLE IF NOT EXISTS credits (event_id bigint PRIMARY KEY, member int, points int);
CREATE TABLE IF NOT EXISTS views (session_id int PRIMARY KEY, hits bigint);
CREATE TABLE IF NOT EXISTS heads (
    topic text, entity int, sequence bigint, PRIMARY KEY(topic, entity)
);
CREATE TABLE IF NOT EXISTS receipts (
    topic text, cluster text, part int, kafka_offset bigint, number bigint,
    scheduled_us bigint, applied_at timestamptz, effect boolean
);
CREATE INDEX IF NOT EXISTS receipt_lookup ON receipts (topic, number);
CREATE INDEX IF NOT EXISTS receipt_times ON receipts USING brin (applied_at);
ALTER TABLE receipts ADD COLUMN IF NOT EXISTS fresh boolean;

-- Every restart continues the same IDs on a new wall-clock schedule.
CREATE TABLE IF NOT EXISTS schedules (
    topic text, first_id bigint, origin_us bigint, PRIMARY KEY(topic, first_id)
);
CREATE TABLE IF NOT EXISTS batches (
    topic text, writer text, first_id bigint, last_id bigint,
    first_us bigint, acknowledged timestamptz
);
CREATE INDEX IF NOT EXISTS batch_times ON batches USING brin (acknowledged);
CREATE TABLE IF NOT EXISTS handoffs (
    id serial PRIMARY KEY, stream text, destination text, phase text,
    began timestamptz DEFAULT clock_timestamp(), finished timestamptz
);

-- Each call is one transaction. The ordered loop also handles replays within a batch.
CREATE OR REPLACE FUNCTION apply_batch(t text, src text, ids bigint[], times bigint[],
                                       parts int[], offsets_in bigint[]) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    n bigint;
    k int;
    seq bigint;
    applied boolean;
    is_new boolean;
    stamp timestamptz := clock_timestamp();
BEGIN
    FOR i IN 1..cardinality(ids) LOOP
        n := ids[i];
        k := (n-1) % 4096;
        seq := 1+(n-1)/4096;
        applied := true;
        IF t = 'points-earned' THEN
            INSERT INTO credits VALUES (n, k, 1+n%10) ON CONFLICT DO NOTHING;
            applied := FOUND;
        ELSE
            INSERT INTO views VALUES (k, 1)
            ON CONFLICT (session_id) DO UPDATE SET hits = views.hits+1;
        END IF;
        is_new := false;
        IF applied THEN
            INSERT INTO heads VALUES (t, k, 0) ON CONFLICT DO NOTHING;
            UPDATE heads SET sequence = seq WHERE topic=t AND entity=k AND sequence = seq-1;
            is_new := FOUND;
            IF NOT is_new AND (t <> 'page-views' OR NOT EXISTS (
                SELECT FROM heads WHERE topic=t AND entity=k AND sequence=seq FOR UPDATE
            )) THEN
                RAISE EXCEPTION 'out of order: topic %, key %, sequence %', t,k,seq;
            END IF;
        END IF;
        INSERT INTO receipts VALUES (t,src,parts[i],offsets_in[i],n,times[i],stamp,applied,is_new);
    END LOOP;
END
$$;
