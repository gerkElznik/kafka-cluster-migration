-- Use fresh applications only. Include both sides of each handoff and the
-- comparison stream. No samples on either side means an unknown interval.
CREATE TEMP TABLE timings AS
WITH samples AS (
    SELECT h.id, r.topic, r.part, r.applied_at, h.began, h.finished,
           extract(epoch FROM r.applied_at)*1000-r.scheduled_us/1000.0 AS delay_ms,
           extract(epoch FROM r.applied_at-lag(r.applied_at) OVER (
               PARTITION BY h.id,r.topic,r.part ORDER BY r.applied_at)) AS gap
    FROM handoffs h JOIN receipts r
      ON r.applied_at BETWEEN h.began-interval '1 second' AND h.finished+
         CASE WHEN h.phase='refused' THEN interval '15 seconds' ELSE interval '2 seconds' END
    WHERE r.fresh
), per_partition AS (
    SELECT id,topic,part,max(gap) AS gap,
           bool_or(applied_at<began) AND bool_or(applied_at>finished) AS complete
    FROM samples GROUP BY id,topic,part
), gaps AS (
    SELECT id,topic,count(*) FILTER (WHERE complete) AS observed,
           array_agg(round(gap,3) ORDER BY part) AS gap_seconds, max(gap) AS worst
    FROM per_partition GROUP BY id,topic
), latency AS (
    SELECT id,topic,percentile_disc(ARRAY[0.50,0.95,0.99]) WITHIN GROUP
           (ORDER BY round(delay_ms,1)) AS latency_ms
    FROM samples GROUP BY id,topic
)
SELECT h.id,h.stream,h.destination,h.phase,s.topic,g.gap_seconds,l.latency_ms,
       round(extract(epoch FROM h.finished-h.began),2) AS duration_s,
       a.max_ack_ms,a.peak_due,
       coalesce(g.observed=6 AND g.worst<30 AND a.max_ack_ms IS NOT NULL,false) AS passed
FROM handoffs h CROSS JOIN streams s
LEFT JOIN gaps g ON g.id=h.id AND g.topic=s.topic
LEFT JOIN latency l ON l.id=h.id AND l.topic=s.topic
LEFT JOIN LATERAL (
    SELECT round(max(extract(epoch FROM acknowledged)*1000-first_us/1000.0),1) AS max_ack_ms,
           ceil(max((extract(epoch FROM acknowledged)*1000000-first_us)/200)) AS peak_due
    FROM batches WHERE topic=s.topic AND acknowledged BETWEEN h.began-interval '1 second' AND h.finished+interval '2 seconds'
) a ON true;
SELECT * FROM timings ORDER BY id,topic;
DO $$
BEGIN
    IF NOT EXISTS(SELECT FROM timings) OR EXISTS(SELECT FROM timings WHERE NOT passed) THEN
        RAISE EXCEPTION 'Missing measurements or processing gap of at least 30 seconds';
    END IF;
END
$$;
