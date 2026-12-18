WITH recent AS (
    SELECT topic, cluster, count(*) AS deliveries, count(*) FILTER (WHERE fresh) AS fresh,
           max(number) AS newest, round(percentile_cont(0.99) WITHIN GROUP
               (ORDER BY (extract(epoch FROM applied_at)*1000000 - scheduled_us)/1000)::numeric, 1) AS p99_ms
    FROM receipts WHERE applied_at > now() - interval '1 second' GROUP BY topic, cluster
), published AS (
    SELECT topic, sum(last_id-first_id+1) AS acknowledged
    FROM batches WHERE acknowledged > now() - interval '1 second' GROUP BY topic
), progress AS (
    SELECT topic,sum(sequence) AS processed FROM heads GROUP BY topic
)
SELECT topic, writer,
       CASE WHEN clean THEN 'stopped' WHEN last_ack IS NULL THEN 'starting' ELSE 'sending' END AS state,
       sent, CASE WHEN NOT clean THEN greatest(0, floor((extract(epoch FROM now())*1000000-started)/200)-sent) END AS pending,
       CASE WHEN NOT clean THEN greatest(0,round((extract(epoch FROM now())*1000000-started-(sent+1)*200)/1000,1)) END AS oldest_ms,
       acknowledged AS sent_s, cluster AS reader, deliveries, fresh AS fresh_s,
       greatest(sent-processed,0) AS unapplied, p99_ms
FROM streams LEFT JOIN recent USING (topic) LEFT JOIN published USING (topic) LEFT JOIN progress USING (topic)
ORDER BY topic;
