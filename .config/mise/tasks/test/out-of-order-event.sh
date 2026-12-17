#!/usr/bin/env bash
set -euo pipefail

#MISE description="Prove a stale unprotected view cannot change a newer result"

source .config/mise/lib/lab-helpers.sh
source .config/mise/lib/drill-output.sh
check_cluster

drill_heading "🔀 Out-of-order event (page-views)"
# Use a transaction and roll it back, including test rows and counter changes.
kubectl exec -n lab -i postgres-0 -- psql -U postgres -v ON_ERROR_STOP=1 <<'SQL'
BEGIN;
DO $$
DECLARE
    previous bigint;
    current_head bigint;
BEGIN
    SELECT sequence INTO STRICT current_head
    FROM heads
    WHERE topic = 'page-views' AND entity = 0
    FOR UPDATE;

    IF current_head < 2 THEN
        RAISE EXCEPTION 'Need two events on key 0';
    END IF;
    previous := 1 + (current_head - 2) * 4096;

    BEGIN
        PERFORM apply_batch(
            'page-views', 'test', ARRAY[previous], ARRAY[1::bigint], ARRAY[0], ARRAY[0::bigint]
        );
        RAISE EXCEPTION 'Stale view passed';
    EXCEPTION WHEN raise_exception THEN
        IF SQLERRM NOT LIKE 'out of order:%' THEN RAISE; END IF;
        RAISE NOTICE 'Rejected stale event %', previous;
    END;
END
$$;
ROLLBACK;
SQL
drill_pass "PostgreSQL rejected the stale page view."
