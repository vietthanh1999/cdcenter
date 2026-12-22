#!/bin/sh
# Exercise the real payment statement without changing the seeded order.
set -eu
cd "$(dirname "$0")/../.."

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list

payment=$(cat examples/sql/pay-order.sql)
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U cdc -d commerce <<SQL
CREATE FUNCTION pg_temp.check_order(expected_status text, expected_events bigint)
RETURNS void LANGUAGE plpgsql AS \$\$
BEGIN
    IF (SELECT status FROM public.orders WHERE id = 1001) IS DISTINCT FROM expected_status
       OR (SELECT count(*) FROM public.outbox_events
           WHERE aggregate_type = 'order' AND aggregate_id = '1001'
             AND event_type = 'OrderPaid' AND payload->>'order_id' = '1001') <> expected_events
    THEN
        RAISE EXCEPTION 'Expected order 1001 to be % with % OrderPaid events', expected_status, expected_events;
    END IF;
END;
\$\$;

SELECT pg_temp.check_order('PENDING', 0);
BEGIN;
$payment
SELECT pg_temp.check_order('PAID', 1);
$payment
SELECT pg_temp.check_order('PAID', 1);
ROLLBACK;
SELECT pg_temp.check_order('PENDING', 0);
SQL
echo 'Kafka reachable. Payment, retry and rollback checks passed.'
