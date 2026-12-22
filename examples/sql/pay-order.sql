WITH paid AS (
    UPDATE public.orders
       SET status = 'PAID'
     WHERE id = 1001 AND status = 'PENDING'
    RETURNING id
)
INSERT INTO public.outbox_events
    (id, aggregate_type, aggregate_id, event_type, event_version,
     payload, headers, created_at)
SELECT gen_random_uuid(),
       'order', id::text, 'OrderPaid', 1,
       jsonb_build_object('order_id', id),
       '{"correlation_id":"checkout-42"}'::jsonb,
       now()
  FROM paid;
