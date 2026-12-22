CREATE TABLE public.orders (
    id bigint PRIMARY KEY,
    status text NOT NULL
);

INSERT INTO public.orders (id, status) VALUES (1001, 'PENDING');

CREATE TABLE public.outbox_events (
    id uuid PRIMARY KEY,
    aggregate_type text NOT NULL,
    aggregate_id text NOT NULL,
    event_type text NOT NULL,
    event_version integer NOT NULL CHECK (event_version > 0),
    payload jsonb NOT NULL,
    headers jsonb,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE PUBLICATION order_outbox_pub
    FOR TABLE public.outbox_events
    WITH (publish = 'insert');
