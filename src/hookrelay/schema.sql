CREATE TABLE IF NOT EXISTS hook_endpoint (
    id text PRIMARY KEY,
    url text NOT NULL,
    events text[] NOT NULL,
    secrets text[] NOT NULL,
    failing_since timestamptz,
    disabled_reason text,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS hook_event (
    id text PRIMARY KEY,
    type text NOT NULL,
    body text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS hook_delivery (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id text NOT NULL REFERENCES hook_event ON DELETE CASCADE,
    endpoint_id text NOT NULL REFERENCES hook_endpoint ON DELETE CASCADE,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered', 'dead')),
    attempts int NOT NULL DEFAULT 0,
    next_at timestamptz NOT NULL DEFAULT now(),
    leased_until timestamptz,
    lease text,
    UNIQUE (event_id, endpoint_id)
);
CREATE INDEX IF NOT EXISTS hook_delivery_due ON hook_delivery (endpoint_id, next_at)
    WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS hook_delivery_endpoint ON hook_delivery (endpoint_id, id DESC);
CREATE TABLE IF NOT EXISTS hook_attempt (
    delivery_id bigint NOT NULL REFERENCES hook_delivery ON DELETE CASCADE,
    at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ok boolean NOT NULL,
    status int,
    detail text NOT NULL,
    milliseconds int NOT NULL
);
CREATE INDEX IF NOT EXISTS hook_attempt_delivery ON hook_attempt (delivery_id, at);
