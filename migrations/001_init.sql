CREATE TABLE schema_migrations (
  version    text PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE channel (
  channel_id      text PRIMARY KEY,
  kind            text NOT NULL CHECK (kind IN ('sim','shopify')),
  base_url        text NOT NULL,
  webhook_secret  text NOT NULL,
  rate_capacity   int  NOT NULL DEFAULT 40,
  rate_per_sec    numeric NOT NULL DEFAULT 2,
  cancel_priority int  NOT NULL DEFAULT 100,
  created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE sku (
  sku_id     text PRIMARY KEY,
  title      text NOT NULL DEFAULT '',
  on_hand    int  NOT NULL,                 -- may go negative: channels already sold it
  updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE listing (
  sku_id       text NOT NULL REFERENCES sku,
  channel_id   text NOT NULL REFERENCES channel,
  external_ref text NOT NULL,               -- the SKU's id on that channel
  lease_owner  text,
  lease_until  timestamptz,
  state        text NOT NULL DEFAULT 'ok' CHECK (state IN ('ok','parked')),
  last_error   text,
  PRIMARY KEY (sku_id, channel_id)
);

CREATE TABLE orders (
  order_id           bigserial PRIMARY KEY,
  channel_id         text NOT NULL REFERENCES channel,
  external_order_id  text NOT NULL,
  channel_created_at timestamptz,
  processed_at       timestamptz NOT NULL DEFAULT now(),
  status             text NOT NULL CHECK (status IN ('accepted','cancelled','cancelled_before_create')),
  UNIQUE (channel_id, external_order_id)
);

CREATE TABLE order_line (
  order_id  bigint NOT NULL REFERENCES orders,
  sku_id    text   NOT NULL REFERENCES sku,
  qty       int    NOT NULL CHECK (qty > 0),
  short_qty int    NOT NULL DEFAULT 0 CHECK (short_qty BETWEEN 0 AND qty),
  PRIMARY KEY (order_id, sku_id)
);

CREATE TABLE stock_movement (
  id     bigserial PRIMARY KEY,
  sku_id text NOT NULL REFERENCES sku,
  delta  int  NOT NULL,
  reason text NOT NULL CHECK (reason IN ('initial','order','cancel','adjust')),
  ref    text NOT NULL,
  at     timestamptz NOT NULL DEFAULT now(),
  UNIQUE (reason, ref, sku_id)
);

CREATE TABLE push_batch (
  batch_id         uuid PRIMARY KEY,         -- also the channel idempotency key
  sku_id           text NOT NULL,
  channel_id       text NOT NULL,
  delta            int  NOT NULL,
  status           text NOT NULL CHECK (status IN ('pending','sent','parked')),
  attempts         int  NOT NULL DEFAULT 0,
  next_attempt_at  timestamptz NOT NULL DEFAULT now(),
  created_at       timestamptz NOT NULL DEFAULT now(),
  sent_at          timestamptz,
  last_http_status int,
  last_error       text,
  FOREIGN KEY (sku_id, channel_id) REFERENCES listing
);
CREATE UNIQUE INDEX one_open_batch ON push_batch (sku_id, channel_id) WHERE status = 'pending';

CREATE TABLE pending_delta (
  id          bigserial PRIMARY KEY,
  sku_id      text   NOT NULL,
  channel_id  text   NOT NULL,
  delta       int    NOT NULL,
  movement_id bigint NOT NULL REFERENCES stock_movement,
  batch_id    uuid   REFERENCES push_batch,
  created_at  timestamptz NOT NULL DEFAULT now(),
  FOREIGN KEY (sku_id, channel_id) REFERENCES listing,
  UNIQUE (movement_id, channel_id)
);
CREATE INDEX pending_unbatched ON pending_delta (channel_id, sku_id) WHERE batch_id IS NULL;

CREATE TABLE inbound_event (
  id              bigserial PRIMARY KEY,
  channel_id      text  NOT NULL REFERENCES channel,
  delivery_id     text  NOT NULL,
  topic           text  NOT NULL CHECK (topic IN ('orders/create','orders/cancelled')),
  payload         jsonb NOT NULL,
  received_at     timestamptz NOT NULL DEFAULT now(),
  status          text  NOT NULL DEFAULT 'new' CHECK (status IN ('new','done','dead')),
  attempts        int   NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  last_error      text,
  processed_at    timestamptz,
  UNIQUE (channel_id, delivery_id)
);
CREATE INDEX inbound_ready ON inbound_event (next_attempt_at) WHERE status = 'new';

CREATE TABLE api_key (
  id         bigserial PRIMARY KEY,
  key_hash   bytea NOT NULL UNIQUE,         -- sha256 of the raw key
  label      text  NOT NULL DEFAULT '',
  created_at timestamptz NOT NULL DEFAULT now(),
  revoked_at timestamptz
);

CREATE TABLE idempotency_key (
  api_key_id   bigint NOT NULL REFERENCES api_key,
  key          text   NOT NULL,
  request_hash bytea  NOT NULL,
  status_code  int    NOT NULL,
  response     jsonb  NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (api_key_id, key)
);
