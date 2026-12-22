-- Svaki obrađen događaj. Primarni ključ sprečava dupli upis.
CREATE TABLE IF NOT EXISTS events (
  event_id       UUID PRIMARY KEY,
  event_type     TEXT NOT NULL,
  reservation_id TEXT NOT NULL,
  event_time     TIMESTAMPTZ NOT NULL,
  payload        JSONB NOT NULL
);

-- Trenutno stanje svake rezervacije, za dashboard
CREATE TABLE IF NOT EXISTS reservations (
  reservation_id TEXT PRIMARY KEY,
  concert        TEXT NOT NULL,
  category       TEXT,
  quantity       INTEGER,
  amount         INTEGER,
  customer       TEXT,
  status         TEXT NOT NULL,
  updated_at     TIMESTAMPTZ NOT NULL
);