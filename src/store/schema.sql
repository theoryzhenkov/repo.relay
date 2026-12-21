CREATE TABLE IF NOT EXISTS meta (
  id INTEGER PRIMARY KEY CHECK (id = 0),
  node TEXT NOT NULL,
  -- Highest revision this store has seen.
  rev TEXT NOT NULL,
  -- Highest change log position retention has pruned.
  pruned_pos INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS log (
  pos INTEGER PRIMARY KEY AUTOINCREMENT,
  rev TEXT NOT NULL UNIQUE,
  collection TEXT NOT NULL,
  key TEXT NOT NULL,
  actor TEXT NOT NULL,
  summary TEXT NOT NULL,
  cause TEXT,
  seen INTEGER NOT NULL,
  data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS log_key ON log (collection, key, pos);
CREATE INDEX IF NOT EXISTS log_thread ON log (json_extract(data, '$.thread')) WHERE collection = 'inbox';
CREATE INDEX IF NOT EXISTS log_message ON log (json_extract(data, '$.message')) WHERE collection = 'inbox';

-- The latest entry for each state key, session, hold, and watch.
CREATE TABLE IF NOT EXISTS current (
  collection TEXT NOT NULL,
  key TEXT NOT NULL,
  -- The session a hold or watch belongs to; empty for state and sessions.
  holder TEXT NOT NULL,
  pos INTEGER NOT NULL,
  rev TEXT NOT NULL,
  actor TEXT NOT NULL,
  summary TEXT NOT NULL,
  cause TEXT,
  seen INTEGER NOT NULL,
  data TEXT NOT NULL,
  PRIMARY KEY (collection, key, holder)
);
CREATE INDEX IF NOT EXISTS current_holder ON current (collection, holder, pos);
CREATE INDEX IF NOT EXISTS current_deleted ON current (rev)
  WHERE collection = 'state' AND json_extract(data, '$.action') = 'delete';

-- The tables below belong to this node alone and are not in the change log.

CREATE TABLE IF NOT EXISTS tokens (
  hash TEXT PRIMARY KEY,
  scope TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sessions (
  id TEXT PRIMARY KEY,
  scope TEXT NOT NULL,
  last_seen INTEGER NOT NULL,
  -- Highest delivery handed out to the session.
  seen INTEGER NOT NULL DEFAULT 0,
  -- Highest delivery an Events client could have replayed but no longer can.
  pruned_seq INTEGER NOT NULL DEFAULT 0
);

-- Hashes of the secrets that act as a session: its credentials and the
-- Relay-Connection values bound to it.
CREATE TABLE IF NOT EXISTS connections (
  hash TEXT PRIMARY KEY,
  session TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS connections_session ON connections (session);

CREATE TABLE IF NOT EXISTS deliveries (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  session TEXT NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
  watch TEXT NOT NULL,
  -- The watch's selector, which outlives a `once` watch.
  selector TEXT NOT NULL,
  collection TEXT NOT NULL,
  key TEXT,
  rev TEXT,
  actor TEXT,
  summary TEXT NOT NULL,
  gap INTEGER,
  at INTEGER NOT NULL,
  -- NULL while pending, then 'events' or 'direct' for the channel that took it.
  handed TEXT
);
CREATE INDEX IF NOT EXISTS deliveries_session ON deliveries (session, seq);
CREATE INDEX IF NOT EXISTS deliveries_at ON deliveries (at);
CREATE INDEX IF NOT EXISTS deliveries_pending ON deliveries (session, seq) WHERE handed IS NULL;
CREATE INDEX IF NOT EXISTS deliveries_replaceable ON deliveries (watch, key) WHERE handed IS NULL;

CREATE TABLE IF NOT EXISTS reads (
  message TEXT NOT NULL,
  session TEXT NOT NULL,
  at INTEGER NOT NULL,
  PRIMARY KEY (message, session)
);
CREATE INDEX IF NOT EXISTS reads_at ON reads (at);
