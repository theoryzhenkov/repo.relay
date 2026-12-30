CREATE TABLE IF NOT EXISTS meta (
  id INTEGER PRIMARY KEY CHECK (id = 0),
  node TEXT NOT NULL,
  -- Highest revision this store has seen.
  rev TEXT NOT NULL,
  -- Highest change log position retention has pruned.
  pruned_pos INTEGER NOT NULL DEFAULT 0,
  -- Highest position of an ended value that retention has forgotten. A store
  -- that had not read that far may still show the value.
  forgotten_pos INTEGER NOT NULL DEFAULT 0,

  -- What a node knows about its exchange with the hub:
  -- the hub's store, by its `node`;
  hub TEXT NOT NULL DEFAULT '',
  -- the hub position up to which this store has every entry it may read;
  hub_pos INTEGER NOT NULL DEFAULT 0,
  -- the hub's highest revision then, which a rolled-back hub does not have;
  hub_rev TEXT NOT NULL DEFAULT '',
  -- the position here up to which the hub has dealt with this node's entries;
  sent_pos INTEGER NOT NULL DEFAULT 0,
  -- the last position here from before it met this hub, until it has caught up:
  -- the hub cannot be expected to have those values;
  kept_pos INTEGER NOT NULL DEFAULT 0,
  -- when the hub last answered;
  hub_at INTEGER NOT NULL DEFAULT 0,
  -- and how many entries expired unsent since the last report.
  dropped INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS log (
  pos INTEGER PRIMARY KEY AUTOINCREMENT,
  rev TEXT NOT NULL UNIQUE,
  -- The change's id, which is the revision.
  id TEXT NOT NULL,
  collection TEXT NOT NULL,
  -- Empty for a message, whose targets are in `data` and in `targets`.
  key TEXT NOT NULL,
  actor TEXT NOT NULL,
  summary TEXT NOT NULL,
  refs TEXT NOT NULL,
  meta TEXT NOT NULL,
  seen INTEGER NOT NULL,
  data TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS log_key ON log (collection, key, pos);
CREATE INDEX IF NOT EXISTS log_id ON log (id);

-- Which handles each message went to. Rows go with their log entries.
CREATE TABLE IF NOT EXISTS targets (
  target TEXT NOT NULL,
  pos INTEGER NOT NULL REFERENCES log (pos) ON DELETE CASCADE,
  PRIMARY KEY (target, pos)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS targets_pos ON targets (pos);

-- Which log entries name a change in their refs. A referring entry can be here
-- before the one it names. Rows go with their log entries.
CREATE TABLE IF NOT EXISTS refs (
  ref TEXT NOT NULL,
  pos INTEGER NOT NULL REFERENCES log (pos) ON DELETE CASCADE,
  PRIMARY KEY (ref, pos)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS refs_pos ON refs (pos);

-- The entry with the highest revision for each state key, session, hold, and
-- watch. One that ended its value stays for the retention window, so that an
-- older entry arriving late cannot bring the value back.
CREATE TABLE IF NOT EXISTS current (
  collection TEXT NOT NULL,
  key TEXT NOT NULL,
  -- The session a hold or watch belongs to; empty for state and sessions.
  holder TEXT NOT NULL,
  pos INTEGER NOT NULL,
  rev TEXT NOT NULL,
  id TEXT NOT NULL,
  actor TEXT NOT NULL,
  summary TEXT NOT NULL,
  refs TEXT NOT NULL,
  meta TEXT NOT NULL,
  seen INTEGER NOT NULL,
  data TEXT NOT NULL,
  ended INTEGER NOT NULL,
  PRIMARY KEY (collection, key, holder)
);
CREATE INDEX IF NOT EXISTS current_id ON current (id);
CREATE INDEX IF NOT EXISTS current_pos ON current (pos);
CREATE INDEX IF NOT EXISTS current_holder ON current (collection, holder, pos);
CREATE INDEX IF NOT EXISTS current_ended ON current (rev) WHERE ended;

-- The tables below belong to this store alone and are not in the change log.

-- Tokens, and the node credentials a hub accepts. Revoked ones stay, so that
-- whoever still uses one is told, and nobody else takes over its node ids.
CREATE TABLE IF NOT EXISTS tokens (
  id TEXT PRIMARY KEY,
  hash TEXT NOT NULL UNIQUE,
  -- The newest 'mesh' token is the one in the state directory.
  kind TEXT NOT NULL CHECK (kind IN ('mesh', 'token', 'node')),
  scope TEXT NOT NULL,
  -- The token that minted it.
  parent TEXT,
  minted_at INTEGER NOT NULL,
  revoked INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS tokens_parent ON tokens (parent);

-- The node credential that first used each node id in a revision, at a hub.
-- Kept for good: a forgotten id could be taken over by another node.
CREATE TABLE IF NOT EXISTS origins (
  id TEXT PRIMARY KEY,
  node TEXT NOT NULL
);

-- The node credential each session's entries come through, at a hub.
CREATE TABLE IF NOT EXISTS homes (
  session TEXT PRIMARY KEY,
  node TEXT NOT NULL,
  at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS homes_at ON homes (at);
CREATE INDEX IF NOT EXISTS homes_node ON homes (node);

CREATE TABLE IF NOT EXISTS sessions (
  id TEXT PRIMARY KEY,
  -- NULL for a session of another node, and so is the token it joined with.
  scope TEXT,
  token TEXT,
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
  collection TEXT NOT NULL,
  -- As JSON: a string, or for a message the list of its targets.
  key TEXT,
  change TEXT,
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

-- The watches that matched what a delivery tells of.
CREATE TABLE IF NOT EXISTS delivery_watches (
  id INTEGER PRIMARY KEY,
  seq INTEGER NOT NULL REFERENCES deliveries (seq) ON DELETE CASCADE,
  watch TEXT NOT NULL,
  -- What the watch selects and may read, which outlives a `once` watch.
  definition TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS delivery_watches_seq ON delivery_watches (seq);
CREATE INDEX IF NOT EXISTS delivery_watches_watch ON delivery_watches (watch);

CREATE TABLE IF NOT EXISTS reads (
  message TEXT NOT NULL,
  session TEXT NOT NULL,
  at INTEGER NOT NULL,
  PRIMARY KEY (message, session)
);
CREATE INDEX IF NOT EXISTS reads_at ON reads (at);
