-- C9nnect Complete Synchronized PostgreSQL Schema (19 Tables)
CREATE TABLE IF NOT EXISTS users (
  id SERIAL PRIMARY KEY,
  username VARCHAR(64) UNIQUE NOT NULL,
  email VARCHAR(128) UNIQUE,
  password_hash TEXT NOT NULL,
  is_verified BOOLEAN DEFAULT TRUE,
  verification_code VARCHAR(12),
  reset_code VARCHAR(12),
  bio TEXT DEFAULT 'Exploring the realm.',
  affinity VARCHAR(64) DEFAULT 'C9',
  theme VARCHAR(32) DEFAULT 'original',
  sticker VARCHAR(32) DEFAULT '✨',
  decoration VARCHAR(64) DEFAULT 'none',
  role_title VARCHAR(64) DEFAULT 'Voyager',
  birthday VARCHAR(16),
  captcha_verified BOOLEAN DEFAULT TRUE,
  warnings INTEGER DEFAULT 0,
  xp INTEGER DEFAULT 0,
  level INTEGER DEFAULT 1,
  honor INTEGER DEFAULT 100,
  daily_honor INTEGER DEFAULT 0,
  last_honor_reset VARCHAR(16) DEFAULT '',
  cowoncy INTEGER DEFAULT 250,
  last_daily_claim VARCHAR(16) DEFAULT '',
  invites_count INTEGER DEFAULT 0,
  messages_count INTEGER DEFAULT 0,
  inventory JSONB DEFAULT '["✨"]'::jsonb,
  notes TEXT DEFAULT '',
  latitude DOUBLE PRECISION,
  longitude DOUBLE PRECISION,
  last_seen TIMESTAMP,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS friends (
  id SERIAL PRIMARY KEY,
  requester VARCHAR(64) NOT NULL,
  addressee VARCHAR(64) NOT NULL,
  status VARCHAR(20) DEFAULT 'pending',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(requester, addressee)
);

CREATE TABLE IF NOT EXISTS friendships (
  id SERIAL PRIMARY KEY,
  sender VARCHAR(64) NOT NULL,
  receiver VARCHAR(64) NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(sender, receiver)
);

CREATE TABLE IF NOT EXISTS direct_messages (
  id SERIAL PRIMARY KEY,
  sender VARCHAR(64) NOT NULL,
  recipient VARCHAR(64) NOT NULL,
  content TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS private_messages (
  id SERIAL PRIMARY KEY,
  sender VARCHAR(64) NOT NULL,
  receiver VARCHAR(64) NOT NULL,
  content TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS chat_messages (
  id SERIAL PRIMARY KEY,
  room VARCHAR(64) NOT NULL,
  sender VARCHAR(64) NOT NULL,
  is_bot BOOLEAN DEFAULT FALSE,
  bot_name VARCHAR(64),
  content TEXT NOT NULL,
  meta JSONB DEFAULT '{}'::jsonb,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ema_wishes (
  id SERIAL PRIMARY KEY,
  author VARCHAR(64) NOT NULL,
  content TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS confessions (
  id SERIAL PRIMARY KEY,
  author VARCHAR(64) DEFAULT 'Anonymous',
  is_anonymous BOOLEAN DEFAULT TRUE,
  content TEXT NOT NULL,
  likes INTEGER DEFAULT 0,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS confession_replies (
  id SERIAL PRIMARY KEY,
  confession_id INTEGER REFERENCES confessions(id) ON DELETE CASCADE,
  author VARCHAR(64) DEFAULT 'Anonymous',
  content TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS lounges (
  id SERIAL PRIMARY KEY,
  name VARCHAR(80) NOT NULL,
  topic VARCHAR(160) DEFAULT 'Chill & Listen Together',
  theme VARCHAR(32) DEFAULT 'sakura',
  creator VARCHAR(64) NOT NULL,
  members JSONB DEFAULT '[]'::jsonb,
  video_id VARCHAR(32) DEFAULT 'jfKfPfyJRdk',
  video_title VARCHAR(160) DEFAULT 'Lofi Hip Hop Radio - Beats to Relax/Study to',
  queue JSONB DEFAULT '[]'::jsonb,
  is_playing BOOLEAN DEFAULT TRUE,
  base_position DOUBLE PRECISION DEFAULT 0.0,
  updated_at DOUBLE PRECISION DEFAULT 0.0,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS media_state (
  channel_key VARCHAR(64) PRIMARY KEY,
  video_id VARCHAR(32) DEFAULT 'jfKfPfyJRdk',
  title VARCHAR(160) DEFAULT 'Synchronized Stream',
  queue JSONB DEFAULT '[]'::jsonb,
  is_playing BOOLEAN DEFAULT TRUE,
  base_position DOUBLE PRECISION DEFAULT 0.0,
  updated_at DOUBLE PRECISION DEFAULT 0.0,
  updated_by VARCHAR(64) DEFAULT 'System'
);

CREATE TABLE IF NOT EXISTS stories (
  id SERIAL PRIMARY KEY,
  author VARCHAR(64) NOT NULL,
  content TEXT NOT NULL,
  mood VARCHAR(32) DEFAULT '✨',
  expires_at TIMESTAMP NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS polls (
  id SERIAL PRIMARY KEY,
  question TEXT NOT NULL,
  options JSONB NOT NULL,
  votes JSONB DEFAULT '{}'::jsonb,
  created_by VARCHAR(64) DEFAULT 'Simple Poll Bot',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS guild_boss (
  id INTEGER PRIMARY KEY,
  name VARCHAR(80) DEFAULT 'Void Sovereign C9',
  hp INTEGER DEFAULT 10000,
  max_hp INTEGER DEFAULT 10000,
  tier INTEGER DEFAULT 1,
  last_attacker VARCHAR(64) DEFAULT 'None'
);

INSERT INTO guild_boss (id, name, hp, max_hp, tier)
VALUES (1, 'Void Sovereign C9', 10000, 10000, 1)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS arcade_scores (
  id SERIAL PRIMARY KEY,
  game VARCHAR(40) NOT NULL,
  username VARCHAR(64) NOT NULL,
  score INTEGER NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS giveaways (
  id SERIAL PRIMARY KEY,
  prize VARCHAR(120) NOT NULL,
  host VARCHAR(64) NOT NULL,
  entries JSONB DEFAULT '[]'::jsonb,
  winner VARCHAR(64),
  ends_at DOUBLE PRECISION NOT NULL,
  active BOOLEAN DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS tickets (
  id SERIAL PRIMARY KEY,
  creator VARCHAR(64) NOT NULL,
  reason TEXT NOT NULL,
  status VARCHAR(20) DEFAULT 'open',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS bot_tags (
  name VARCHAR(40) PRIMARY KEY,
  response TEXT NOT NULL,
  author VARCHAR(64) NOT NULL
);

CREATE TABLE IF NOT EXISTS counting_state (
  id INTEGER PRIMARY KEY,
  current_count INTEGER DEFAULT 0,
  high_score INTEGER DEFAULT 0,
  last_user VARCHAR(64) DEFAULT ''
);

INSERT INTO counting_state (id, current_count, high_score, last_user)
VALUES (1, 0, 0, '')
ON CONFLICT (id) DO NOTHING;
