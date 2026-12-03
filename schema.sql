-- ==========================================
-- 1. USERS & GEOLOCATION / PRESENCE
-- ==========================================
CREATE TABLE IF NOT EXISTS users (
  id SERIAL PRIMARY KEY,
  uid VARCHAR(64) UNIQUE NOT NULL,
  username VARCHAR(64) UNIQUE NOT NULL,
  email VARCHAR(191) UNIQUE NOT NULL,
  password_hash VARCHAR(255) NOT NULL,
  email_verified BOOLEAN DEFAULT FALSE,
  verification_code VARCHAR(16),
  reset_token VARCHAR(64),
  role VARCHAR(64) DEFAULT 'Wanderer',
  affinity VARCHAR(64) DEFAULT 'Anime & Art',
  country VARCHAR(64) DEFAULT 'India',
  theme VARCHAR(32) DEFAULT 'ruins',
  xp INT DEFAULT 20,
  level INT DEFAULT 1,
  honor INT DEFAULT 0,
  daily_honor INT DEFAULT 0,
  equipped_sticker VARCHAR(16) DEFAULT '⚔️',
  equipped_deco VARCHAR(32) DEFAULT 'deco-none',
  bio TEXT,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE users
  ADD COLUMN IF NOT EXISTS latitude DOUBLE PRECISION,
  ADD COLUMN IF NOT EXISTS longitude DOUBLE PRECISION,
  ADD COLUMN IF NOT EXISTS city VARCHAR(100),
  ADD COLUMN IF NOT EXISTS last_seen TIMESTAMP DEFAULT NOW();

-- ==========================================
-- 2. FRIENDS & MESSAGING
-- ==========================================
CREATE TABLE IF NOT EXISTS friends (
  id SERIAL PRIMARY KEY,
  requester_uid VARCHAR(64) NOT NULL,
  addressee_uid VARCHAR(64) NOT NULL,
  status VARCHAR(16) DEFAULT 'pending',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  UNIQUE (requester_uid, addressee_uid)
);

CREATE TABLE IF NOT EXISTS friendships (
  id SERIAL PRIMARY KEY,
  sender VARCHAR(50) NOT NULL,
  receiver VARCHAR(50) NOT NULL,
  status VARCHAR(20) DEFAULT 'pending',
  created_at TIMESTAMP DEFAULT NOW(),
  UNIQUE(sender, receiver)
);

CREATE TABLE IF NOT EXISTS messages (
  id SERIAL PRIMARY KEY,
  sender VARCHAR(64) NOT NULL,
  target VARCHAR(128) NOT NULL,
  text TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_messages_target_created ON messages (target, created_at);

CREATE TABLE IF NOT EXISTS private_messages (
  id SERIAL PRIMARY KEY,
  sender VARCHAR(50) NOT NULL,
  receiver VARCHAR(50) NOT NULL,
  content TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT NOW()
);

-- ==========================================
-- 3. TAVERN, STATUS DROPS, WISHES & CONFESSIONS
-- ==========================================
CREATE TABLE IF NOT EXISTS tavern_messages (
  id SERIAL PRIMARY KEY,
  author VARCHAR(64) NOT NULL,
  sticker VARCHAR(16) DEFAULT '⚔️',
  text TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS status_drops (
  id SERIAL PRIMARY KEY,
  author_name VARCHAR(64) NOT NULL,
  mood VARCHAR(16) DEFAULT '⚔️',
  text VARCHAR(180) NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS ema_wishes (
  id SERIAL PRIMARY KEY,
  author VARCHAR(50) NOT NULL,
  content TEXT NOT NULL,
  replies_count INT DEFAULT 0,
  created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS confessions (
  id SERIAL PRIMARY KEY,
  author_name VARCHAR(64) NOT NULL,
  sticker VARCHAR(16) DEFAULT '📜',
  mood VARCHAR(32) DEFAULT 'Reflective',
  text TEXT NOT NULL,
  likes INT DEFAULT 1,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS confession_replies (
  id SERIAL PRIMARY KEY,
  confession_id INT NOT NULL REFERENCES confessions(id) ON DELETE CASCADE,
  author_name VARCHAR(64) NOT NULL,
  text TEXT NOT NULL,
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ==========================================
-- 4. GUILD & CMS SETTINGS
-- ==========================================
CREATE TABLE IF NOT EXISTS guild_state (
  id INT PRIMARY KEY,
  boss_name VARCHAR(128) DEFAULT 'Obsidian Wyrm',
  boss_tier INT DEFAULT 1,
  boss_hp INT DEFAULT 500,
  boss_max_hp INT DEFAULT 500
);

INSERT INTO guild_state (id, boss_name, boss_tier, boss_hp, boss_max_hp)
VALUES (1, 'Obsidian Wyrm', 1, 500, 500)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS cms_settings (
  setting_key VARCHAR(64) PRIMARY KEY,
  setting_value TEXT NOT NULL
);

INSERT INTO cms_settings (setting_key, setting_value) VALUES
('announcement', 'Welcome to C9nnect! Stay active, earn Honor in the Motion Arena, and chat live.'),
('poll_question', 'Next Guild Raid Soundtrack?'),
('poll_options', '[{"label":"Dungeon Synth","votes":24},{"label":"Lofi Rain","votes":18},{"label":"Synthwave","votes":6}]')
ON CONFLICT (setting_key) DO NOTHING;

-- ==========================================
-- 5. LOUNGES & TAVERN LOUNGES
-- ==========================================
CREATE TABLE IF NOT EXISTS lounges (
  id VARCHAR(32) PRIMARY KEY,
  name VARCHAR(100) NOT NULL,
  members JSONB DEFAULT '[]'::jsonb,
  max_capacity INT DEFAULT 5,
  passcode VARCHAR(50) DEFAULT '',
  theme VARCHAR(50) DEFAULT 'sakura',
  creator VARCHAR(50),
  host_name TEXT DEFAULT 'Host',
  current_track TEXT DEFAULT '',
  current_video_id VARCHAR(50),
  video_id TEXT DEFAULT '',
  playback_state VARCHAR(20) DEFAULT 'paused',
  playback_timestamp DOUBLE PRECISION DEFAULT 0.0,
  updated_at TIMESTAMP DEFAULT NOW()
);

ALTER TABLE lounges
  ADD COLUMN IF NOT EXISTS members JSONB DEFAULT '[]'::jsonb,
  ADD COLUMN IF NOT EXISTS max_capacity INT DEFAULT 5,
  ADD COLUMN IF NOT EXISTS passcode VARCHAR(50) DEFAULT '',
  ADD COLUMN IF NOT EXISTS theme VARCHAR(50) DEFAULT 'sakura',
  ADD COLUMN IF NOT EXISTS creator VARCHAR(50),
  ADD COLUMN IF NOT EXISTS host_name TEXT DEFAULT 'Host',
  ADD COLUMN IF NOT EXISTS current_track TEXT DEFAULT '',
  ADD COLUMN IF NOT EXISTS current_video_id VARCHAR(50),
  ADD COLUMN IF NOT EXISTS video_id TEXT DEFAULT '',
  ADD COLUMN IF NOT EXISTS playback_state VARCHAR(20) DEFAULT 'paused',
  ADD COLUMN IF NOT EXISTS playback_timestamp DOUBLE PRECISION DEFAULT 0.0,
  ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP DEFAULT NOW();

CREATE TABLE IF NOT EXISTS tavern_lounges (
  id VARCHAR(32) PRIMARY KEY,
  name VARCHAR(64) NOT NULL,
  members JSONB DEFAULT '[]'::jsonb,
  max_capacity INT DEFAULT 5,
  passcode TEXT DEFAULT '',
  host_name TEXT DEFAULT 'Host',
  current_track TEXT DEFAULT 'Ancient Tavern Hearth & Rain Synth',
  video_id TEXT DEFAULT ''
);

ALTER TABLE tavern_lounges
  ADD COLUMN IF NOT EXISTS passcode TEXT DEFAULT '',
  ADD COLUMN IF NOT EXISTS host_name TEXT DEFAULT 'Host',
  ADD COLUMN IF NOT EXISTS current_track TEXT DEFAULT 'Ancient Tavern Hearth & Rain Synth',
  ADD COLUMN IF NOT EXISTS video_id TEXT DEFAULT '';

INSERT INTO tavern_lounges (id, name, members, max_capacity) VALUES
('alpha', 'Lounge Alpha', '[]'::jsonb, 5),
('booth', 'Midnight Booth', '[]'::jsonb, 5),
('gamer', 'Gamer Den', '[]'::jsonb, 5),
('tea', 'Sakura Room', '[]'::jsonb, 5)
ON CONFLICT (id) DO NOTHING;
