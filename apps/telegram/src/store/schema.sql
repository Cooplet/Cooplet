CREATE TABLE bot_state (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    pin_json TEXT NOT NULL,
    state_json TEXT NOT NULL
) STRICT;

CREATE TABLE event_cursor (
    source_id TEXT PRIMARY KEY,
    last_seq INTEGER NOT NULL CHECK (last_seq >= 0),
    snapshot_id INTEGER NOT NULL DEFAULT 0,
    pending_json TEXT
) STRICT;

CREATE TABLE bindings (
    target_key TEXT PRIMARY KEY,
    target_json TEXT NOT NULL,
    chat_id INTEGER NOT NULL,
    topic_id INTEGER CHECK (topic_id > 0),
    status TEXT NOT NULL CHECK (status IN ('active', 'topic_deleted', 'creating', 'unknown')),
    UNIQUE (chat_id, topic_id)
) STRICT;

CREATE TABLE question_cards (
    card_id INTEGER PRIMARY KEY AUTOINCREMENT CHECK (card_id BETWEEN 1 AND 999999999),
    question_id TEXT NOT NULL UNIQUE,
    chat_id INTEGER NOT NULL,
    tg_msg_id INTEGER,
    expires_at_ms INTEGER NOT NULL,
    data_json TEXT NOT NULL,
    UNIQUE (chat_id, tg_msg_id)
) STRICT;

CREATE TABLE message_map (
    chat_id INTEGER NOT NULL,
    tg_msg_id INTEGER NOT NULL,
    event_seq INTEGER,
    part_index INTEGER NOT NULL,
    topic_id INTEGER NOT NULL,
    expires_at_ms INTEGER NOT NULL,
    route_json TEXT NOT NULL,
    PRIMARY KEY (chat_id, tg_msg_id),
    UNIQUE (event_seq, part_index)
) STRICT;

CREATE INDEX question_cards_expiry ON question_cards(expires_at_ms);
CREATE INDEX message_map_expiry ON message_map(expires_at_ms);
CREATE INDEX message_map_approvals ON message_map(chat_id, tg_msg_id)
    WHERE json_type(route_json, '$.approval') = 'object';
