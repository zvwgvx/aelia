CREATE TABLE reply_grants (
    platform TEXT NOT NULL,
    account TEXT NOT NULL,
    conversation_kind TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    thread TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>0),
    policy_revision BLOB NOT NULL CHECK(length(policy_revision)=8),
    expires_at_ms INTEGER NOT NULL CHECK(expires_at_ms>0),
    PRIMARY KEY(platform,account,conversation_kind,conversation_id,thread)
) STRICT;
ALTER TABLE platform_deliveries ADD COLUMN grant_revision INTEGER CHECK(grant_revision>0);
PRAGMA user_version = 28;
