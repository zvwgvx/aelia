CREATE TABLE reply_revocations (
    platform TEXT NOT NULL,
    account TEXT NOT NULL,
    conversation_kind TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    thread TEXT NOT NULL,
    policy_revision BLOB NOT NULL CHECK (length(policy_revision)=8),
    PRIMARY KEY (platform, account, conversation_kind, conversation_id, thread, policy_revision)
) STRICT;

PRAGMA user_version = 19;
