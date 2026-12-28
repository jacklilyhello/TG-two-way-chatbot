-- Keep the active deletion operation across a crash between the Telegram
-- response and the message update. Existing mappings remain unchanged.
ALTER TABLE messages ADD COLUMN deletion_op TEXT;
-- Only set for a protected administrator reply holding an oversized caption.
ALTER TABLE messages ADD COLUMN long_caption_id INTEGER;
CREATE INDEX messages_private ON messages(user_id,private_id) WHERE private_id IS NOT NULL;

-- Each accepted change retires one previous version. Media and nested replies
-- remain on the original message, never in the administrator display history.
CREATE TABLE message_revisions(
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 message_id INTEGER NOT NULL REFERENCES messages(id),
 update_id INTEGER NOT NULL,
 edited_at INTEGER NOT NULL,
 previous_text TEXT NOT NULL,
 previous_entities TEXT NOT NULL,
 archive_status TEXT NOT NULL DEFAULT 'inline',
 UNIQUE(message_id,update_id)
);
CREATE INDEX revisions_inline ON message_revisions(message_id,archive_status,id);
