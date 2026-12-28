-- Bound the lookup to this chat's album and this administrator's choices.
CREATE INDEX messages_album_copies ON messages(source_chat,media_group,admin_id)
  WHERE media_group IS NOT NULL;
CREATE INDEX callback_album_choices ON callback_actions(user_id,actor_id,thread_id,version)
  WHERE kind='album_recall';
