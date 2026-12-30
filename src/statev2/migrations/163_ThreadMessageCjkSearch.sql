ALTER TABLE orchestration_v2_projection_messages ADD COLUMN cjk_bigrams TEXT;
CREATE VIRTUAL TABLE orchestration_v2_message_cjk_search USING fts5(
      text,
      content = '',
      contentless_delete = 1,
      tokenize = 'unicode61'
    )
  ;
