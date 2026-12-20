-- /Projects/demo/tagged holds deck.pptx with a per-schema tag, a legacy tags array naming that
-- schema and another, a plain xattr, and a per-schema tag that is not an envelope.
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled, modification_time, num_user_xattrs)
VALUES (3, 3, 'tagged', 60, 2, 2, 0, 0, 1, 0, 0, 1, 1700000000600, 0),
       (60, 60, 'deck.pptx', 61, 2, 2, 11, 0, 0, 0, 1, 0, 1700000000601, 4);
INSERT INTO hdfs_xattrs (inode_id, namespace, name, value, num_parts, `index`) VALUES
  (61, 0, 'tag.classification', '{"schema_id":5,"value":"{\\"level\\":\\"restricted\\"}"}', 1, 0),
  (61, 0, 'tags', '[{"key":"classification","value":"old"},{"key":"owner","value":"\\"jim\\""}]', 1, 0),
  (61, 0, 'tag.broken', 'not an envelope', 1, 0),
  (61, 0, 'note', '{"a":1}', 1, 0);
