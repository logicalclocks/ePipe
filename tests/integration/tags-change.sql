-- Outside Hopsworks, as anyone who may write the file can: tag.owner added, tag.classification removed.
INSERT INTO hdfs_xattrs (inode_id, namespace, name, value, num_parts, `index`) VALUES
  (61, 0, 'tag.owner', '{"schema_id":6,"value":"\\"ana\\""}', 1, 0);
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (60, 61, 2, 1, 0, 'tag.owner', 10, 60, 60, 'deck.pptx');
DELETE FROM hdfs_xattrs WHERE inode_id = 61 AND name = 'tag.classification';
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (60, 61, 3, 1, 0, 'tag.classification', 13, 60, 60, 'deck.pptx');
