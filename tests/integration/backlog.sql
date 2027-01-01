-- 300 files f1000.csv to f1299.csv in /Projects/demo/ds, each with size equal to its id, and the
-- log HopsFS writes for them while ePipe is down: an add and an update each, and a delete for
-- every tenth file, which is gone.
USE hops;
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled)
WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i + 1 FROM n WHERE i < 1299)
SELECT 4, 4, CONCAT('f', i, '.csv'), i, 2, 2, i, 0, 0, 0, 3, 0 FROM n WHERE i % 10 != 0;

INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
WITH RECURSIVE n(i) AS (SELECT 1000 UNION ALL SELECT i + 1 FROM n WHERE i < 1299)
SELECT 4, i, 1, -1, -1, '-1', 0, 4, 4, CONCAT('f', i, '.csv') FROM n
UNION ALL SELECT 4, i, 2, -1, -1, '-1', 2, 4, 4, CONCAT('f', i, '.csv') FROM n
UNION ALL SELECT 4, i, 3, -1, -1, '-1', 1, 4, 4, CONCAT('f', i, '.csv') FROM n WHERE i % 10 = 0;
