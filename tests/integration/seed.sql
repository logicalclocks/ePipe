-- /Projects/demo/ds holding café.csv (Latin-1 name) and data.csv, as HopsFS and
-- Hopsworks lay them out. Below depth 1, partition_id is the parent's id.
-- Around it, datasets ePipe must not index: the training datasets of demo, its
-- feature store database in the Hive warehouse, and Logs, which has metadata off.
USE hops;
-- HopsFS's storage info after a format: its block pool is BP-1-127.0.0.1-1700000000000.
INSERT INTO hdfs_variables (id, value) VALUES (4, X'14FFFFFFC9140000038F16094349442D6974657374150000018BCFE56800161C42502D312D3132372E302E302E312D3137303030303030303030303016094E414D455F4E4F4445');
INSERT INTO hdfs_users (id, name) VALUES (1, 'hdfs'), (2, 'demo__meb10000');
INSERT INTO hdfs_groups (id, name) VALUES (1, 'hdfs'), (2, 'demo__ds');
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time, meta_enabled)
VALUES (0, 0, '', 1, 1, 1, 0, 1, 1, 0, 0, 0),
       (7, 1, 'Projects', 2, 1, 1, 0, 0, 1, 0, 0, 0),
       (2, 2, 'demo', 3, 2, 2, 0, 1, 1, 0, 0, 0),
       (3, 3, 'ds', 4, 2, 2, 0, 0, 1, 0, 0, 1),
       (4, 4, 'café.csv', 5, 2, 2, 1234, 0, 0, 0, 1, 0),
       (4, 4, 'data.csv', 6, 2, 2, 99, 0, 0, 0, 1, 0),
       (3, 3, 'demo_Training_Datasets', 7, 2, 2, 0, 0, 1, 0, 0, 1),
       (7, 7, 'td.csv', 8, 2, 2, 10, 0, 0, 0, 1, 0),
       (7, 7, 'td_2.csv', 16, 2, 2, 10, 0, 0, 0, 1, 0),
       (3, 1, 'apps', 9, 1, 1, 0, 0, 1, 0, 0, 0),
       (9, 9, 'hive', 10, 1, 1, 0, 0, 1, 0, 0, 0),
       (10, 10, 'warehouse', 11, 1, 1, 0, 0, 1, 0, 0, 0),
       (11, 11, 'demo_featurestore.db', 12, 2, 2, 0, 0, 1, 0, 0, 1),
       (12, 12, 'part-0.parquet', 13, 2, 2, 10, 0, 0, 0, 1, 0),
       (3, 3, 'Logs', 14, 2, 2, 0, 0, 1, 0, 0, 0),
       (14, 14, 'run.log', 15, 2, 2, 10, 0, 0, 0, 1, 0);
UPDATE hdfs_inodes SET modification_time = 1700000000123 WHERE id = 5;
-- Written before ePipe starts, so only startup recovery can pick it up.
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 6, 1, 4, 4, 'data.csv', 0, 4, 4, 'data.csv');

USE hopsworks;
INSERT INTO users (uid, username, password, email, max_num_projects, salt)
VALUES (10000, 'meb10000', 'x', 'admin@hopsworks.ai', 10, '');
INSERT INTO project (id, projectname, username, description, namespace)
VALUES (119, 'demo', 'admin@hopsworks.ai', NULL, 'demo');
-- dstype 2 is DatasetType.FEATURESTORE. 'gone' has no directory left.
INSERT INTO dataset (id, inode_name, projectId, description, public_ds, searchable, dstype)
VALUES (1001, 'ds', 119, 'a dataset', 0, 1, 0),
       (1002, 'demo_Training_Datasets', 119, 'training datasets', 0, 1, 0),
       (1003, 'demo_featurestore.db', 119, 'feature store', 0, 1, 2),
       (1004, 'Logs', 119, 'logs', 0, 0, 0),
       (1005, 'gone', 119, 'deleted directory', 0, 1, 0);
