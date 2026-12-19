-- /Projects/demo/ds holding café.csv (Latin-1 name) and data.csv, as HopsFS and
-- Hopsworks lay them out. Below depth 1, partition_id is the parent's id.
USE hops;
INSERT INTO hdfs_users (id, name) VALUES (1, 'hdfs'), (2, 'demo__meb10000');
INSERT INTO hdfs_groups (id, name) VALUES (1, 'hdfs'), (2, 'demo__ds');
INSERT INTO hdfs_inodes (partition_id, parent_id, name, id, user_id, group_id, size, quota_enabled, is_dir, under_construction, logical_time)
VALUES (0, 0, '', 1, 1, 1, 0, 1, 1, 0, 0),
       (7, 1, 'Projects', 2, 1, 1, 0, 0, 1, 0, 0),
       (2, 2, 'demo', 3, 2, 2, 0, 1, 1, 0, 0),
       (3, 3, 'ds', 4, 2, 2, 0, 0, 1, 0, 0),
       (4, 4, 'café.csv', 5, 2, 2, 1234, 0, 0, 0, 1),
       (4, 4, 'data.csv', 6, 2, 2, 99, 0, 0, 0, 1);
-- Written before ePipe starts, so only startup recovery can pick it up.
INSERT INTO hdfs_metadata_log (dataset_id, inode_id, logical_time, pk1, pk2, pk3, operation, inode_partition_id, inode_parent_id, inode_name)
VALUES (4, 6, 1, 4, 4, 'data.csv', 0, 4, 4, 'data.csv');

USE hopsworks;
INSERT INTO users (uid, username, password, email, max_num_projects, salt)
VALUES (10000, 'meb10000', 'x', 'admin@hopsworks.ai', 10, '');
INSERT INTO project (id, projectname, username, description, namespace)
VALUES (119, 'demo', 'admin@hopsworks.ai', NULL, 'demo');
INSERT INTO dataset (id, inode_name, projectId, description, public_ds)
VALUES (1001, 'ds', 119, 'a dataset', 0);
