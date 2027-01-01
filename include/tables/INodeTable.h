/*
 * This file is part of ePipe
 * Copyright (C) 2019, Logical Clocks AB. All rights reserved
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 59 Temple Place - Suite 330, Boston, MA  02111-1307, USA.
 */

#ifndef INODETABLE_H
#define INODETABLE_H

#include "DBTable.h"
#include "UserTable.h"
#include "GroupTable.h"
#include "FsMutationsLogTable.h"
#include "DocType.h"
#include "Cache.h"
#include <boost/algorithm/string/case_conv.hpp>

// Where an inode is in its dataset.
struct Place {
  // The directory right below the dataset that holds it: in a project's Users dataset, the member whose home it is.
  // Empty for the dataset itself and for a file in the dataset's root.
  std::string mTopDir;
  // Its name, or that of a directory between it and the dataset, starts with a dot.
  bool mHidden = false;
};

struct INodeRow {
  Int64 mParentId = DONT_EXIST_INT64();
  std::string mName;
  Int64 mPartitionId = DONT_EXIST_INT64();
  Int64 mId = DONT_EXIST_INT64();
  Int64 mSize = 0;
  // Milliseconds since the epoch.
  Int64 mModificationTime = 0;
  int mUserId = 0;
  int mGroupId = 0;
  std::string mUserName;
  std::string mGroupName;

  int mLogicalTime = 0;
  FsOpType mOperation = FsAdd;
  bool mIsDir = false;
  Int8 mNumUserXAttrs = 0;
  Int8 mNumSysXAttrs = 0;
  // HopsFS logs mutations under a dataset directory only while this is set.
  bool mMetaEnabled = false;
  // HopsFS logs a file when it is closed, and logs nothing when one still being written is deleted.
  bool mUnderConstruction = false;
  Place mPlace;

  bool hasHiddenName() const {
    return !mName.empty() && mName[0] == '.';
  }

  bool has_xattrs() const {
    return mNumUserXAttrs > 0 ||  mNumSysXAttrs > 0;
  }

  // What follows the last dot, lower case; none for a directory or for a name such as .bashrc.
  std::string extension() const {
    std::string::size_type dot = mName.rfind('.');
    if (mIsDir || dot == std::string::npos || dot == 0 || dot + 1 == mName.size()) {
      return "";
    }
    return boost::algorithm::to_lower_copy(mName.substr(dot + 1));
  }
  
  static std::string to_delete_json(std::string index, Int64 inodeId) {
    rapidjson::StringBuffer sbOp;
    rapidjson::Writer<rapidjson::StringBuffer> opWriter(sbOp);

    opWriter.StartObject();

    // update could be used and set operation to delete instead of add
    opWriter.String("delete");
    opWriter.StartObject();

    opWriter.String("_id");
    opWriter.Int64(inodeId);
    opWriter.String("_index");
    opWriter.String(index.c_str());

    opWriter.EndObject();

    opWriter.EndObject();

    return sbOp.GetString();
  }

  std::string to_create_json(std::string index, Int64 datasetId, int projectId) {
    std::stringstream out;
    rapidjson::StringBuffer sbOp;
    rapidjson::Writer<rapidjson::StringBuffer> opWriter(sbOp);

    opWriter.StartObject();

    opWriter.String("update");
    opWriter.StartObject();

    opWriter.String("_id");
    opWriter.Int64(mId);
    opWriter.String("_index");
    opWriter.String(index.c_str());

    opWriter.EndObject();

    opWriter.EndObject();

    out << sbOp.GetString() << std::endl;

    rapidjson::StringBuffer sbDoc;
    rapidjson::Writer<rapidjson::StringBuffer> docWriter(sbDoc);

    docWriter.StartObject();
    docWriter.String("doc");
    docWriter.StartObject();

    if(mId == datasetId){
      docWriter.String("doc_type");
      docWriter.String(DOC_TYPE_DATASET);
    }else{
      docWriter.String("doc_type");
      docWriter.String(DOC_TYPE_INODE);
    }

    docWriter.String("parent_id");
    docWriter.Int64(mParentId);

    docWriter.String("partition_id");
    docWriter.Int64(mPartitionId);

    docWriter.String("dataset_id");
    docWriter.Int64(datasetId);

    docWriter.String("project_id");
    docWriter.Int(projectId);

    docWriter.String("name");
    docWriter.String(mName.c_str());

    docWriter.String("operation");
    docWriter.Int(mOperation);

    docWriter.String("timestamp");
    docWriter.Int(mLogicalTime);

    docWriter.String("size");
    docWriter.Int64(mSize);

    docWriter.String("modification_time");
    docWriter.Int64(mModificationTime);

    docWriter.String("is_dir");
    docWriter.Bool(mIsDir);

    // An empty extension is written too, so an update replaces the one of a renamed file.
    docWriter.String("extension");
    docWriter.String(extension().c_str());

    docWriter.String("top_dir");
    docWriter.String(mPlace.mTopDir.c_str());

    docWriter.String("hidden");
    docWriter.Bool(mPlace.mHidden);

    docWriter.String("user");
    docWriter.String(mUserName.c_str());


    docWriter.String("group");
    docWriter.String(mGroupName.c_str());

    docWriter.EndObject();

    docWriter.String("doc_as_upsert");
    docWriter.Bool(true);

    docWriter.EndObject();

    out << sbDoc.GetString() << std::endl;
    return out.str();
  }
};

typedef boost::unordered_map<Int64, INodeRow> INodeMap;
typedef std::vector<INodeRow> INodeVec;

// The hash part of the UNIQUE KEY inode_id_unique (id) that HopsFS 3.4.3.3 adds.
// HopsFS keeps the older non-unique inode_idx only until every NameNode uses it.
#define INODE_ID_UNIQUE_INDEX "inode_id_unique$unique"
#define INODE_ID_INDEX "inode_idx"

/*
 * The dataset that holds each directory and the directory's place in it. The readers share it, since a directory that
 * moves changes both for every directory below. Whenever it holds a directory it also holds
 * each one between that and the dataset, so a change of an inode it does not hold leaves it right; that is why it is
 * emptied when full instead of dropping single entries.
 */
class PlaceCache {
public:
  PlaceCache(int capacity, const char* prefix) : mCapacity(std::max(1, capacity)), mChanges(0) {
  }

  boost::optional<Place> get(Int64 directoryId, Int64 datasetId) {
    boost::lock_guard<boost::mutex> guard(mLock);
    auto it = mDirectories.find(directoryId);
    if (it == mDirectories.end() || it->second.first != datasetId) {
      return boost::none;
    }
    return it->second.second;
  }

  Uint64 changes() {
    boost::lock_guard<boost::mutex> guard(mLock);
    return mChanges;
  }

  // Keeps the directories of one way up, unless the cache was emptied or an inode left its place since changes() gave `changes`, before the
  // way up was read.
  void put(const std::vector<std::pair<Int64, Place>>& directories, Int64 datasetId, Uint64 changes) {
    boost::lock_guard<boost::mutex> guard(mLock);
    if (changes != mChanges) {
      return;
    }
    if (mDirectories.size() + directories.size() > mCapacity) {
      // `directories` may end below one that was cached, so without that one it is not kept either.
      clear();
      return;
    }
    for (const std::pair<Int64, Place>& directory : directories) {
      mDirectories[directory.first] = std::make_pair(datasetId, directory.second);
    }
  }

  // Called for each logged change of an inode's place, before any later row is read. An Add is one too: a directory
  // moved in from where HopsFS logs nothing.
  void placeChanged(Int64 inodeId, bool added) {
    boost::lock_guard<boost::mutex> guard(mLock);
    // A new file's Add must not keep the ways up being read from being kept.
    if (!added) {
      mChanges++;
    }
    if (mDirectories.find(inodeId) != mDirectories.end()) {
      clear();
    }
  }

  void forgetAll() {
    boost::lock_guard<boost::mutex> guard(mLock);
    clear();
  }

private:
  // A change, since a way up being read may end at a directory that was cached.
  void clear() {
    mDirectories.clear();
    mChanges++;
  }

  const size_t mCapacity;
  boost::mutex mLock;
  boost::unordered_map<Int64, std::pair<Int64, Place>> mDirectories;
  Uint64 mChanges;
};

class INodeTable : public DBTable<INodeRow> {
public:

  INodeTable(int lru_cap) : DBTable("hdfs_inodes"), mUsersTable(lru_cap),
  mGroupsTable(lru_cap), mPlaces(CacheSingleton<PlaceCache>::getInstance(lru_cap, "Place")) {
    addColumn("parent_id");
    addColumn("name");
    addColumn("partition_id");
    addColumn("id");
    addColumn("size");
    addColumn("user_id");
    addColumn("group_id");
    addColumn("logical_time");
    addColumn("is_dir");
    addColumn("num_user_xattrs");
    addColumn("num_sys_xattrs");
    addColumn("meta_enabled");
    addColumn("modification_time");
    addColumn("under_construction");
  }

  INodeRow getRow(NdbRecAttr* values[]) {
    INodeRow row;
    row.mParentId = values[0]->int64_value();
    row.mName = get_string(values[1]);
    row.mPartitionId = values[2]->int64_value();
    row.mId = values[3]->int64_value();
    row.mSize = values[4]->int64_value();
    row.mUserId = values[5]->int32_value();
    row.mGroupId = values[6]->int32_value();
    row.mLogicalTime = values[7]->int32_value();
    row.mIsDir = values[8]->int8_value() == 1;
    row.mNumUserXAttrs = values[9]->int8_value();
    row.mNumSysXAttrs = values[10]->int8_value();
    row.mMetaEnabled = values[11]->isNULL() == 0 && values[11]->int8_value() == 1;
    row.mModificationTime = values[12]->isNULL() == 0 ? values[12]->int64_value() : 0;
    row.mUnderConstruction = values[13]->isNULL() == 0 && values[13]->int8_value() == 1;
    return row;
  }

  INodeVec getByParentId(Ndb* connection, Int64 parentId, Int64 partitionId){
    AnyMap key;
    key[0] = parentId;
    key[2] = partitionId;
    INodeVec inodes = doRead(connection, "c1", key, partitionId);
    for (INodeRow& inode : inodes) {
      inode.mUserName = mUsersTable.get(connection, inode.mUserId).mName;
      inode.mGroupName = mGroupsTable.get(connection, inode.mGroupId).mName;
    }
    return inodes;
  }

  // The place of what a directory of the dataset, or the dataset itself, holds; `directory` is that one's own place.
  static Place placeIn(const Place& directory, bool isDataset, const INodeRow& inode) {
    Place place;
    place.mTopDir = !isDataset ? directory.mTopDir : inode.mIsDir ? inode.mName : std::string();
    place.mHidden = directory.mHidden || inode.hasHiddenName();
    return place;
  }

  // None when the inode is not in the dataset.
  boost::optional<Place> place(Ndb* connection, const INodeRow& inode, Int64 datasetId) {
    if (inode.mId == datasetId) {
      return Place();
    }
    Uint64 changes = mPlaces.changes();
    std::vector<INodeRow> wayUp;
    boost::optional<Place> above;
    Int64 id = inode.mParentId;
    while (id != datasetId) {
      above = mPlaces.get(id, datasetId);
      if (above) {
        break;
      }
      INodeRow dir = getByInodeId(connection, id);
      // HopsFS's own path depth limit; a longer way up means a broken chain.
      if (dir.mId != id || wayUp.size() >= 1000) {
        return boost::none;
      }
      wayUp.push_back(dir);
      id = dir.mParentId;
    }
    std::vector<std::pair<Int64, Place>> directories;
    for (auto dir = wayUp.rbegin(); dir != wayUp.rend(); ++dir) {
      above = placeIn(above.get_value_or(Place()), !above, *dir);
      directories.push_back(std::make_pair(dir->mId, *above));
    }
    if (!directories.empty()) {
      mPlaces.put(directories, datasetId, changes);
    }
    return placeIn(above.get_value_or(Place()), !above, inode);
  }

  INodeRow withOwner(Ndb* connection, INodeRow row) {
    row.mUserName = mUsersTable.get(connection, row.mUserId).mName;
    row.mGroupName = mGroupsTable.get(connection, row.mGroupId).mName;
    return row;
  }

  //quite expensive - use rarely - used to get the Projects inode
  INodeRow getByParentIdFilterByName(Ndb* connection, Int64 parentId, std::string name){
    AnyMap key;
    key[0] = parentId;
    INodeVec inodes = doRead(connection, "pidex", key);
    INodeVec results;
    INodeRow inode;
    for(INodeVec::iterator it = inodes.begin(); it!=inodes.end(); ++it){
      INodeRow row = *it;
      if(row.mName == name) {
        inode = row;
        break;
      }
    }
    if(inode.mName == name) {
      inode.mUserName = mUsersTable.get(connection, inode.mUserId).mName;
      inode.mGroupName = mGroupsTable.get(connection, inode.mGroupId).mName;
    }
    return inode;
  }

  // The inodes that exist, without the names of their users and groups.
  INodeMap getByInodeIds(Ndb* connection, const std::vector<Int64>& ids) {
    INodeMap result;
    if (ids.empty()) {
      return result;
    }
    if (!hasUniqueIdIndex(connection)) {
      for (Int64 id : ids) {
        INodeRow row = getByInodeId(connection, id);
        if (row.mId == id) {
          result[id] = row;
        }
      }
      return result;
    }
    AnyVec keys;
    for (Int64 id : ids) {
      AnyMap key;
      key[3] = id;
      keys.push_back(key);
    }
    for (const INodeRow& row : doReadByUniqueIndex(connection, INODE_ID_UNIQUE_INDEX, keys)) {
      result[row.mId] = row;
    }
    return result;
  }

  // A point lookup when inode_id_unique exists, otherwise a scan of every partition.
  INodeRow getByInodeId(Ndb* connection, Int64 inodeId) {
    AnyMap key;
    key[3] = inodeId;
    INodeVec inodes = hasUniqueIdIndex(connection) ? doReadByUniqueIndex(connection, INODE_ID_UNIQUE_INDEX, key)
                                                   : doRead(connection, INODE_ID_INDEX, key);
    INodeRow row;
    if (inodes.size() > 1) {
      LOG_ERROR("INodeId must be unique, got " << inodes.size()
              << " rows for InodeId " << inodeId);
      return row;
    }

    if (inodes.size() == 1) {
      row = inodes[0];
      row.mUserName = mUsersTable.get(connection, row.mUserId).mName;
      row.mGroupName = mGroupsTable.get(connection, row.mGroupId).mName;
    }

    return row;
  }

  INodeRow get(Ndb* connection, Int64 parentId, std::string name, Int64 partitionId) {
    AnyMap a;
    a[0] = parentId;
    a[1] = name;
    a[2] = partitionId;
    return DBTable<INodeRow>::doRead(connection, a);
  }

  INodeVec get(Ndb* connection, AnyVec& pks){
    INodeVec inodes = doRead(connection, pks);
    return inodes;
  }

  INodeMap get(Ndb* connection, Fmq* data_batch) {
    AnyVec anyVec;
    boost::unordered_map<Int64, FsMutationRow> mutationsByInode;
    for (Fmq::iterator it = data_batch->begin(); it != data_batch->end(); ++it) {
      FsMutationRow row = *it;
      if (!row.requiresReadingINode() || !row.isINodeOperation()) {
        continue;
      }
      mutationsByInode[row.mInodeId] = row;

      AnyMap pk;
      pk[0] = row.getParentId();
      pk[1] = row.getINodeName();
      pk[2] = row.getPartitionId();
      anyVec.push_back(pk);
    }

    INodeVec inodes = doRead(connection, anyVec);
    // A row that is not there comes back empty.
    inodes.erase(std::remove_if(inodes.begin(), inodes.end(), [&](const INodeRow& row) {
      return mutationsByInode.find(row.mId) == mutationsByInode.end();
    }), inodes.end());

    UISet user_ids, group_ids;
    for (INodeVec::iterator it = inodes.begin(); it != inodes.end(); ++it) {
      INodeRow row = *it;
      user_ids.insert(row.mUserId);
      group_ids.insert(row.mGroupId);
    }

    mUsersTable.updateUsersCache(connection, user_ids);
    mGroupsTable.updateGroupsCache(connection, group_ids);

    INodeMap result;

    for (INodeVec::iterator it = inodes.begin(); it != inodes.end(); ++it) {
      INodeRow row = *it;
      FsMutationRow fsrow = mutationsByInode[row.mId];
      row.mLogicalTime = fsrow.mLogicalTime;
      row.mOperation = fsrow.mOperation;
      row.mUserName = mUsersTable.get(connection, row.mUserId).mName;
      row.mGroupName = mGroupsTable.get(connection, row.mGroupId).mName;
      result[row.mId] = row;
    }
    return result;
  }

  INodeRow currRow(Ndb* connection) {
    INodeRow row = DBTable<INodeRow>::currRow();
    row.mUserName = mUsersTable.get(connection, row.mUserId).mName;
    row.mGroupName = mGroupsTable.get(connection, row.mGroupId).mName;
    return row;
  }

  INodeRow getProjectsInode(Ndb* connection) {
    return getByParentIdFilterByName(connection, 1, "Projects");
  }

private:
  bool hasUniqueIdIndex(Ndb* connection) {
    if (!mHasUniqueIdIndex) {
      // The schema upgrade swallows a failed build of inode_id_unique, so it may be missing.
      mHasUniqueIdIndex = hasIndex(connection, INODE_ID_UNIQUE_INDEX);
      LOG_INFO("hdfs_inodes lookups by id use " << (mHasUniqueIdIndex.get() ? INODE_ID_UNIQUE_INDEX : INODE_ID_INDEX));
    }
    return mHasUniqueIdIndex.get();
  }

  UserTable mUsersTable;
  GroupTable mGroupsTable;
  PlaceCache& mPlaces;
  boost::optional<bool> mHasUniqueIdIndex;

};
#endif /* INODETABLE_H */

