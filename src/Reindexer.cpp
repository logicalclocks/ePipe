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

#include "Reindexer.h"

#include "tables/ProjectTable.h"
#include "tables/INodeTable.h"
#include "tables/DatasetTable.h"
#include "tables/XAttrTable.h"

struct DatasetInodes {
  Int64 mDatasetId;
  int mTotalNumberOfInodes;

  DatasetInodes(Int64 datasetId, int totalInodes) {
    mDatasetId = datasetId;
    mTotalNumberOfInodes = totalInodes;
  }

  bool operator<(const DatasetInodes& o) const {
    return (mTotalNumberOfInodes < o.mTotalNumberOfInodes);
  }
};

struct DatasetInfo{
  int mProjectId;
  std::string mName;
  DatasetInfo(){
    
  }
  DatasetInfo(int projectId, std::string name){
    mProjectId = projectId;
    mName = name;
  }
};

typedef std::vector<DatasetInodes> DatasetInodesVec;

typedef boost::unordered_map<Int64, DatasetInfo> DatasetInfoMap;

Reindexer::Reindexer(Ndb* hops_connection, Ndb* hopsworks_connection,
        const HttpClientConfig elastic_client_config, const std::string search_index, int
        elastic_batch_size, int elastic_issue_time, int lru_cap)
: mHopsConnection(hops_connection), mHopsworksConnection(hopsworks_connection),
  mSearchIndex(search_index), mLRUCap(lru_cap) {
  mElasticSearch = new ProjectsElasticSearch(elastic_client_config, elastic_issue_time,
          elastic_batch_size, false, std::vector<MConn>{MConn()});
}

void Reindexer::run() {
  ptime start = Utils::getCurrentTime();
  mElasticSearch->start();

  Ndb* metaConn = mHopsworksConnection;
  Ndb* conn = mHopsConnection;

  ProjectTable projectsTable(mLRUCap);
  INodeTable inodesTable(mLRUCap);
  DatasetTable datasetsTable(mLRUCap);

  int projects = 0;
  int nonExistentProject = 0;
  int totalDatasets = 0;
  DatasetInfoMap dsInfoMap;

  projectsTable.getAll(metaConn);
  INodeRow projectsInode = inodesTable.getProjectsInode(conn);
  while (projectsTable.next()) {
    ProjectRow project = projectsTable.currRow();
    projects++;
    //assumption is project dirs have parentId = partitionId
    INodeRow projectInode = inodesTable.get(conn, projectsInode.mId, project.mProjectName, projectsInode.mId);
    if (project.mProjectName != projectInode.mName || projectsInode.mId != projectInode.mParentId) {
      LOG_WARN("Project [" << project.mId << ", " << project.mProjectName
              << "] doesn't have an inode ");
      nonExistentProject++;
      continue;
    }
    eBulk projectBulk;
    projectBulk.push(projectInode.mId, Utils::getCurrentTime(), project.to_upsert_json(mSearchIndex, projectInode.mId));
    mElasticSearch->addData(projectBulk);

    DatasetVec projectDatasets = datasetsTable.getByProjectId(metaConn, project.mId);
    for (DatasetVec::iterator datasetIt = projectDatasets.begin(); datasetIt != projectDatasets.end(); ++datasetIt) {
      DatasetRow dataset = *datasetIt;
      if (!dataset.isIndexed(project.mProjectName)) {
        LOG_INFO("Skip Dataset " << dataset.mDatasetName << ": not indexed");
        continue;
      }

      //assumption is dataset dirs have parentId = partitionId
      INodeRow datasetInode = inodesTable.get(conn, projectInode.mId, dataset.mDatasetName, projectInode.mId);
      // Live indexing follows hdfs_metadata_log, which HopsFS writes only for meta-enabled datasets.
      if (datasetInode.mName != dataset.mDatasetName || !datasetInode.mMetaEnabled) {
        LOG_INFO("Skip Dataset " << dataset.mDatasetName << ": no directory with metadata enabled");
        continue;
      }

      eBulk bulk;
      bulk.push(datasetInode.mId, Utils::getCurrentTime(), dataset.to_upsert_json(mSearchIndex, datasetInode.mId));
      // The same document, with what the directory holds: its name, owner and modification time.
      bulk.push(datasetInode.mId, Utils::getCurrentTime(), inodesTable.withOwner(conn, datasetInode)
          .to_create_json(mSearchIndex, datasetInode.mId, dataset.mProjectId));
      mElasticSearch->addData(bulk);

      dsInfoMap[datasetInode.mId] = DatasetInfo(dataset.mProjectId, dataset.mDatasetName);
      totalDatasets++;
    }
  }
  LOG_INFO((projects - nonExistentProject) << " Projects added, " << nonExistentProject << " project don't exist");

  LOG_INFO(totalDatasets << " Datasets added");

  int datasets = 0;
  int totalInodes = 0;

  DatasetInodesVec datasetStats;

  ULSet inodesWithXAttrs;
  ULSet datasetInodeIds;

  for (DatasetInfoMap::iterator mapIt = dsInfoMap.begin(); mapIt != dsInfoMap.end(); ++mapIt) {
    Int64 datasetInodeId = mapIt->first;
    int projectId = mapIt->second.mProjectId;
    LOG_INFO("Copy Dataset " << mapIt->second.mName  << " [" << datasetInodeId << "]");

    datasetInodeIds.insert(datasetInodeId);
    int datasetInodes = copyFiles(inodesTable, datasetInodeId, projectId, inodesWithXAttrs);
    totalInodes += datasetInodes;
    datasetStats.push_back(DatasetInodes(datasetInodeId, datasetInodes));
    datasets++;
    LOG_INFO("Dataset[" << datasetInodeId << "] " << datasets << "/" << totalDatasets
            << " added with " << datasetInodes << " files/directories");
  }

  LOG_INFO(datasets << " Datasets added with " << totalInodes << " files/directories");

  std::sort(datasetStats.begin(), datasetStats.end());

  LOG_INFO("Datasets sorted with total number of files..");
  for (DatasetInodesVec::iterator it = datasetStats.begin(); it != datasetStats.end(); ++it) {
    DatasetInodes dsi = *it;
    LOG_INFO("Dataset [ " << dsi.mDatasetId << ", " << dsInfoMap[dsi.mDatasetId].mName << " ] has " << dsi.mTotalNumberOfInodes << " files/dirs.");
  }

  copyXAttrs(inodesWithXAttrs, datasetInodeIds);

  mElasticSearch->shutdown();
  mElasticSearch->waitToFinish();
  LOG_INFO((projects + datasets + totalInodes - nonExistentProject) << " documents were added to Elasticsearch "
          << "(" << (projects - nonExistentProject) << " projects, " << datasets << " datasets, " << totalInodes << " files/dirs)");
  LOG_INFO("Reindexing done in " << Utils::getTimeDiffInMilliseconds(start, Utils::getCurrentTime()) << " msec");
}

void Reindexer::runDataset(Int64 datasetInodeId, int projectId) {
  INodeTable inodesTable(mLRUCap);
  INodeRow datasetInode = inodesTable.getByInodeId(mHopsConnection, datasetInodeId);
  // Without metadata on, HopsFS logs none of the dataset's changes and its documents would go stale.
  if (datasetInode.mId != datasetInodeId || !datasetInode.mMetaEnabled) {
    return;
  }
  ptime start = Utils::getCurrentTime();
  mElasticSearch->start();
  eBulk bulk;
  bulk.push(datasetInode.mId, Utils::getCurrentTime(),
      datasetInode.to_create_json(mSearchIndex, datasetInodeId, projectId));
  mElasticSearch->addData(bulk);
  ULSet inodesWithXAttrs;
  int files = copyFiles(inodesTable, datasetInodeId, projectId, inodesWithXAttrs);
  ULSet datasetInodeIds;
  datasetInodeIds.insert(datasetInodeId);
  copyXAttrs(inodesWithXAttrs, datasetInodeIds);
  mElasticSearch->shutdown();
  mElasticSearch->waitToFinish();
  LOG_INFO("Dataset " << datasetInode.mName << " [" << datasetInodeId << "] indexed with the " << files
           << " files/directories already in it in " << Utils::getTimeDiffInMilliseconds(start, Utils::getCurrentTime())
           << " msec");
}

int Reindexer::copyFiles(INodeTable& inodesTable, Int64 datasetInodeId, int projectId, ULSet& inodesWithXAttrs) {
  // Each directory with the directory right below the dataset that holds it.
  std::queue<std::pair<Int64, std::string>> dirs;
  dirs.push(std::make_pair(datasetInodeId, std::string()));
  int copied = 0;
  while (!dirs.empty()) {
    Int64 dirInodeId = dirs.front().first;
    std::string topDir = dirs.front().second;
    dirs.pop();
    LOG_DEBUG("Copy Dir " << dirInodeId << " : remaining " << dirs.size() << " dirs");
    //The partition id is the parent id for all files and directories under project subtree
    INodeVec inodes = inodesTable.getByParentId(mHopsConnection, dirInodeId, dirInodeId);
    eBulk bulk;
    for (INodeVec::iterator it = inodes.begin(); it != inodes.end(); ++it) {
      INodeRow inode = *it;
      inode.mTopDir = dirInodeId != datasetInodeId ? topDir : inode.mIsDir ? inode.mName : "";
      if (inode.mIsDir) {
        dirs.push(std::make_pair(inode.mId, inode.mTopDir));
      }
      if (inode.has_xattrs()) {
        inodesWithXAttrs.insert(inode.mId);
      }
      bulk.push(inode.mId, Utils::getCurrentTime(), inode.to_create_json(mSearchIndex, datasetInodeId, projectId));
      copied++;
    }
    mElasticSearch->addData(bulk);
  }
  return copied;
}

void Reindexer::copyXAttrs(const ULSet& inodesWithXAttrs, const ULSet& datasetInodeIds) {
  XAttrTable xAttrTable;
  int numXAttrs = 0;
  int nonExistentXAttrs = 0;
  int nonExistentXAttrsForDatasets = 0;
  for (ULSet::const_iterator it = inodesWithXAttrs.begin(); it != inodesWithXAttrs.end(); ++it) {
    Int64 inodeId = *it;
    eBulk bulk;
    XAttrVec xattrs = xAttrTable.getByInodeId(mHopsConnection, inodeId);
    bool tagged = false;
    for (XAttrVec::iterator xit = xattrs.begin(); xit != xattrs.end(); ++xit) {
      XAttrRow xAttrRow = *xit;
      if (xAttrRow.mInodeId == inodeId && isTagXAttr(xAttrRow.mNamespace, xAttrRow.mName)) {
        tagged = true;
      } else if (xAttrRow.mInodeId == inodeId) {
        bulk.push(xAttrRow.mInodeId, Utils::getCurrentTime(), xAttrRow.to_upsert_json(mSearchIndex));
      } else if (datasetInodeIds.find(inodeId) == datasetInodeIds.end()) {
        LOG_WARN("XAttrs doesn't exists for [" << inodeId << "] - " << xAttrRow.to_string());
        nonExistentXAttrs++;
      } else {
        LOG_DEBUG("Dataset [" << inodeId << "] does not have Xattrs attached");
        nonExistentXAttrsForDatasets++;
      }
      numXAttrs++;
    }
    mElasticSearch->addData(bulk);
    if (tagged) {
      eBulk tagsBulk;
      tagsBulk.push(inodeId, Utils::getCurrentTime(), tagsUpdateJson(mSearchIndex, inodeId, xattrs));
      mElasticSearch->addData(tagsBulk);
    }
  }
  LOG_INFO((numXAttrs - nonExistentXAttrs - nonExistentXAttrsForDatasets) << " XAttrs added, "
  << nonExistentXAttrs << " doesn't exists");
}

Reindexer::~Reindexer() {
  delete mElasticSearch;
}

