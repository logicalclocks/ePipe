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

#include "FsMutationsDataReader.h"
#include "HopsworksOpsLogTailer.h"

FsMutationsDataReader::FsMutationsDataReader(MConn connection, const bool hopsworks, const int lru_cap, const std::string search_index,
    SubtreeWalker* walker)
: NdbDataReader<FsMutationRow, MConn>(connection, hopsworks), mInodesTable(lru_cap), mDatasetTable(lru_cap), mProjectTable(lru_cap), mSearchIndex(search_index), mWalker(walker) {
  DatasetProjectSCache::getInstance(lru_cap, "DatasetProjectCache");
}

void FsMutationsDataReader::processAddedandDeleted(Fmq* data_batch, eBulk&
bulk) {
  INodeMap inodes = mInodesTable.get(mNdbConnection.hopsConnection, data_batch);
  XAttrMap xattrs = mXAttrTable.get(mNdbConnection.hopsConnection, data_batch);
  INodeRow projectsInode = mInodesTable.getProjectsInode(mNdbConnection.hopsConnection);
  DatasetProjects projects;
  if (mHopsworksEnabled) {
    for (const FsMutationRow& row : *data_batch) {
      projectOf(row.mDatasetINodeId, projects, projectsInode);
    }
  }
  const IndexedMap indexed = getIndexed(data_batch, projects, projectsInode);
  std::vector<MovedDirectory> movedDirectories;
  createJSON(data_batch, inodes, xattrs, indexed, projects, bulk, movedDirectories);
  // Last, as this function runs again when RonDB fails it.
  for (MovedDirectory& moved : movedDirectories) {
    FsMutationRow& row = moved.mRow;
    boost::shared_ptr<WalkProgress> progress = row.mWalk;
    row.mWalk.reset();
    mWalker->directoryMoved(row.mInodeId, moved.mDatasetId, mFSLogTable.getLogRemovalHandler(row), progress);
  }
}

boost::optional<int> FsMutationsDataReader::projectOf(Int64 datasetINodeId, DatasetProjects& projects,
    const INodeRow& projectsInode) {
  DatasetProjects::iterator known = projects.find(datasetINodeId);
  if (known == projects.end()) {
    known = projects.emplace(datasetINodeId, DatasetProjectSCache::getInstance().loadDatasetFromInode(datasetINodeId,
        mNdbConnection.hopsConnection, mInodesTable, mNdbConnection.hopsworksConnection, mProjectTable, mDatasetTable,
        projectsInode)).first;
  }
  return known->second;
}

// The files of the batch that have a document now, for the rows that say nothing of it: the row of a file that left can
// come after the row of its return.
FsMutationsDataReader::IndexedMap FsMutationsDataReader::getIndexed(Fmq* data_batch, DatasetProjects& projects,
    const INodeRow& projectsInode) {
  std::vector<Int64> ids;
  for (FsMutationRow& row : *data_batch) {
    if (row.mOperation == FsDelete || row.isXAttrOperation() || (mHopsworksEnabled && !projects[row.mDatasetINodeId])) {
      ids.push_back(row.mInodeId);
    }
  }
  IndexedMap indexed;
  Directories directories;
  for (const auto& inode : mInodesTable.getByInodeIds(mNdbConnection.hopsConnection, ids)) {
    if (boost::optional<Int64> dataset = indexedDatasetOf(inode.second, directories, projects, projectsInode)) {
      indexed.emplace(inode.first, Indexed{inode.second, *dataset});
    }
  }
  return indexed;
}

// HopsFS logs a file's changes under the nearest directory above it with metadata on.
boost::optional<Int64> FsMutationsDataReader::indexedDatasetOf(INodeRow inode, Directories& directories,
    DatasetProjects& projects, const INodeRow& projectsInode) {
  for (int depth = 0; !inode.mMetaEnabled; depth++) {
    Directories::iterator above = directories.find(inode.mParentId);
    if (above == directories.end()) {
      above = directories.emplace(inode.mParentId,
          mInodesTable.getByInodeId(mNdbConnection.hopsConnection, inode.mParentId)).first;
    }
    // HopsFS's own path depth limit; a longer way up means a broken chain.
    if (above->second.mId != inode.mParentId || depth >= 1000) {
      return boost::none;
    }
    inode = above->second;
  }
  if (mHopsworksEnabled && !projectOf(inode.mId, projects, projectsInode)) {
    return boost::none;
  }
  return inode.mId;
}

void FsMutationsDataReader::createJSON(Fmq* pending, INodeMap& inodes,
    XAttrMap& xattrs, const IndexedMap& indexed, DatasetProjects& projects, eBulk& bulk,
    std::vector<MovedDirectory>& movedDirectories) {
  for (Fmq::iterator it = pending->begin(); it != pending->end(); ++it) {
    FsMutationRow row = *it;
    const IndexedMap::const_iterator document = indexed.find(row.mInodeId);
    const bool hasDocument = document != indexed.end();
    // HopsFS logs a file that is open once it is closed, and nothing when it is deleted before.
    const bool isClosed = hasDocument && !document->second.mInode.mUnderConstruction;
    // The file was outside the datasets for a while. HopsFS logs no change for its document then, so all of it is
    // written again.
    bool returned = false;
    if (mHopsworksEnabled && !projects[row.mDatasetINodeId]) {
      if (row.mWalk || (hasDocument && !row.isINodeOperation())) {
        // It moved to a dataset with a document for it, and the rows of the move decide about that.
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, "");
        continue;
      }
      if (!isClosed) {
        // Outside a project's own datasets (DatasetRow::isIndexed). Deleting rather than dropping
        // the event also removes a document an older ePipe indexed for the file.
        LOG_DEBUG("Dataset " << row.mDatasetINodeId << " is not indexed, deleting " << row.mInodeId);
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                  INodeRow::to_delete_json(mSearchIndex, row.mInodeId));
        continue;
      }
      returned = true;
    }
    if (row.isINodeOperation()) {
      if (!returned && !row.requiresReadingINode()) {
        if (!isClosed) {
          bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                  INodeRow::to_delete_json(mSearchIndex, row.mInodeId));
          continue;
        }
        returned = true;
      }

      INodeRow inode;
      if (returned) {
        inode = mInodesTable.withOwner(mNdbConnection.hopsConnection, document->second.mInode);
      } else if (inodes.find(row.mInodeId) != inodes.end()) {
        inode = inodes[row.mInodeId];
      } else {
        // Renamed since the row was written, or deleted.
        inode = mInodesTable.getByInodeId(mNdbConnection.hopsConnection, row.mInodeId);
        inode.mLogicalTime = row.mLogicalTime;
        inode.mOperation = row.mOperation;
      }
      if (inode.mId != row.mInodeId) {
        LOG_DEBUG(" Data for inode: " << row.getParentId() << ", " << row.getINodeName() << ", " << row.mInodeId
            << " was not found");
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                  INodeRow::to_delete_json(mSearchIndex, row.mInodeId));
        continue;
      }

      Int64 datasetINodeId = DONT_EXIST_INT();
      int projectId = DONT_EXIST_INT();
      if (mHopsworksEnabled) {
        datasetINodeId = returned ? document->second.mDatasetId : row.mDatasetINodeId;
        projectId = *projects[datasetINodeId];
        boost::optional<Place> place = mInodesTable.place(mNdbConnection.hopsConnection, inode, datasetINodeId);
        if (!place) {
          // It left the dataset since. HopsFS logs that for each file, and those rows decide about its document.
          bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, "");
          continue;
        }
        inode.mPlace = *place;
      }
      if (returned) {
        bulk.push(nullptr, row.mInodeId, row.mEventCreationTime, INodeRow::to_delete_json(mSearchIndex, row.mInodeId));
      }
      // A file or folder moved in from a dataset ePipe does not follow already holds xattrs, of which no xattr
      // event follows.
      if ((returned || row.mOperation != FsUpdate) && inode.has_xattrs()) {
        XAttrVec current = mXAttrTable.getByInodeId(mNdbConnection.hopsConnection, row.mInodeId);
        for (XAttrRow& x : current) {
          if (isPlainXAttr(x.mNamespace, x.mName)) {
            bulk.push(nullptr, row.mInodeId, row.mEventCreationTime, x.to_upsert_json(mSearchIndex));
          }
        }
        bulk.push(nullptr, row.mInodeId, row.mEventCreationTime, tagsUpdateJson(mSearchIndex, row.mInodeId, current));
      }
      // HopsFS logs a rename within a dataset for the directory alone, while the place of all below it changes.
      bool walk = mHopsworksEnabled && (returned || row.mOperation == FsRename) && inode.mIsDir
          && inode.mId != datasetINodeId;
      if (walk) {
        row.mWalk = boost::make_shared<WalkProgress>();
        row.mWalk->sent(1);
        movedDirectories.push_back(MovedDirectory{row, datasetINodeId});
      }
      bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                inode.to_create_json(mSearchIndex, datasetINodeId, projectId));
      LOG_DEBUG("handling mutation row json " << row.getPKStr() << " - end");
    } else if (row.isXAttrOperation()) {
      // An update would give a file that was deleted or left a document again.
      if (!hasDocument || (row.mOperation != XAttrAddAll && row.getNamespace() != USER_XATTR_NAMESPACE)) {
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, "");
        continue;
      }

      if (isTagXAttr(row.getNamespace(), row.getXAttrName())) {
        XAttrVec current = mXAttrTable.getByInodeId(mNdbConnection.hopsConnection, row.mInodeId);
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                  tagsUpdateJson(mSearchIndex, row.mInodeId, current));
        continue;
      }

      if (!row.requiresReadingXAttr()) {
        std::string json = XAttrRow::to_delete_json(mSearchIndex, row);
        for (XAttrRow& x : mXAttrTable.getByInodeId(mNdbConnection.hopsConnection, row.mInodeId)) {
          if (x.mNamespace == row.getNamespace() && x.mName == row.getXAttrName()) {
            // Set again since.
            json = x.to_upsert_json(mSearchIndex, XAttrUpdate);
          }
        }
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, json);
        continue;
      }

      std::string mutationpk = row.getPKStr();

      if(xattrs.find(mutationpk) == xattrs.end()){
        LOG_DEBUG(" Data for xattr: " << row.getXAttrName() << ", "
        << row.getNamespace() <<  " for inode " << row.mInodeId << " was not found");
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, XAttrRow::to_delete_json(mSearchIndex, row));
        continue;
      }

      XAttrVec xattr = xattrs[mutationpk];
      if(xattr.empty()){
        LOG_DEBUG(" Data for all xattrs of inode " << row.mInodeId << " was not found");
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, XAttrRow::to_delete_json(mSearchIndex, row));
        continue;
      }

      XAttrVec plain;
      for (const XAttrRow& x : xattr) {
        if (isPlainXAttr(x.mNamespace, x.mName)) {
          plain.push_back(x);
        }
      }
      // An event for all of an inode's xattrs also carries its tags; they go in one update of "tags", last.
      bool withTags = row.mOperation == XAttrAddAll || plain.empty();
      if (withTags) {
        bulk.push(nullptr, row.mInodeId, row.mEventCreationTime, tagsUpdateJson(mSearchIndex, row.mInodeId, xattr));
      }
      if (plain.empty()) {
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, "");
      }
      for(XAttrVec::iterator it = plain.begin(); it != plain.end() ; ++it){
        //only add the clean removal handler to the last event
        const LogHandler *const logh = std::next(it) != plain.end() ? nullptr : mFSLogTable.getLogRemovalHandler(row);
        XAttrRow xAttrRow = *it;
        if (xAttrRow.mInodeId ==  row.mInodeId) {
          bulk.push(logh, row.mInodeId, row.mEventCreationTime, xAttrRow.to_upsert_json(mSearchIndex, row.mOperation));
        } else {
          LOG_DEBUG(" Data for xattr: " << row.getXAttrName() << ", "
          << row.getNamespace() <<  " for inode " << row.mInodeId << " was not ""found");
          bulk.push(logh, row.mInodeId, row.mEventCreationTime, XAttrRow::to_delete_json(mSearchIndex, row));
        }
      }
    }else{
      LOG_ERROR("Unknown fs operation " << row.to_string());
      // Its log row goes, or every catch-up would read it again.
      bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, "");
    }
  }
}

FsMutationsDataReader::~FsMutationsDataReader() {

}
