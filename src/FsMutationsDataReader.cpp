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
    for (Fmq::iterator it = data_batch->begin(); it != data_batch->end(); ++it) {
      FsMutationRow row = *it;
      if (projects.find(row.mDatasetINodeId) == projects.end()) {
        projects[row.mDatasetINodeId] = DatasetProjectSCache::getInstance().loadDatasetFromInode(row.mDatasetINodeId,
                                                               mNdbConnection.hopsConnection, mInodesTable,
                                                               mNdbConnection.hopsworksConnection, mProjectTable, mDatasetTable,
                                                               projectsInode);
      }
    }
  }
  Fmq movedDirectories;
  createJSON(data_batch, inodes, xattrs, projects, bulk, movedDirectories);
  // Last, as this function runs again when RonDB fails it.
  for (FsMutationRow& row : movedDirectories) {
    boost::shared_ptr<WalkProgress> progress = row.mWalk;
    row.mWalk.reset();
    mWalker->directoryMoved(row.mInodeId, row.mDatasetINodeId, mFSLogTable.getLogRemovalHandler(row), progress);
  }
}

void FsMutationsDataReader::createJSON(Fmq* pending, INodeMap& inodes,
    XAttrMap& xattrs, DatasetProjects& projects, eBulk& bulk, Fmq& movedDirectories) {
  for (Fmq::iterator it = pending->begin(); it != pending->end(); ++it) {
    FsMutationRow row = *it;
    if (mHopsworksEnabled && !projects[row.mDatasetINodeId]) {
      if (row.mWalk || movedOutOfDeletedDataset(row)) {
        // The rows of the move decide about the document, which may be in another dataset by now.
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, "");
        continue;
      }
      // Outside a project's own datasets (DatasetRow::isIndexed). Deleting rather than dropping
      // the event also removes a document an older ePipe indexed for the file.
      LOG_DEBUG("Dataset " << row.mDatasetINodeId << " is not indexed, deleting " << row.mInodeId);
      bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                INodeRow::to_delete_json(mSearchIndex, row.mInodeId));
      continue;
    }
    if (row.isINodeOperation()) {
      if (!row.requiresReadingINode()) {
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                INodeRow::to_delete_json(mSearchIndex, row.mInodeId));
        continue;
      }

      INodeRow inode;
      if (inodes.find(row.mInodeId) != inodes.end()) {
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
        datasetINodeId = row.mDatasetINodeId;
        projectId = *projects[row.mDatasetINodeId];
        boost::optional<std::string> topDir = mInodesTable.topDir(mNdbConnection.hopsConnection, inode, datasetINodeId);
        if (!topDir) {
          // It left the dataset since. HopsFS logs that for each file, and those rows decide about its document.
          bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, "");
          continue;
        }
        inode.mTopDir = *topDir;
      }
      // A file or folder moved in from a dataset ePipe does not follow already holds xattrs, of which no xattr
      // event follows.
      if (row.mOperation != FsUpdate && inode.has_xattrs()) {
        XAttrVec current = mXAttrTable.getByInodeId(mNdbConnection.hopsConnection, row.mInodeId);
        for (XAttrRow& x : current) {
          if (isPlainXAttr(x.mNamespace, x.mName)) {
            bulk.push(nullptr, row.mInodeId, row.mEventCreationTime, x.to_upsert_json(mSearchIndex));
          }
        }
        bulk.push(nullptr, row.mInodeId, row.mEventCreationTime, tagsUpdateJson(mSearchIndex, row.mInodeId, current));
      }
      // HopsFS logs a rename within a dataset for the directory alone, while the top directory of all below it changes.
      bool walk = mHopsworksEnabled && row.mOperation == FsRename && inode.mIsDir && inode.mId != datasetINodeId;
      if (walk) {
        row.mWalk = boost::make_shared<WalkProgress>();
        row.mWalk->sent(1);
        movedDirectories.push_back(row);
      }
      bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                inode.to_create_json(mSearchIndex, datasetINodeId, projectId));
      LOG_DEBUG("handling mutation row json " << row.getPKStr() << " - end");
    } else if (row.isXAttrOperation()) {
      if (row.mOperation != XAttrAddAll && row.getNamespace() != USER_XATTR_NAMESPACE) {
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
        //handle delete xattr
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime, XAttrRow::to_delete_json(mSearchIndex, row));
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

// Whether the inode of a row whose dataset is gone still exists: it moved elsewhere before the dataset was deleted.
bool FsMutationsDataReader::movedOutOfDeletedDataset(const FsMutationRow& row) {
  Ndb* hops = mNdbConnection.hopsConnection;
  return row.mOperation != FsDelete
      && mInodesTable.getByInodeId(hops, row.mDatasetINodeId).mId != row.mDatasetINodeId
      && mInodesTable.getByInodeId(hops, row.mInodeId).mId == row.mInodeId;
}

FsMutationsDataReader::~FsMutationsDataReader() {

}
