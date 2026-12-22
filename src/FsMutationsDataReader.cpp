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
  DatasetsIndexed indexed;
  if (mHopsworksEnabled) {
    for (Fmq::iterator it = data_batch->begin(); it != data_batch->end(); ++it) {
      FsMutationRow row = *it;
      if (indexed.find(row.mDatasetINodeId) == indexed.end()) {
        indexed[row.mDatasetINodeId] = DatasetProjectSCache::getInstance().loadDatasetFromInode(row.mDatasetINodeId,
                                                               mNdbConnection.hopsConnection, mInodesTable,
                                                               mNdbConnection.hopsworksConnection, mProjectTable, mDatasetTable,
                                                               projectsInode);
      }
    }
  }
  Fmq movedDirectories;
  createJSON(data_batch, inodes, xattrs, indexed, bulk, movedDirectories);
  // Last, as this function runs again when RonDB fails it.
  for (FsMutationRow& row : movedDirectories) {
    mWalker->directoryMoved(row.mInodeId, row.mDatasetINodeId, mFSLogTable.getLogRemovalHandler(row));
  }
}

void FsMutationsDataReader::createJSON(Fmq* pending, INodeMap& inodes,
    XAttrMap& xattrs, DatasetsIndexed& indexed, eBulk& bulk, Fmq& movedDirectories) {
  for (Fmq::iterator it = pending->begin(); it != pending->end(); ++it) {
    FsMutationRow row = *it;
    if (mHopsworksEnabled && !indexed[row.mDatasetINodeId]) {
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

      if (inodes.find(row.mInodeId) == inodes.end()) {
        LOG_DEBUG(
            " Data for inode: " << row.getParentId() << ", " << row
            .getINodeName() << ", " << row.mInodeId << " was not found");
        bulk.push(mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                  INodeRow::to_delete_json(mSearchIndex, row.mInodeId));
        continue;
      }

      INodeRow inode = inodes[row.mInodeId];

      Int64 datasetINodeId = DONT_EXIST_INT();
      int projectId = DONT_EXIST_INT();
      if (mHopsworksEnabled) {
        datasetINodeId = row.mDatasetINodeId;
        projectId = DatasetProjectSCache::getInstance().getProjectId(row.mDatasetINodeId);
        if (row.mOperation == FsRename && inode.mIsDir) {
          mInodesTable.directoryMoved();
        }
        inode.mTopDir = mInodesTable.topDir(mNdbConnection.hopsConnection, inode, datasetINodeId);
      }
      // A file or folder moved in from a dataset ePipe does not follow already holds xattrs, of which no xattr
      // event follows.
      if (row.mOperation != FsUpdate && inode.has_xattrs()) {
        XAttrVec current = mXAttrTable.getByInodeId(mNdbConnection.hopsConnection, row.mInodeId);
        for (XAttrRow& x : current) {
          if (!isTagXAttr(x.mNamespace, x.mName)) {
            bulk.push(nullptr, row.mInodeId, row.mEventCreationTime, x.to_upsert_json(mSearchIndex));
          }
        }
        bulk.push(nullptr, row.mInodeId, row.mEventCreationTime, tagsUpdateJson(mSearchIndex, row.mInodeId, current));
      }
      // HopsFS logs a rename within a dataset for the directory alone, while the top directory of all below it changes.
      bool walk = mHopsworksEnabled && row.mOperation == FsRename && inode.mIsDir && inode.mId != datasetINodeId;
      if (walk) {
        movedDirectories.push_back(row);
      }
      bulk.push(walk ? nullptr : mFSLogTable.getLogRemovalHandler(row), row.mInodeId, row.mEventCreationTime,
                inode.to_create_json(mSearchIndex, datasetINodeId, projectId));
      LOG_DEBUG("handling mutation row json " << row.getPKStr() << " - end");
    } else if (row.isXAttrOperation()) {
      Int64 datasetINodeId = DONT_EXIST_INT();
      int projectId = DONT_EXIST_INT();
      std::string datasetName = DONT_EXIST_STR();
      std::string projectName = DONT_EXIST_STR();
      if (mHopsworksEnabled) {
        datasetINodeId = row.mDatasetINodeId;
        projectId = DatasetProjectSCache::getInstance().getProjectId(row.mDatasetINodeId);
        datasetName = DatasetProjectSCache::getInstance().getDatasetName(row.mDatasetINodeId);
        projectName = DatasetProjectSCache::getInstance().getProjectName(row.mDatasetINodeId);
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
        if (!isTagXAttr(x.mNamespace, x.mName)) {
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
