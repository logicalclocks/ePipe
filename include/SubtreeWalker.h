/*
 * This file is part of ePipe
 * Copyright (C) 2026, Hopsworks AB. All rights reserved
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

#ifndef SUBTREEWALKER_H
#define SUBTREEWALKER_H

#include "Admission.h"
#include "ConcurrentQueue.h"
#include "tables/INodeTable.h"
#include <functional>
#include <stack>

/*
 * Indexes again the files HopsFS holds under a directory, for changes that it logs no event per file for. The files
 * go through the pipeline of the log's own events, as Adds without a log row: the readers write each file as it then
 * is, or nothing when it has left the dataset, and its request lane keeps its place among the file's other events. So a
 * walk neither brings back a file that was deleted while it ran nor undoes the move of one.
 */
class SubtreeWalker {
public:
  // pipeline takes ownership of the rows.
  SubtreeWalker(Ndb* hops, int lru_cap, std::function<void(Fmq*)> pipeline)
  : mConnection(hops), mLRUCap(lru_cap), mPipeline(pipeline) {
  }

  void start() {
    mThread = boost::thread(&SubtreeWalker::run, this);
  }

  // Walks a directory that moved within its dataset, on the walker's thread, and deletes the log row of the move once
  // OpenSearch has all of it and progress, which counts the directory itself, is done: an ePipe that stops before that
  // reads the row again.
  void directoryMoved(Int64 directoryId, Int64 datasetId, const LogHandler* logRow,
      boost::shared_ptr<WalkProgress> progress) {
    mMoves.push(Move{directoryId, datasetId, logRow, progress});
  }

  // Indexes what is in the directory and returns how many files and directories that is, once OpenSearch has them.
  int walk(Ndb* connection, INodeTable& inodes, Int64 directoryId, Int64 datasetId,
      boost::shared_ptr<WalkProgress> progress = boost::make_shared<WalkProgress>()) {
    // Depth first, which holds far fewer directories at once than level by level.
    std::stack<Int64> directories;
    directories.push(directoryId);
    Fmq* batch = new Fmq();
    int found = 0;
    while (!directories.empty()) {
      Int64 directory = directories.top();
      directories.pop();
      INodeVec children;
      // The partition id is the parent id for all files and directories under a project.
      withNdbRetry("Walking directory " + std::to_string(directory), [&]() {
        children = inodes.getByParentId(connection, directory, directory);
      });
      for (const INodeRow& child : children) {
        if (child.mUnderConstruction) {
          continue;
        }
        if (child.mIsDir) {
          directories.push(child.mId);
        }
        batch->push_back(addOf(child, datasetId, progress));
        found++;
        if (batch->size() >= BATCH) {
          send(batch, *progress);
          batch = new Fmq();
        }
      }
    }
    send(batch, *progress);
    progress->waitUntilAtMost(0);
    return found;
  }

  // Indexes the inode alone, and returns once OpenSearch has it.
  void index(const INodeRow& inode, Int64 datasetId) {
    boost::shared_ptr<WalkProgress> progress = boost::make_shared<WalkProgress>();
    send(new Fmq{addOf(inode, datasetId, progress)}, *progress);
    progress->waitUntilAtMost(0);
  }

private:
  static constexpr size_t BATCH = 500;
  // Files in the pipeline at once, so a walk of any size takes bounded memory and lets the log's events in between.
  static constexpr size_t MAX_OPEN = 5000;

  struct Move {
    Int64 mDirectoryId;
    Int64 mDatasetId;
    const LogHandler* mLogRow;
    boost::shared_ptr<WalkProgress> mProgress;
  };

  Ndb* mConnection;
  const int mLRUCap;
  const std::function<void(Fmq*)> mPipeline;
  ConcurrentQueue<Move> mMoves;
  boost::thread mThread;

  static FsMutationRow addOf(const INodeRow& inode, Int64 datasetId, boost::shared_ptr<WalkProgress> progress) {
    FsMutationRow row;
    row.mDatasetINodeId = datasetId;
    row.mInodeId = inode.mId;
    row.mLogicalTime = inode.mLogicalTime;
    row.mPk1 = -1;
    row.mPk2 = -1;
    row.mPk3 = "-1";
    row.mOperation = FsAdd;
    row.mInodePartitionId = inode.mPartitionId;
    row.mInodeParentId = inode.mParentId;
    row.mInodeName = inode.mName;
    row.mEventCreationTime = Utils::getCurrentTime();
    row.mWalk = progress;
    return row;
  }

  void send(Fmq* batch, WalkProgress& progress) {
    if (batch->empty()) {
      delete batch;
      return;
    }
    progress.waitUntilAtMost(MAX_OPEN);
    progress.sent(batch->size());
    mPipeline(batch);
  }

  void run() {
    INodeTable inodes(mLRUCap);
    while (true) {
      Move move;
      mMoves.wait_and_pop(move);
      ptime start = Utils::getCurrentTime();
      int found = walk(mConnection, inodes, move.mDirectoryId, move.mDatasetId, move.mProgress);
      LOG_INFO("Directory " << move.mDirectoryId << " moved in dataset " << move.mDatasetId << ": indexed the " << found
               << " files/directories in it again in "
               << Utils::getTimeDiffInMilliseconds(start, Utils::getCurrentTime()) << " msec");
      withNdbRetry("Deleting the log row of a moved directory", [&]() { move.mLogRow->removeLog(mConnection); });
      Admission::released(move.mLogRow);
      delete move.mLogRow;
    }
  }
};

#endif /* SUBTREEWALKER_H */
