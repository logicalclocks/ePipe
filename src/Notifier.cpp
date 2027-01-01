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

#include "Notifier.h"
#include "Reindexer.h"
#include "SearchIndex.h"
#include "tables/HdfsVariablesTable.h"

Notifier::Notifier(const char* connection_string, const char* database_name,
    const char* meta_database_name,
        const TableUnitConf mutations_tu, const int poll_maxTimeToWait,
        const HttpClientConfig elastic_client_config, const bool hopsworks,
        const std::string elastic_search_index,
        const int elastic_batch_size, const int elastic_issue_time,
        const int lru_cap,
        const bool stats, Barrier barrier, const bool reindex, const std::string metricsServer,
        const int elastic_concurrency, const int max_pending_events, const int eventbuffer_max_mb,
        const std::string instance)
: ClusterConnectionBase(connection_string, database_name, meta_database_name), 
    mMutationsTU(mutations_tu),
    mPollMaxTimeToWait(poll_maxTimeToWait),  mElasticClientConfig(elastic_client_config), mHopsworksEnabled(hopsworks),
    mElasticSearchIndex(elastic_search_index),
    mElasticBatchsize(elastic_batch_size), mElasticIssueTime(elastic_issue_time),
    mLRUCap(lru_cap),
    mStats(stats), mBarrier(barrier), mReindex(reindex), mMetricsServer(metricsServer),
    mElasticConcurrency(std::max(1, elastic_concurrency)), mMaxPendingEvents(std::max(1, max_pending_events)),
    mEventBufferMaxMB(eventbuffer_max_mb),
    mLease(new Lease([this]() { return create_ndb_connection(mMetaDatabaseName); }, "search", instance, "", LeaseTimes())) {
  setup();
}

void Notifier::start() {
  LOG_INFO("ePipe starting...");
  // Up first: Kubernetes probes it while ePipe stands by, waits for HopsFS or rebuilds the index.
  if (mStats) {
    mHttpServerThread = boost::thread(&HttpServer::run, mHttpServer);
  }

  mLease->acquire();

  if (mMutationsTU.isEnabled() || mHopsworksEnabled) {
    matchIndexToDatabase();
  }

  ptime t1 = getCurrentTime();

  ElasticSearchBase::sLogsNotFollowed = (mMutationsTU.isEnabled() ? 1 : 0) + (mHopsworksEnabled ? 1 : 0);

  if (mMutationsTU.isEnabled()) {
    mFsMutationsDataReaders->start();
    mSubtreeWalker->start();
    mFsMutationsBatcher->start();
    mFsMutationsTableTailer->start();
  }

  if (mMutationsTU.isEnabled() || mHopsworksEnabled) {
    mProjectsElasticSearch->start();
  }

  if (mHopsworksEnabled) {
    mhopsworksOpsLogTailer->start();
  }

  ptime t2 = getCurrentTime();
  LOG_INFO("ePipe started in " << getTimeDiffInMilliseconds(t1, t2) << " msec");

  if (mMutationsTU.isEnabled()) {
    mFsMutationsBatcher->waitToFinish();
    mFsMutationsTableTailer->waitToFinish();
  }

  if (mMutationsTU.isEnabled() || mHopsworksEnabled) {
    mProjectsElasticSearch->waitToFinish();
  }

  if (mHopsworksEnabled) {
    mhopsworksOpsLogTailer->waitToFinish();
  }

  mConnectionChecker.join();
}

void Notifier::matchIndexToDatabase() {
  SearchIndex index(mElasticClientConfig, mElasticSearchIndex);
  boost::optional<std::string> builtFrom = index.getBuiltFrom();
  const std::string restart = "Either restore RonDB from a backup, after which ePipe carries on, or start ePipe "
      "with reindex = true (EPIPE_REINDEX=true) to rebuild the index from what RonDB holds.";

  Ndb* hops = create_ndb_connection(mDatabaseName);
  HdfsVariablesTable variables;
  boost::optional<std::string> fileSystem;
  for (int attempt = 1;; attempt++) {
    withNdbRetry("Reading which HopsFS RonDB holds", [&]() { fileSystem = variables.getBlockPoolId(hops); });
    if (fileSystem) {
      break;
    }
    if (builtFrom && !mReindex) {
      LOG_FATAL("RonDB holds no HopsFS file system, while index " << index.getName() << " was built from HopsFS "
                "block pool " << *builtFrom << ": RonDB was initially restarted and lost its data. " << restart);
    }
    if (attempt == 1 || attempt % 12 == 0) {
      LOG_INFO("Waiting for RonDB to hold a formatted HopsFS");
    }
    boost::this_thread::sleep(boost::posix_time::seconds(5));
  }

  // The index is derived from what RonDB holds, so rebuilding it from the same file system loses nothing.
  bool sameFileSystem = builtFrom == fileSystem;
  if (sameFileSystem && index.holdsCurrentDocuments()) {
    LOG_INFO("Index " << index.getName() << " was built from HopsFS block pool " << *fileSystem
             << ", which RonDB holds");
  } else if (builtFrom && !sameFileSystem && !mReindex) {
    LOG_FATAL("RonDB holds HopsFS block pool " << *fileSystem << ", while index " << index.getName()
              << " was built from block pool " << *builtFrom << ": RonDB was initially restarted or "
              "installed anew, and holds another file system. " << restart);
  } else {
    LOG_INFO("Rebuilding index " << index.getName() << " from HopsFS block pool " << *fileSystem
             << (!builtFrom ? std::string(": it records no file system")
                 : sameFileSystem ? std::string(": its documents are from another version of ePipe")
                 : " in place of block pool " + *builtFrom));
    Ndb* hopsworks = create_ndb_connection(mMetaDatabaseName);
    ElasticSearchBase::sRebuilding = true;
    while (true) {
      index.recreate();
      Reindexer reindexer(hops, hopsworks, mElasticClientConfig, mElasticSearchIndex, mElasticBatchsize,
                          mElasticIssueTime, mLRUCap, mElasticConcurrency);
      reindexer.run();
      if (index.finishRebuild(*fileSystem)) {
        break;
      }
      LOG_WARN("Index " << index.getName() << " was deleted while ePipe rebuilt it; rebuilding it again");
    }
    ElasticSearchBase::sRebuilding = false;
    delete hopsworks;
  }
  delete hops;
}

void Notifier::setup() {
  if (mMutationsTU.isEnabled() || mHopsworksEnabled) {
    std::vector<MConn> lanes;
    for (int i = 0; i < mElasticConcurrency; i++) {
      MConn lane;
      lane.hopsworksConnection = create_ndb_connection(mMetaDatabaseName);
      lane.hopsConnection = create_ndb_connection(mDatabaseName);
      lanes.push_back(lane);
    }
    mProjectsElasticSearch = new ProjectsElasticSearch(mElasticClientConfig,
            mElasticIssueTime, mElasticBatchsize, mStats, lanes);
  }


  auto logFollowed = [](bool followed) { ElasticSearchBase::sLogsNotFollowed += followed ? -1 : 1; };
  auto eventsMissed = [](size_t rows) { ElasticSearchBase::sMissedEvents += rows; };
  if (mMutationsTU.isEnabled()) {
    Admission* admission = new Admission(mMaxPendingEvents);
    Admission::registerFor(LogType::FSLOG, admission);
    mFsMutationsTableTailer = new FsMutationsTableTailer(create_event_ndb_connection(mDatabaseName, mEventBufferMaxMB),
        mPollMaxTimeToWait, mBarrier, CatchUpConf{create_ndb_connection(mDatabaseName), admission,
        static_cast<size_t>(mMaxPendingEvents / 2), [this]() { return create_event_ndb_connection(mDatabaseName, mEventBufferMaxMB); }, logFollowed, eventsMissed});

    MConn* mutations_connections = new MConn[mMutationsTU.mNumReaders];
    for (int i = 0; i < mMutationsTU.mNumReaders; i++) {
      mutations_connections[i].hopsConnection = create_ndb_connection(mDatabaseName);
      mutations_connections[i].hopsworksConnection = create_ndb_connection(mMetaDatabaseName);
    }

    mSubtreeWalker = new SubtreeWalker(create_ndb_connection(mDatabaseName), mLRUCap,
        [this](Fmq* rows) { mFsMutationsDataReaders->processBatch(rows); });
    mFsMutationsDataReaders = new FsMutationsDataReaders(mutations_connections, mMutationsTU.mNumReaders,
            mHopsworksEnabled, mProjectsElasticSearch, mLRUCap, mElasticSearchIndex, mSubtreeWalker);
    mFsMutationsBatcher = new FsMutationsBatcher(mFsMutationsTableTailer, mFsMutationsDataReaders,
            mMutationsTU.mWaitTime, mMutationsTU.mBatchSize);
  }

  if (mHopsworksEnabled) {
    // ops_log has a row per project or dataset change: a fraction of the room is plenty.
    int capacity = std::max(1000, mMaxPendingEvents / 10);
    Admission* admission = new Admission(capacity);
    Admission::registerFor(LogType::HOPSWORKSLOG, admission);
    mhopsworksOpsLogTailer = new HopsworksOpsLogTailer(create_event_ndb_connection(mMetaDatabaseName, mEventBufferMaxMB),
        mPollMaxTimeToWait, mBarrier, CatchUpConf{create_ndb_connection(mMetaDatabaseName), admission,
        static_cast<size_t>(capacity / 2), [this]() { return create_event_ndb_connection(mMetaDatabaseName, mEventBufferMaxMB); }, logFollowed, eventsMissed},
        mProjectsElasticSearch, mLRUCap, mElasticSearchIndex,
        [this](Int64 datasetInodeId, bool withFiles) { return indexDataset(datasetInodeId, withFiles); });
  }

  if(mStats) {
    std::vector<MetricsProvider*> providers = {mLease};
    if(mMutationsTU.isEnabled()){
      providers.push_back(mProjectsElasticSearch);
    }
    mMetricsProviders = new MetricsProviders(providers);
    mHttpServer = new HttpServer(mMetricsServer, *mMetricsProviders);
  }

  mTestConnection = create_ndb_connection(mDatabaseName);
  mConnectionChecker = boost::thread(&Notifier::connectionCheck, this);
}

bool Notifier::indexDataset(Int64 datasetInodeId, bool withFiles) {
  ptime start = getCurrentTime();
  std::unique_ptr<Ndb> hops(create_ndb_connection(mDatabaseName));
  INodeTable inodes(mLRUCap);
  INodeRow dataset;
  const auto exists = [&]() {
    withNdbRetry("Reading dataset " + std::to_string(datasetInodeId), [&]() {
      dataset = inodes.getByInodeId(hops.get(), datasetInodeId);
    });
    return dataset.mId == datasetInodeId;
  };
  if (!exists()) {
    return false;
  }
  // Without the fs mutations, or without metadata on in HopsFS, nothing would keep the files' documents current.
  if (!withFiles || !mMutationsTU.isEnabled() || !dataset.mMetaEnabled) {
    return true;
  }
  mSubtreeWalker->index(dataset, datasetInodeId);
  int files = mSubtreeWalker->walk(hops.get(), inodes, datasetInodeId, datasetInodeId);
  LOG_INFO("Dataset " << dataset.mName << " [" << datasetInodeId << "] indexed with the " << files
           << " files/directories already in it in " << getTimeDiffInMilliseconds(start, getCurrentTime()) << " msec");
  // The walk can take minutes, in which the row of its deletion was handled.
  return exists();
}

void Notifier::connectionCheck(){
  NdbDictionary::Dictionary *myDict = mTestConnection->getDictionary();
  while (true) {
    NdbDictionary::Dictionary::List myList;
    // Only reports: the tailers resubscribe and the readers and lanes retry while RonDB is away.
    if(myDict->listIndexes(myList, "hdfs_metadata_log")){
      LOG_WARN("RonDB connection checker - failed: " << myDict->getNdbError().message);
    } else {
      LOG_INFO("RonDB connection checker - success");
    }
    boost::this_thread::sleep(boost::posix_time::milliseconds(std::max(1000, mPollMaxTimeToWait * 20)));
  }
}

Notifier::~Notifier() {
  delete mFsMutationsTableTailer;
  delete mFsMutationsDataReaders;
  delete mFsMutationsBatcher;
  ndb_end(2);
}
