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

Notifier::Notifier(const char* connection_string, const char* database_name,
    const char* meta_database_name, const char* hive_meta_database_name,
        const TableUnitConf mutations_tu, const int poll_maxTimeToWait,
        const HttpClientConfig elastic_client_config, const bool hopsworks,
        const std::string elastic_search_index,
        const int elastic_batch_size, const int elastic_issue_time,
        const int lru_cap, const bool recovery,
        const bool stats, Barrier barrier, const bool hiveCleaner, const std::string metricsServer,
        const int elastic_concurrency, const int max_pending_events, const int eventbuffer_max_mb)
: ClusterConnectionBase(connection_string, database_name, meta_database_name, hive_meta_database_name), 
    mMutationsTU(mutations_tu),
    mPollMaxTimeToWait(poll_maxTimeToWait),  mElasticClientConfig(elastic_client_config), mHopsworksEnabled(hopsworks),
    mElasticSearchIndex(elastic_search_index),
    mElasticBatchsize(elastic_batch_size), mElasticIssueTime(elastic_issue_time),
    mLRUCap(lru_cap),
    mRecovery(recovery), mStats(stats), mBarrier(barrier), mHiveCleaner(hiveCleaner), mMetricsServer(metricsServer),
    mElasticConcurrency(std::max(1, elastic_concurrency)), mMaxPendingEvents(std::max(1, max_pending_events)),
    mEventBufferMaxMB(eventbuffer_max_mb) {
  setup();
}

void Notifier::start() {
  LOG_INFO("ePipe starting...");
  ptime t1 = getCurrentTime();

  if (mMutationsTU.isEnabled()) {
    mFsMutationsDataReaders->start();
    mFsMutationsBatcher->start();
    mFsMutationsTableTailer->start();
  }

  if (mMutationsTU.isEnabled() || mHopsworksEnabled) {
    mProjectsElasticSearch->start();
  }

  if (mHopsworksEnabled) {
    mhopsworksOpsLogTailer->start();
  }

  if(mHiveCleaner) {
    mTblsTailer->start();
    mSDSTailer->start();
    mISCHEMATailer->start();
    mDBSTailer->start();
    mSERDESTailer->start();
    mCDSTailer->start();
    mPARTTailer->start();
    mSkewedLocTailer->start();
    mSkewedValuesTailer->start();
  }

  ptime t2 = getCurrentTime();
  LOG_INFO("ePipe started in " << getTimeDiffInMilliseconds(t1, t2) << " msec");

  if(mStats) {
    mHttpServer->run();
  }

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

  if(mHiveCleaner) {
    mTblsTailer->waitToFinish();
    mSDSTailer->waitToFinish();
    mISCHEMATailer->waitToFinish();
    mDBSTailer->waitToFinish();
    mSERDESTailer->waitToFinish();
    mCDSTailer->waitToFinish();
    mPARTTailer->waitToFinish();
    mSkewedLocTailer->waitToFinish();
    mSkewedValuesTailer->waitToFinish();
  }

  mConnectionChecker.join();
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


  if (mMutationsTU.isEnabled()) {
    Admission* admission = new Admission(mMaxPendingEvents);
    Admission::registerFor(LogType::FSLOG, admission);
    mFsMutationsTableTailer = new FsMutationsTableTailer(create_event_ndb_connection(mDatabaseName),
        mPollMaxTimeToWait, mBarrier, CatchUpConf{create_ndb_connection(mDatabaseName), admission, mRecovery,
        static_cast<size_t>(mMaxPendingEvents / 2), [this]() { return create_event_ndb_connection(mDatabaseName); }});

    MConn* mutations_connections = new MConn[mMutationsTU.mNumReaders];
    for (int i = 0; i < mMutationsTU.mNumReaders; i++) {
      mutations_connections[i].hopsConnection = create_ndb_connection(mDatabaseName);
      mutations_connections[i].hopsworksConnection = create_ndb_connection(mMetaDatabaseName);
    }

    mFsMutationsDataReaders = new FsMutationsDataReaders(mutations_connections, mMutationsTU.mNumReaders,
            mHopsworksEnabled, mProjectsElasticSearch, mLRUCap, mElasticSearchIndex);
    mFsMutationsBatcher = new FsMutationsBatcher(mFsMutationsTableTailer, mFsMutationsDataReaders,
            mMutationsTU.mWaitTime, mMutationsTU.mBatchSize);
  }

  if (mHopsworksEnabled) {
    // ops_log has a row per project or dataset change: a fraction of the room is plenty.
    int capacity = std::max(1000, mMaxPendingEvents / 10);
    Admission* admission = new Admission(capacity);
    Admission::registerFor(LogType::HOPSWORKSLOG, admission);
    mhopsworksOpsLogTailer = new HopsworksOpsLogTailer(create_event_ndb_connection(mMetaDatabaseName),
        mPollMaxTimeToWait, mBarrier, CatchUpConf{create_ndb_connection(mMetaDatabaseName), admission, mRecovery,
        static_cast<size_t>(capacity / 2), [this]() { return create_event_ndb_connection(mMetaDatabaseName); }},
        mProjectsElasticSearch, mLRUCap, mElasticSearchIndex);
  }

  if(mHiveCleaner) {
    Ndb *tbls_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mTblsTailer = new TBLSTailer(tbls_tailer_connection, mPollMaxTimeToWait,
        mBarrier);

    Ndb *sds_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mSDSTailer = new SDSTailer(sds_tailer_connection, mPollMaxTimeToWait,
        mBarrier);

    Ndb *ischema_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mISCHEMATailer = new ISCHEMATailer(ischema_tailer_connection, mPollMaxTimeToWait,
        mBarrier);

    Ndb *dbs_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mDBSTailer = new DBSTailer(dbs_tailer_connection, mPollMaxTimeToWait,
        mBarrier);

    Ndb *serdes_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mSERDESTailer = new SERDESTailer(serdes_tailer_connection, mPollMaxTimeToWait,
        mBarrier);

    Ndb *cds_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mCDSTailer = new CDSTailer(cds_tailer_connection, mPollMaxTimeToWait,
        mBarrier);

    Ndb *part_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mPARTTailer = new PARTTailer(part_tailer_connection, mPollMaxTimeToWait,
                               mBarrier);

    Ndb *skl_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mSkewedLocTailer = new SkewedLocTailer(skl_tailer_connection,
        mPollMaxTimeToWait, mBarrier);

    Ndb *skv_tailer_connection = create_event_ndb_connection(mHiveMetaDatabaseName);
    mSkewedValuesTailer = new SkewedValuesTailer(skv_tailer_connection,
        mPollMaxTimeToWait, mBarrier);
  }

  if(mStats) {
    std::vector<MetricsProvider*> providers;
    if(mMutationsTU.isEnabled()){
      providers.push_back(mProjectsElasticSearch);
    }
    mMetricsProviders = new MetricsProviders(providers);
    mHttpServer = new HttpServer(mMetricsServer, *mMetricsProviders);
  }

  mTestConnection = create_ndb_connection(mDatabaseName);
  mConnectionChecker = boost::thread(&Notifier::connectionCheck, this);
}

Ndb* Notifier::create_event_ndb_connection(const char* database) {
  Ndb* ndb = create_ndb_connection(database);
  ndb->set_eventbuf_max_alloc(static_cast<Uint64>(mEventBufferMaxMB) * 1024 * 1024);
  return ndb;
}

void Notifier::connectionCheck(){
  NdbDictionary::Dictionary *myDict = mTestConnection->getDictionary();
  NdbDictionary::Dictionary::List myList;
  while (true) {
    // Only reports: the tailers resubscribe and the readers and lanes retry while RonDB is away.
    if(myDict->listIndexes(myList, "hdfs_metadata_log")){
      LOG_WARN("RonDB connection checker - failed: " << myDict->getNdbError().message);
    } else {
      LOG_INFO("RonDB connection checker - success");
    }
    boost::this_thread::sleep(boost::posix_time::milliseconds(mPollMaxTimeToWait * 20));
  }
}

Notifier::~Notifier() {
  delete mFsMutationsTableTailer;
  delete mFsMutationsDataReaders;
  delete mFsMutationsBatcher;
  ndb_end(2);
}
