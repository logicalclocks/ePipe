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

#ifndef NOTIFIER_H
#define NOTIFIER_H

#include "FsMutationsBatcher.h"
#include "ProjectsElasticSearch.h"
#include "HopsworksOpsLogTailer.h"
#include "ClusterConnectionBase.h"
#include "http/server/HttpServer.h"
#include "Lease.h"

#include <boost/asio.hpp>
#include <boost/bind/bind.hpp>

class Notifier : public ClusterConnectionBase {
public:
  Notifier(const char* connection_string, const char* database_name,
          const char* meta_database_name,
          const TableUnitConf mutations_tu,
          const int poll_maxTimeToWait, const HttpClientConfig elastic_client_config, const bool hopsworks,
          const std::string elastic_search_index,
          const int elastic_batch_size, const int elastic_issue_time,
          const int lru_cap, const bool stats,
          Barrier barrier, const bool reindex, const std::string metricsServer,
          const int elastic_concurrency, const int max_pending_events, const int eventbuffer_max_mb,
          const std::string instance);
  void start();
  virtual ~Notifier();

private:

  const TableUnitConf mMutationsTU;

  const int mPollMaxTimeToWait;
  const HttpClientConfig mElasticClientConfig;
  const bool mHopsworksEnabled;
  const std::string mElasticSearchIndex;
  const int mElasticBatchsize;
  const int mElasticIssueTime;
  const int mLRUCap;
  const bool mStats;
  const Barrier mBarrier;
  const bool mReindex;
  const std::string mMetricsServer;
  const int mElasticConcurrency;
  const int mMaxPendingEvents;
  const int mEventBufferMaxMB;

  Lease* mLease;

  ProjectsElasticSearch* mProjectsElasticSearch;

  FsMutationsTableTailer* mFsMutationsTableTailer;
  FsMutationsDataReaders* mFsMutationsDataReaders;
  FsMutationsBatcher* mFsMutationsBatcher;
  SubtreeWalker* mSubtreeWalker;

  HopsworksOpsLogTailer* mhopsworksOpsLogTailer;

  HttpServer* mHttpServer;
  boost::thread mHttpServerThread;
  MetricsProviders* mMetricsProviders;
  void setup();
  /*
   * Waits until RonDB holds a formatted HopsFS, then checks that the index was built from that
   * file system. An index that records no file system, or documents of another version of ePipe,
   * is rebuilt. An index of another file system, or a RonDB that lost its file system, exits with
   * what to do, unless reindex is set, which rebuilds.
   */
  void matchIndexToDatabase();
  // An Ndb for a tailer, with its event buffer capped: past the cap RonDB reports lost events,
  // which a catch-up recovers, instead of growing the process without bound.
  Ndb* create_event_ndb_connection(const char* database);

  Ndb * mTestConnection;
  boost::thread mConnectionChecker;
  void connectionCheck();
  // Indexes a dataset and the files already in it; nothing when it is gone or has metadata off. Returns once
  // OpenSearch has them.
  void indexDataset(Int64 datasetInodeId);
};

#endif /* NOTIFIER_H */

