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

#include "EventService.h"

EventService::EventService(const char* connection_string, const char* database_name, const char* meta_database_name,
    const EventServiceConfig& config)
: ClusterConnectionBase(connection_string, database_name, meta_database_name), mConfig(config),
  mLease(new Lease([this]() { return create_ndb_connection(mMetaDatabaseName); }, "events", config.mInstance, "search",
                   config.mLeaseTimes)),
  mActive(false), mAway(false), mFollowing(false), mMissed(0) {
  Admission* admission = new Admission(config.mMaxPendingEvents);
  const auto newEventNdb = [this]() { return create_event_ndb_connection(mDatabaseName, mConfig.mEventBufferMaxMB); };
  mTailer = new EventLogTailer(newEventNdb(), config.mPollMaxTimeToWait, config.mBarrier,
      CatchUpConf{create_ndb_connection(mDatabaseName), admission, static_cast<size_t>(config.mMaxPendingEvents / 2),
                  newEventNdb, [this](bool following) { mFollowing = following; },
                  [this](size_t rows) { mMissed += rows; }});
  mPublisher = new EventPublisher(config.mKafka, mTailer, admission,
      [this]() { return create_ndb_connection(mDatabaseName); },
      [this]() { return create_ndb_connection(mMetaDatabaseName); });
}

void EventService::start() {
  LOG_INFO("ePipe starting to publish file events...");
  if (mConfig.mStats) {
    MetricsProviders* metrics = new MetricsProviders({mLease, this, mPublisher});
    mHttpServerThread = boost::thread(&HttpServer::run, new HttpServer(mConfig.mMetricsServer, *metrics));
  }
  // RonDB may have come back without the lease of this process, which then exits before watchCluster gets to it. So may
  // one that is stopped.
  mLease->beforeExit([this]() {
    if (mAway) {
      noteOverflows();
    }
  });
  mClusterWatch = boost::thread(&EventService::watchCluster, this);
  mLease->acquire();
  mActive = true;
  mPublisher->start();
  mTailer->start();
  mTailer->waitToFinish();
  mPublisher->waitToFinish();
}

void EventService::watchCluster() {
  while (true) {
    if (!isConnected()) {
      if (!mAway) {
        LOG_WARN("No data node of RonDB answers");
      }
      mAway = true;
    } else if (mAway) {
      // Also on a standby: the active instance may have gone meanwhile.
      noteOverflows();
      const std::string noted = "All data nodes of RonDB were away, and changes may be lost: noted an overflow for each "
                                "dataset with event rules";
      if (mActive) {
        // What this process still holds belongs in front of the overflows, or nowhere.
        LOG_FATAL(noted << "; ePipe exits, and sends them when it starts again");
      }
      LOG_WARN(noted);
      mAway = false;
    }
    boost::this_thread::sleep(boost::posix_time::milliseconds(500));
  }
}

void EventService::noteOverflows() {
  const std::unique_ptr<Ndb> hops(create_ndb_connection(mDatabaseName));
  const std::unique_ptr<Ndb> hopsworks(create_ndb_connection(mMetaDatabaseName));
  withNdbRetry("Noting an overflow for each dataset with event rules", [&]() {
    const Int64 now = static_cast<Int64>(time(nullptr)) * 1000;
    std::set<Int64> some;
    for (Int64 dataset : EventRuleTable().getDatasets(hopsworks.get())) {
      some.insert(dataset);
      if (some.size() == OVERFLOWS_AT_ONCE) {
        EventLogTable().remove(hops.get(), {}, some, now);
        some.clear();
      }
    }
    if (!some.empty()) {
      EventLogTable().remove(hops.get(), {}, some, now);
    }
  });
}

std::string EventService::getMetrics() {
  return std::string("epipe_events_following_log ") + (mFollowing ? "1" : "0") + "\n"
      + "epipe_events_missed_total " + std::to_string(mMissed) + "\n";
}
