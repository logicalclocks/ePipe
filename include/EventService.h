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

#ifndef EVENTSERVICE_H
#define EVENTSERVICE_H

#include "ClusterConnectionBase.h"
#include "EventPublisher.h"
#include "http/server/HttpServer.h"
#include "Lease.h"

struct EventServiceConfig {
  int mPollMaxTimeToWait;
  Barrier mBarrier;
  int mMaxPendingEvents;
  int mEventBufferMaxMB;
  bool mStats;
  std::string mMetricsServer;
  std::string mInstance;
  LeaseTimes mLeaseTimes;
  KafkaConfig mKafka;
};

// Publishes what HopsFS writes to its event log to Kafka.
class EventService : public ClusterConnectionBase, public MetricsProvider {
public:
  EventService(const char* connection_string, const char* database_name, const char* meta_database_name,
               const EventServiceConfig& config);
  void start();

  std::string getMetrics() override;

private:
  // Written in one transaction, which RonDB limits.
  static constexpr size_t OVERFLOWS_AT_ONCE = 1000;

  const EventServiceConfig mConfig;
  Lease* const mLease;
  std::atomic<bool> mActive;
  // Whether all data nodes were away while this process ran.
  std::atomic<bool> mAway;
  std::atomic<bool> mFollowing;
  std::atomic<Uint64> mMissed;
  EventLogTailer* mTailer;
  EventPublisher* mPublisher;
  boost::thread mHttpServerThread;
  boost::thread mClusterWatch;

  // When all data nodes were away at once, they may have come back without the last changes. HopsFS then gives new
  // changes numbers that ePipe has published before, and only an overflow in every dataset sets that right.
  void watchCluster();
  void noteOverflows();
};

#endif /* EVENTSERVICE_H */
