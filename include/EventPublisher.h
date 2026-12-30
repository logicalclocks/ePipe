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

#ifndef EVENTPUBLISHER_H
#define EVENTPUBLISHER_H

#include <map>
#include <set>
#include "Admission.h"
#include "EventLogTailer.h"
#include "http/server/MetricsProvider.h"
#include "tables/EventRuleTable.h"

struct rd_kafka_s;
struct rd_kafka_message_s;

struct KafkaConfig {
  // host:port of the brokers, comma separated.
  std::string mBrokers;
  // PEM files; TLS is used when they are given.
  std::string mCaPath;
  std::string mCertPath;
  std::string mKeyPath;
  // Whether a broker's certificate has to name the host that ePipe connects to.
  bool mCheckHostname;
  // How ePipe shows up in the brokers' logs.
  std::string mClientId;
};

/*
 * Publishes the rows of the event log to Kafka, to the topics of the rules that cover them, and deletes each row once
 * Kafka has all of its events. The events of a file go to one partition, in order.
 *
 * When Kafka refuses an event for good, as for a topic that was deleted, the event's row makes way for an overflow. An
 * overflow goes to every partition of the topics of its dataset, so every consumer learns of it.
 */
class EventPublisher : public MetricsProvider {
public:
  EventPublisher(const KafkaConfig& kafka, EventLogTailer* tailer, Admission* admission,
                 std::function<Ndb*()> newHopsNdb, std::function<Ndb*()> newHopsworksNdb);

  void start();
  void waitToFinish();

  std::string getMetrics() override;

private:
  // A row whose events are on their way.
  struct Pending {
    EventRow mRow;
    // The records that Kafka has not answered yet.
    int mOpen = 0;
    // The datasets of the rules whose event Kafka refused.
    std::set<Int64> mRefused;
    // Keeps a holder that gives its lease away until the row is deleted.
    boost::shared_ptr<Lease::Sending> mSending;
  };

  // An overflow on its way.
  struct Overflow {
    int mOpen = 0;
    bool mFailed = false;
  };

  // Belongs to a record, and is deleted with the answer for it.
  struct Delivery {
    boost::shared_ptr<Pending> mPending;
    boost::shared_ptr<Overflow> mOverflow;
    // The dataset of the rule that the record is for.
    Int64 mDataset;
  };

  struct Record {
    std::string mTopic;
    std::string mPayload;
    Int64 mDataset;
  };

  // Rows matched and records built with the rules as read once.
  static constexpr size_t BATCH = 1000;
  // Rows deleted in one transaction.
  static constexpr size_t DELETE_BATCH = 500;
  static constexpr int OVERFLOW_CHECK_MS = 1000;
  static constexpr int OVERFLOW_RETRY_MS = 10000;

  EventLogTailer* const mTailer;
  Admission* const mAdmission;
  // One of each for a thread.
  const std::unique_ptr<Ndb> mRemoverNdb;
  const std::unique_ptr<Ndb> mOverflowNdb;
  EventRuleReader mPublisherRules;
  EventRuleReader mOverflowRules;
  rd_kafka_s* mKafka;
  boost::thread mPublisher;
  boost::thread mRemover;
  boost::thread mOverflowSender;

  // Guards all below, and the fields of every Pending and Overflow.
  boost::mutex mLock;
  std::vector<boost::shared_ptr<Pending>> mDone;
  // The times of the events held.
  std::multiset<Int64> mHeldTimes;
  Uint64 mPublished;
  Uint64 mRefused;
  Uint64 mOverflows;
  size_t mOverflowsWaiting;

  void publish();
  static std::vector<Record> match(const EventRow& row, const EventRules& rules);
  void removeDone();
  void sendOverflows();
  boost::shared_ptr<Overflow> sendOverflow(Int64 dataset, const EventRules& rules);
  // 0 when Kafka does not say.
  int countPartitions(const std::string& topic);

  // Waits while the producer has no room or the lease is not confirmed. An empty key and a partition go together.
  void send(const std::string& topic, const std::string& key, int partition, const std::string& payload,
            Delivery* delivery);
  void answered(Delivery* delivery, int error);
  static void onDelivery(rd_kafka_s* kafka, const rd_kafka_message_s* message, void* publisher);
};

#endif /* EVENTPUBLISHER_H */
