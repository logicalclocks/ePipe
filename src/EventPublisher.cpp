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

#include "EventPublisher.h"
#include <cstring>
#include <ctime>
#include <librdkafka/rdkafka.h>

namespace {
const time_t ERROR_LOG_SECONDS = 30;

Int64 nowMs() {
  timespec time;
  clock_gettime(CLOCK_REALTIME, &time);
  return static_cast<Int64>(time.tv_sec) * 1000 + time.tv_nsec / 1000000;
}

void sleepMs(int ms) {
  boost::this_thread::sleep(boost::posix_time::milliseconds(ms));
}

std::string isoTime(Int64 ms) {
  const time_t seconds = ms / 1000;
  tm utc;
  gmtime_r(&seconds, &utc);
  char text[40];
  const size_t length = strftime(text, sizeof(text), "%Y-%m-%dT%H:%M:%S", &utc);
  snprintf(text + length, sizeof(text) - length, ".%03dZ", static_cast<int>(ms % 1000));
  return text;
}

const char* typeOf(FileOperation operation) {
  switch (operation) {
    case FileCreated:
      return "created";
    case FileModified:
      return "modified";
    case FileDeleted:
      return "deleted";
    case FileAttributes:
      return "attributes";
    case FileTagged:
      return "tagged";
    default:
      return nullptr;
  }
}

class Json {
public:
  Json(const std::string& id, const std::string& type, const EventRule& rule, Int64 time) : mWriter(mBuffer) {
    mWriter.StartObject();
    mWriter.Key("version");
    mWriter.Int(1);
    text("id", id);
    text("type", type);
    text("project", rule.mProject);
    text("dataset", rule.mDataset);
    text("time", isoTime(time));
  }

  void text(const char* key, const std::string& value) {
    mWriter.Key(key);
    mWriter.String(value.data(), value.size());
  }
  void number(const char* key, Int64 value) {
    mWriter.Key(key);
    mWriter.Int64(value);
  }
  void flag(const char* key, bool value) {
    mWriter.Key(key);
    mWriter.Bool(value);
  }

  std::string finish(const std::vector<std::string>& rules) {
    mWriter.Key("rules");
    mWriter.StartArray();
    for (const std::string& rule : rules) {
      mWriter.String(rule.data(), rule.size());
    }
    mWriter.EndArray();
    mWriter.EndObject();
    return std::string(mBuffer.GetString(), mBuffer.GetSize());
  }

private:
  rapidjson::StringBuffer mBuffer;
  rapidjson::Writer<rapidjson::StringBuffer> mWriter;
};

void onLog(const rd_kafka_t* kafka, int level, const char* facility, const char* message) {
  // Syslog levels: up to 3 is an error, 4 a warning. onError gets the failures of connections too.
  if (level <= 4 && strcmp(facility, "FAIL") != 0) {
    LOG_WARN("Kafka " << facility << ": " << message);
  } else {
    LOG_DEBUG("Kafka " << facility << ": " << message);
  }
}

void onError(rd_kafka_t* kafka, int error, const char* reason, void*) {
  if (error == RD_KAFKA_RESP_ERR__FATAL) {
    char text[512];
    const rd_kafka_resp_err_t cause = rd_kafka_fatal_error(kafka, text, sizeof(text));
    LOG_FATAL("Kafka's producer cannot keep events in order any more (" << rd_kafka_err2name(cause) << ": " << text
              << "); ePipe exits, and publishes what is in the log when it starts again");
  }
  // A broker that does not answer gives an error with every attempt, several a second. Each kind is logged now and then.
  static boost::mutex lock;
  static std::map<int, time_t> logged;
  boost::lock_guard<boost::mutex> guard(lock);
  const time_t now = time(nullptr);
  time_t& last = logged[error];
  if (now - last >= ERROR_LOG_SECONDS) {
    last = now;
    LOG_WARN("Kafka: " << rd_kafka_err2name(static_cast<rd_kafka_resp_err_t>(error)) << ": " << reason);
  }
}
}

EventPublisher::EventPublisher(const KafkaConfig& kafka, EventLogTailer* tailer, Admission* admission,
    std::function<Ndb*()> newHopsNdb, std::function<Ndb*()> newHopsworksNdb)
: mTailer(tailer), mAdmission(admission), mRemoverNdb(newHopsNdb()), mOverflowNdb(newHopsNdb()),
  mPublisherRules(newHopsworksNdb()), mOverflowRules(newHopsworksNdb()), mKafka(nullptr), mPublished(0), mRefused(0),
  mOverflows(0), mOverflowsWaiting(0) {
  std::vector<std::pair<std::string, std::string>> options = {
    {"bootstrap.servers", kafka.mBrokers},
    {"client.id", kafka.mClientId},
    // Keeps a partition in order through retries, and without repeats.
    {"enable.idempotence", "true"},
    {"acks", "all"},
    // No event expires while Kafka is away: later events of its file would overtake it.
    {"message.timeout.ms", "0"},
    // The partition Kafka's Java clients choose for a key.
    {"partitioner", "murmur2_random"},
    // A deleted topic stays deleted.
    {"allow.auto.create.topics", "false"},
    {"linger.ms", "5"},
    {"compression.type", "lz4"},
    {"queue.buffering.max.kbytes", "65536"},
    {"socket.keepalive.enable", "true"},
  };
  if (!kafka.mCaPath.empty()) {
    options.push_back({"security.protocol", "ssl"});
    options.push_back({"ssl.ca.location", kafka.mCaPath});
    options.push_back({"ssl.endpoint.identification.algorithm", kafka.mCheckHostname ? "https" : "none"});
  }
  if (!kafka.mCertPath.empty()) {
    options.push_back({"ssl.certificate.location", kafka.mCertPath});
    options.push_back({"ssl.key.location", kafka.mKeyPath});
  }
  char error[512];
  rd_kafka_conf_t* conf = rd_kafka_conf_new();
  for (const std::pair<std::string, std::string>& option : options) {
    if (rd_kafka_conf_set(conf, option.first.c_str(), option.second.c_str(), error, sizeof(error))
        != RD_KAFKA_CONF_OK) {
      LOG_FATAL("Kafka option " << option.first << ": " << error);
    }
  }
  rd_kafka_conf_set_opaque(conf, this);
  rd_kafka_conf_set_dr_msg_cb(conf, &EventPublisher::onDelivery);
  rd_kafka_conf_set_error_cb(conf, &onError);
  rd_kafka_conf_set_log_cb(conf, &onLog);
  mKafka = rd_kafka_new(RD_KAFKA_PRODUCER, conf, error, sizeof(error));
  if (mKafka == nullptr) {
    LOG_FATAL("Cannot set up Kafka's producer: " << error);
  }
}

void EventPublisher::start() {
  mPublisher = boost::thread(&EventPublisher::publish, this);
  mRemover = boost::thread(&EventPublisher::removeDone, this);
  mOverflowSender = boost::thread(&EventPublisher::sendOverflows, this);
}

void EventPublisher::waitToFinish() {
  mPublisher.join();
}

void EventPublisher::publish() {
  while (true) {
    const EventBatch batch = mTailer->consume();
    {
      boost::lock_guard<boost::mutex> guard(mLock);
      for (const EventRow& row : *batch) {
        mHeldTimes.insert(row.mTime);
      }
    }
    for (size_t from = 0; from < batch->size(); from += BATCH) {
      const size_t to = std::min(from + BATCH, batch->size());
      // Read after the rows, so that a change made once a rule was stored finds the rule.
      std::map<Int64, EventRules> rules;
      for (size_t i = from; i < to; i++) {
        for (Int64 dataset : {(*batch)[i].mDatasetId, (*batch)[i].mOldDatasetId}) {
          if (dataset != 0 && rules.count(dataset) == 0) {
            withNdbRetry("Reading the event rules of dataset " + std::to_string(dataset), [&]() {
              rules[dataset] = mPublisherRules.read(dataset);
            });
          }
        }
      }
      for (size_t i = from; i < to; i++) {
        boost::shared_ptr<Lease::Sending> sending = boost::make_shared<Lease::Sending>();
        while (!*sending) {
          sending.reset();
          sleepMs(100);
          sending = boost::make_shared<Lease::Sending>();
        }
        const EventRow& row = (*batch)[i];
        EventRules both = rules[row.mDatasetId];
        if (row.mOldDatasetId != 0 && row.mOldDatasetId != row.mDatasetId) {
          const EventRules& old = rules[row.mOldDatasetId];
          both.insert(both.end(), old.begin(), old.end());
        }
        const std::vector<Record> records = match(row, both);
        boost::shared_ptr<Pending> pending = boost::make_shared<Pending>();
        pending->mRow = row;
        pending->mOpen = records.size();
        pending->mSending = sending;
        if (records.empty()) {
          boost::lock_guard<boost::mutex> guard(mLock);
          mDone.push_back(pending);
        }
        for (const Record& record : records) {
          send(record.mTopic, std::to_string(row.mInodeId), RD_KAFKA_PARTITION_UA, record.mPayload,
               new Delivery{pending, nullptr, record.mDataset});
        }
      }
    }
  }
}

// Hopsworks collects the chunks of an upload of a.pdf as a.pdf.temp/1, a.pdf.temp/2 and so on.
static bool isUploadPart(const std::string& path, bool isDir) {
  static const std::string TEMP = ".temp";
  const auto endsWithTemp = [](const std::string& text) {
    return text.size() > TEMP.size() && text.compare(text.size() - TEMP.size(), TEMP.size(), TEMP) == 0;
  };
  if (isDir) {
    return endsWithTemp(path);
  }
  const size_t slash = path.rfind('/');
  return slash != std::string::npos && slash + 1 < path.size()
      && path.find_first_not_of("0123456789", slash + 1) == std::string::npos && endsWithTemp(path.substr(0, slash));
}

std::vector<EventPublisher::Record> EventPublisher::match(const EventRow& row, const EventRules& rules) {
  struct Event {
    std::string mType;
    std::string mPath;
    int mSequence;
  };
  const bool moved = row.mOperation == FileMoved;
  std::vector<Event> events;
  if (moved) {
    if (!row.mOldPath.empty()) {
      events.push_back({"moved_from", row.mOldPath, row.mLogicalTime - 1});
    }
    if (!row.mPath.empty()) {
      events.push_back({"moved_to", row.mPath, row.mLogicalTime});
    }
  } else if (typeOf(row.mOperation) != nullptr) {
    events.push_back({typeOf(row.mOperation), row.mPath, row.mLogicalTime});
  }

  std::vector<Record> records;
  for (const Event& event : events) {
    // What is moved to or from such a name is a member's own.
    if (!moved && isUploadPart(event.mPath, row.mIsDir)) {
      continue;
    }
    std::map<std::string, EventRules> matching;
    for (const EventRule& rule : rules) {
      if (moved && row.mIsDir ? rule.matchesMovedDir(event.mType, event.mPath)
          : rule.matches(event.mType, event.mPath, row.mIsDir)) {
        matching[rule.mTopic].push_back(rule);
      }
    }
    for (const auto& topic : matching) {
      const EventRule& rule = topic.second.front();
      Json json(std::to_string(row.mInodeId) + "-" + std::to_string(event.mSequence), event.mType, rule, row.mTime);
      json.text("path", event.mPath);
      // Members of a project may not know the paths of another project's files.
      if (events.size() == 2 && row.mDatasetId == row.mOldDatasetId) {
        const bool from = event.mSequence != row.mLogicalTime;
        json.text(from ? "new_path" : "old_path", from ? row.mPath : row.mOldPath);
      }
      json.flag("is_dir", row.mIsDir);
      json.number("size", row.mSize);
      json.number("inode", row.mInodeId);
      json.number("sequence", event.mSequence);
      if (!row.mUser.empty()) {
        json.text("user", row.mUser);
      }
      std::vector<std::string> names;
      for (const EventRule& each : topic.second) {
        names.push_back(each.mName);
      }
      records.push_back({topic.first, json.finish(names), rule.mDatasetInodeId});
    }
  }
  return records;
}

void EventPublisher::send(const std::string& topic, const std::string& key, int partition, const std::string& payload,
    Delivery* delivery) {
  while (true) {
    if (!Lease::get()->confirmed()) {
      sleepMs(100);
      continue;
    }
    const rd_kafka_resp_err_t error = rd_kafka_producev(mKafka, RD_KAFKA_V_TOPIC(topic.c_str()),
        RD_KAFKA_V_PARTITION(partition), RD_KAFKA_V_KEY(key.empty() ? nullptr : key.data(), key.size()),
        RD_KAFKA_V_VALUE(const_cast<char*>(payload.data()), payload.size()), RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
        RD_KAFKA_V_OPAQUE(delivery), RD_KAFKA_V_END);
    if (error == RD_KAFKA_RESP_ERR_NO_ERROR) {
      return;
    }
    // After a fatal error onError ends the process.
    if (error != RD_KAFKA_RESP_ERR__QUEUE_FULL && error != RD_KAFKA_RESP_ERR__FATAL) {
      answered(delivery, error);
      return;
    }
    sleepMs(10);
  }
}

void EventPublisher::onDelivery(rd_kafka_t* kafka, const rd_kafka_message_t* message, void* publisher) {
  static_cast<EventPublisher*>(publisher)->answered(static_cast<Delivery*>(message->_private), message->err);
}

void EventPublisher::answered(Delivery* answered, int error) {
  const std::unique_ptr<Delivery> delivery(answered);
  if (error == RD_KAFKA_RESP_ERR__FATAL) {
    // The row stays in the log, for the process that comes after onError has ended this one.
    return;
  }
  boost::lock_guard<boost::mutex> guard(mLock);
  if (error != RD_KAFKA_RESP_ERR_NO_ERROR) {
    if (mRefused++ % 1000 == 0) {
      LOG_WARN("Kafka refused an event of dataset " << delivery->mDataset << ", " << mRefused << " so far: "
               << rd_kafka_err2str(static_cast<rd_kafka_resp_err_t>(error)));
    }
  } else {
    mPublished++;
  }
  if (delivery->mOverflow) {
    delivery->mOverflow->mOpen--;
    delivery->mOverflow->mFailed |= error != RD_KAFKA_RESP_ERR_NO_ERROR;
    return;
  }
  Pending& pending = *delivery->mPending;
  if (error != RD_KAFKA_RESP_ERR_NO_ERROR) {
    pending.mRefused.insert(delivery->mDataset);
  }
  if (--pending.mOpen == 0) {
    mDone.push_back(delivery->mPending);
  }
}

void EventPublisher::removeDone() {
  EventLogTable log;
  while (true) {
    // Calls onDelivery and onError.
    rd_kafka_poll(mKafka, 50);
    std::vector<boost::shared_ptr<Pending>> done;
    {
      boost::lock_guard<boost::mutex> guard(mLock);
      done.swap(mDone);
    }
    for (size_t from = 0; from < done.size(); from += DELETE_BATCH) {
      const size_t to = std::min(from + DELETE_BATCH, done.size());
      std::vector<EventRow> rows;
      std::set<Int64> refused;
      for (size_t i = from; i < to; i++) {
        rows.push_back(done[i]->mRow);
        refused.insert(done[i]->mRefused.begin(), done[i]->mRefused.end());
      }
      withNdbRetry("Deleting published events", [&]() { log.remove(mRemoverNdb.get(), rows, refused, nowMs()); });
      for (const EventRow& row : rows) {
        mAdmission->release(EventLogTable::key(row));
      }
      boost::lock_guard<boost::mutex> guard(mLock);
      for (const EventRow& row : rows) {
        mHeldTimes.erase(mHeldTimes.find(row.mTime));
      }
    }
  }
}

void EventPublisher::sendOverflows() {
  struct Sent {
    boost::shared_ptr<Overflow> mOverflow;
    ptime mAt;
  };
  EventLogTable log;
  std::map<Int64, Sent> sent;
  while (true) {
    std::vector<Int64> waiting;
    withNdbRetry("Reading the overflows", [&]() { waiting = log.getOverflows(mOverflowNdb.get()); });
    {
      boost::lock_guard<boost::mutex> guard(mLock);
      mOverflowsWaiting = waiting.size();
    }
    for (Int64 dataset : waiting) {
      auto last = sent.find(dataset);
      if (last != sent.end()) {
        Overflow overflow;
        {
          boost::lock_guard<boost::mutex> guard(mLock);
          overflow = *last->second.mOverflow;
        }
        if (overflow.mOpen > 0 || (overflow.mFailed
            && Utils::getTimeDiffInMilliseconds(last->second.mAt, Utils::getCurrentTime()) < OVERFLOW_RETRY_MS)) {
          continue;
        }
        sent.erase(last);
        if (!overflow.mFailed) {
          bool covered = false;
          withNdbRetry("Deleting an overflow", [&]() { covered = log.finishOverflow(mOverflowNdb.get(), dataset); });
          if (covered) {
            boost::lock_guard<boost::mutex> guard(mLock);
            mOverflows++;
            continue;
          }
        }
      }
      withNdbRetry("Changing an overflow", [&]() { log.startOverflow(mOverflowNdb.get(), dataset); });
      // Read after that: a change that is left out from now on sends another overflow, to the rules there are then.
      EventRules rules;
      withNdbRetry("Reading the event rules of dataset " + std::to_string(dataset), [&]() {
        rules = mOverflowRules.read(dataset);
      });
      const Lease::Sending sending;
      if (sending) {
        sent[dataset] = {sendOverflow(dataset, rules), Utils::getCurrentTime()};
      }
    }
    sleepMs(OVERFLOW_CHECK_MS);
  }
}

boost::shared_ptr<EventPublisher::Overflow> EventPublisher::sendOverflow(Int64 dataset, const EventRules& rules) {
  boost::shared_ptr<Overflow> overflow = boost::make_shared<Overflow>();
  std::map<std::string, EventRules> topics;
  for (const EventRule& rule : rules) {
    topics[rule.mTopic].push_back(rule);
  }
  const Int64 now = nowMs();
  for (const auto& topic : topics) {
    const int partitions = countPartitions(topic.first);
    std::vector<std::string> names;
    for (const EventRule& rule : topic.second) {
      names.push_back(rule.mName);
    }
    Json json("overflow-" + std::to_string(dataset) + "-" + std::to_string(now), "overflow", topic.second.front(), now);
    const std::string payload = json.finish(names);
    LOG_WARN("Changes in dataset " << topic.second.front().mProject << "/" << topic.second.front().mDataset
             << " were left out: tells the readers of topic " << topic.first);
    {
      boost::lock_guard<boost::mutex> guard(mLock);
      overflow->mOpen += partitions;
      overflow->mFailed |= partitions == 0;
    }
    for (int partition = 0; partition < partitions; partition++) {
      send(topic.first, "", partition, payload, new Delivery{nullptr, overflow, dataset});
    }
  }
  return overflow;
}

int EventPublisher::countPartitions(const std::string& topic) {
  rd_kafka_topic_t* handle = rd_kafka_topic_new(mKafka, topic.c_str(), nullptr);
  if (handle == nullptr) {
    return 0;
  }
  const rd_kafka_metadata_t* metadata = nullptr;
  int partitions = 0;
  const rd_kafka_resp_err_t error = rd_kafka_metadata(mKafka, 0, handle, &metadata, 5000);
  if (error == RD_KAFKA_RESP_ERR_NO_ERROR) {
    partitions = metadata->topic_cnt == 1 ? metadata->topics[0].partition_cnt : 0;
    rd_kafka_metadata_destroy(metadata);
  } else {
    LOG_WARN("Cannot read the partitions of topic " << topic << ": " << rd_kafka_err2str(error));
  }
  rd_kafka_topic_destroy(handle);
  return partitions;
}

std::string EventPublisher::getMetrics() {
  const size_t rows = mAdmission->admitted();
  boost::lock_guard<boost::mutex> guard(mLock);
  const double oldest = mHeldTimes.empty() ? 0 : std::max<Int64>(0, nowMs() - *mHeldTimes.begin()) / 1000.0;
  std::stringstream out;
  out << "epipe_events_pending_log_rows " << rows << std::endl;
  out << "epipe_events_oldest_pending_seconds " << oldest << std::endl;
  out << "epipe_events_published_total " << mPublished << std::endl;
  out << "epipe_events_refused_total " << mRefused << std::endl;
  out << "epipe_events_overflows_total " << mOverflows << std::endl;
  out << "epipe_events_overflows_waiting " << mOverflowsWaiting << std::endl;
  return out.str();
}
