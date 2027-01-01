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

#ifndef TABLETAILER_H
#define TABLETAILER_H

#include "Utils.h"
#include "Admission.h"
#include "tables/DBWatchTable.h"
#include <chrono>
#include <functional>
#include <limits>

enum Barrier {
  EPOCH = 0,
  GCI = 1
};

// What a tailer of a log table needs to read the log again.
struct CatchUpConf {
  // Its own Ndb: the tailer thread polls events on the other one.
  Ndb* mScanNdb;
  Admission* mAdmission;
  // Events a catch-up holds back while it reads the log; past that it reads the log again.
  size_t mBufferCap;
  // A new Ndb for the tailer's events. After an event buffer overflow RonDB delivers nothing more
  // to the old one until new data arrives, which may be never.
  std::function<Ndb*()> mNewNdb;
  // Told true once the tailer is subscribed to its log's events, and false when it no longer is.
  std::function<void(bool)> mFollowing;
  // Told how many rows were found in the log whose events never came.
  std::function<void(size_t)> mMissed;
};

/*
 * Follows a table's events. For a log table, whose rows stay until ePipe deletes them, the log is
 * the source of truth and events only a fast path to it: whenever events may have been missed (at
 * start, after an event gap or a RonDB failure) or the pipeline has no room for them, the tailer
 * stops passing events on and reads the log instead, then hands over to events again.
 *
 * The hand-over is cut at a GCI. Rows of GCIs below the cut are read from the log, once every
 * epoch of those GCIs has arrived; events of GCIs from the cut on are held back and passed on
 * after the read. The two sets do not overlap, and every row of a file read from the log is
 * older than every event of it held back, so a file's changes stay in order.
 *
 * RonDB does not report every event it loses, as when a data node stops. So the tailer looks for rows
 * in the log that never came as events, and subscribes again when no epoch arrives any more.
 */
template<typename TableRow>
class TableTailer {
public:
  // A tailer of a log table (DBWatchTable::isLog).
  TableTailer(Ndb* ndb, DBWatchTable<TableRow>* table, const int poll_maxTimeToWait,
              const Barrier barrier, CatchUpConf catchUp);

  // A tailer of any other table: events lost stay lost.
  TableTailer(Ndb* ndb, DBWatchTable<TableRow>* table, const int poll_maxTimeToWait,
              const Barrier barrier);

  void start();
  void waitToFinish();
  virtual ~TableTailer();

protected:
  // Called on the tailer thread; NdbRetryableError retries it.
  virtual void handleEvent(NdbDictionary::Event::TableEvent eventType, TableRow pre, TableRow row) = 0;
  // Called once the events handed to handleEvent since the last call make up whole epochs, or
  // whole GCIs for a GCI barrier.
  virtual void barrierChanged();
  // Called when events were missed, once RonDB holds every change whose row the coming read of the log gives.
  virtual void beforeSweep();

  Ndb* mNdbConnection;

private:
  struct Event {
    NdbDictionary::Event::TableEvent mType;
    TableRow mPre;
    TableRow mRow;
  };

  struct HeldEpoch {
    Uint64 mGci;
    std::vector<Event> mEvents;
  };

  enum Mode {
    LIVE,
    // Waits for every epoch of the GCIs below the cut.
    AWAIT_CUT,
    // Reads the log below the cut.
    SWEEP,
    // Has read the log; waits for room for the events held back.
    REPLAY
  };

  void run();
  void createListenerEvent();
  void subscribe();
  void unsubscribe();
  void resubscribe(const std::string& why, bool clusterFailure);
  void poll();
  void endEpoch();
  void checkLog();
  bool admit(const std::vector<Event>& events);
  void deliver(std::vector<Event>& events, Uint64 gci);
  void startCatchUp(const std::string& why);
  void cutAgain(const std::string& why);
  void sweep();
  void replay();
  bool isLogTailer() const;
  const char* getEventName(NdbDictionary::Event::TableEvent event);

  typedef std::chrono::steady_clock Clock;
  // An epoch comes ten times a second. Longer than RonDB takes to give up a data node that hangs.
  static constexpr std::chrono::seconds EPOCH_TIMEOUT{60};
  static constexpr std::chrono::seconds LOG_CHECK_INTERVAL{60};

  bool mStarted;
  boost::thread mThread;

  const std::string mEventName;
  DBWatchTable<TableRow>* mTable;
  const int mPollMaxTimeToWait;
  const Barrier mBarrier;
  const CatchUpConf mCatchUp;

  NdbEventOperation* mEventOp;
  std::vector<NdbRecAttr*> mRecAttr;
  std::vector<NdbRecAttr*> mRecAttrPre;
  bool mEventDefined;
  // Set while subscribing again after a cluster failure, which keeps the event unless RonDB was
  // initially restarted.
  bool mAfterClusterFailure;
  ptime mSubscribedAt;

  // The epoch being received and its events; 0 between epochs.
  Uint64 mEpoch;
  std::vector<Event> mEpochEvents;
  bool mEpochLost;
  // The highest GCI of a whole epoch since the subscription started; 0 before the first.
  Uint64 mLastGci;
  Uint64 mLastDeliveredGci;
  // When the last whole epoch came, or the subscription started.
  Clock::time_point mLastEpochAt;
  Clock::time_point mLogCheckedAt;

  Mode mMode;
  // 0 until the first epoch after a subscription sets it.
  Uint64 mCutGci;
  std::vector<HeldEpoch> mHeld;
  size_t mHeldEvents;
  // False once an event from the cut on could not be held: the log is read again with a later cut.
  bool mHeldAll;
  Int64 mCursor;
  std::string mCatchUpReason;
  ptime mCatchUpStart;
  size_t mCatchUpRows;
};

template<typename TableRow>
constexpr std::chrono::seconds TableTailer<TableRow>::EPOCH_TIMEOUT;
template<typename TableRow>
constexpr std::chrono::seconds TableTailer<TableRow>::LOG_CHECK_INTERVAL;

template<typename TableRow>
TableTailer<TableRow>::TableTailer(Ndb* ndb, DBWatchTable<TableRow>* table,
    const int poll_maxTimeToWait, const Barrier barrier, CatchUpConf catchUp)
: mNdbConnection(ndb), mStarted(false), mEventName(Utils::concat("tail-", table->getName())),
  mTable(table), mPollMaxTimeToWait(poll_maxTimeToWait), mBarrier(barrier), mCatchUp(catchUp),
  mEventOp(nullptr), mEventDefined(false), mAfterClusterFailure(false), mEpoch(0), mEpochLost(false), mLastGci(0),
  mLastDeliveredGci(0), mMode(LIVE), mCutGci(0), mHeldEvents(0), mHeldAll(true),
  mCursor(std::numeric_limits<Int64>::min()), mCatchUpRows(0) {
}

template<typename TableRow>
TableTailer<TableRow>::TableTailer(Ndb* ndb, DBWatchTable<TableRow>* table,
    const int poll_maxTimeToWait, const Barrier barrier)
: TableTailer(ndb, table, poll_maxTimeToWait, barrier, CatchUpConf{nullptr, nullptr, 0, nullptr, nullptr, nullptr}) {
}

template<typename TableRow>
bool TableTailer<TableRow>::isLogTailer() const {
  return mCatchUp.mAdmission != nullptr && mCatchUp.mScanNdb != nullptr && mTable->isLog();
}

template<typename TableRow>
void TableTailer<TableRow>::start() {
  if (mStarted) {
    return;
  }
  mThread = boost::thread(&TableTailer::run, this);
  mStarted = true;
}

template<typename TableRow>
void TableTailer<TableRow>::waitToFinish() {
  if (mStarted) {
    mThread.join();
  }
}

template<typename TableRow>
void TableTailer<TableRow>::run() {
  try {
    subscribe();
    if (isLogTailer()) {
      startCatchUp("start");
    } else {
      LOG_INFO(mTable->getName() << " follows events");
    }
    while (true) {
      poll();
      if (mMode == SWEEP) {
        sweep();
      } else if (mMode == REPLAY) {
        replay();
      } else if (mMode == LIVE) {
        checkLog();
      }
    }
  } catch (boost::thread_interrupted&) {
    LOG_ERROR("Thread is stopped");
  }
}

template<typename TableRow>
void TableTailer<TableRow>::createListenerEvent() {
  NdbDictionary::Dictionary *myDict = mNdbConnection->getDictionary();
  const NdbDictionary::Table *table = myDict->getTable(mTable->getName().c_str());
  if (!table) {
    throw NdbRetryableError(mTable->getName(), myDict->getNdbError());
  }

  NdbDictionary::Event myEvent(mEventName.c_str(), *table);
  for (evtvec_size_type i = 0; i < mTable->getNoEvents(); i++) {
    myEvent.addTableEvent(mTable->getEvent(i));
  }
  myEvent.addTableEvent(NdbDictionary::Event::TE_DROP);
  myEvent.addTableEvent(NdbDictionary::Event::TE_NODE_FAILURE);
  myEvent.setReportOptions(NdbDictionary::Event::ER_UPDATED | NdbDictionary::Event::ER_DDL);
  for (strvec_size_type i = 0; i < mTable->getNoColumns(); i++) {
    myEvent.addEventColumn(mTable->getColumn(i).c_str());
  }

  if (myDict->createEvent(myEvent) == 0) {
    return;
  }
  if (myDict->getNdbError().classification != NdbError::SchemaObjectExists) {
    throw NdbRetryableError(mTable->getName(), myDict->getNdbError());
  }
  // An existing event may predate a change to the table or to the columns ePipe reads.
  LOG_DEBUG("Event creation failed, event exists, dropping Event...");
  if (myDict->dropEvent(mEventName.c_str(), 1) || myDict->createEvent(myEvent)) {
    throw NdbRetryableError(mTable->getName(), myDict->getNdbError());
  }
}

template<typename TableRow>
void TableTailer<TableRow>::subscribe() {
  for (int attempt = 1;; attempt++) {
    try {
      if (!mEventDefined) {
        createListenerEvent();
        mEventDefined = true;
      }
      // Lets each epoch arrive, events or not, so a cut needs no traffic on the table.
      mNdbConnection->setEventBufferQueueEmptyEpoch(true);
      mEventOp = mNdbConnection->createEventOperation(mEventName.c_str());
      if (mEventOp == nullptr) {
        NdbError error = mNdbConnection->getNdbError();
        // 4710, Event not found: dropped with the table or lost in an initial restart.
        if (error.code == 4710 && mAfterClusterFailure) {
          LOG_FATAL(mTable->getName() << ": the event ePipe defined on it is gone after a cluster failure: RonDB "
                    "was initially restarted and lost its data. Either restore RonDB from a backup, after which "
                    "ePipe carries on, or start ePipe with reindex = true (EPIPE_REINDEX=true) to rebuild the "
                    "index from what RonDB holds.");
        }
        // 241, Invalid schema object version: defined on a table that was replaced since.
        mEventDefined = error.code != 4710 && error.code != 241;
        throw NdbRetryableError(mTable->getName(), error);
      }
      mRecAttr.assign(mTable->getNoColumns(), nullptr);
      mRecAttrPre.assign(mTable->getNoColumns(), nullptr);
      for (strvec_size_type i = 0; i < mTable->getNoColumns(); i++) {
        mRecAttr[i] = mEventOp->getValue(mTable->getColumn(i).c_str());
        mRecAttrPre[i] = mEventOp->getPreValue(mTable->getColumn(i).c_str());
      }
      if (mEventOp->execute() != 0) {
        NdbError error = mEventOp->getNdbError();
        unsubscribe();
        throw NdbRetryableError(mTable->getName(), error);
      }
      LOG_INFO(mTable->getName() << " subscribed to its events");
      mSubscribedAt = Utils::getCurrentTime();
      mLastEpochAt = Clock::now();
      if (mCatchUp.mFollowing) {
        mCatchUp.mFollowing(true);
      }
      return;
    } catch (const NdbRetryableError& e) {
      if (attempt == 1 || attempt % 20 == 0) {
        LOG_WARN(mTable->getName() << " waits to subscribe to its events, attempt " << attempt << ": " << e.what());
      }
      // A table definition cached from before a RonDB restart may be stale.
      mNdbConnection->getDictionary()->invalidateTable(mTable->getName().c_str());
      boost::this_thread::sleep(boost::posix_time::milliseconds(std::min(5000, 100 << std::min(attempt, 6))));
    }
  }
}

template<typename TableRow>
void TableTailer<TableRow>::unsubscribe() {
  if (mEventOp != nullptr) {
    mNdbConnection->dropEventOperation(mEventOp);
    mEventOp = nullptr;
  }
}

template<typename TableRow>
void TableTailer<TableRow>::resubscribe(const std::string& why, bool clusterFailure) {
  LOG_WARN(mTable->getName() << ": " << why << "; subscribing to its events again");
  if (mCatchUp.mFollowing) {
    mCatchUp.mFollowing(false);
  }
  barrierChanged();
  mEpochEvents.clear();
  mEpochLost = false;
  mEpoch = 0;
  mLastGci = 0;
  mLastDeliveredGci = 0;
  // RonDB lets ePipe reconnect after a cluster failure only once its event operations are dropped.
  unsubscribe();
  if (mCatchUp.mNewNdb) {
    delete mNdbConnection;
    mNdbConnection = mCatchUp.mNewNdb();
  }
  mAfterClusterFailure = clusterFailure;
  subscribe();
  mAfterClusterFailure = false;
  if (isLogTailer()) {
    startCatchUp(why);
  } else {
    LOG_ERROR(mTable->getName() << ": events while it was not subscribed are lost");
    mMode = LIVE;
  }
}

template<typename TableRow>
void TableTailer<TableRow>::poll() {
  int timeout = mMode == LIVE ? mPollMaxTimeToWait : std::min(mPollMaxTimeToWait, 200);
  if (mNdbConnection->pollEvents2(timeout) < 0) {
    LOG_WARN(mTable->getName() << " failed to poll for events: " << mNdbConnection->getNdbError().message);
  }
  // Not the time after the events are handled, which can take long while OpenSearch or Kafka is away.
  const Clock::time_point polledAt = Clock::now();
  NdbEventOperation* op;
  while ((op = mNdbConnection->nextEvent2()) != nullptr) {
    Uint64 epoch = op->getEpoch();
    if (mEpoch != 0 && epoch != mEpoch) {
      endEpoch();
    }
    mEpoch = epoch;
    NdbDictionary::Event::TableEvent type = op->getEventType2();
    switch (type) {
      case NdbDictionary::Event::TE_INSERT:
      case NdbDictionary::Event::TE_DELETE:
      case NdbDictionary::Event::TE_UPDATE:
        mEpochEvents.push_back({type, mTable->getRow(mRecAttrPre.data()), mTable->getRow(mRecAttr.data())});
        break;
      case NdbDictionary::Event::TE_NODE_FAILURE:
        LOG_WARN(mTable->getName() << ": " << getEventName(type) << " in epoch " << epoch << ", events may be lost");
        mEpochLost = true;
        break;
      case NdbDictionary::Event::TE_INCONSISTENT:
        // The epoch may be the first of a gap for lack of memory as well, which RonDB then does not report.
      case NdbDictionary::Event::TE_OUT_OF_MEMORY:
        resubscribe(std::string("events lost: ") + getEventName(type) + " in epoch " + std::to_string(epoch), false);
        return;
      case NdbDictionary::Event::TE_DROP:
        LOG_FATAL(mTable->getName() << " was dropped, as when a change of its schema replaces it; ePipe exits, and "
                  "follows the new table when it starts again");
        break;
      case NdbDictionary::Event::TE_CLUSTER_FAILURE:
      case NdbDictionary::Event::TE_ALTER:
      case NdbDictionary::Event::TE_STOP:
        resubscribe(std::string(getEventName(type)) + " in epoch " + std::to_string(epoch),
                    type == NdbDictionary::Event::TE_CLUSTER_FAILURE);
        return;
      default:
        break;
    }
  }
  // pollEvents2 queues whole epochs only: having taken every event queued, the last epoch is whole.
  if (mEpoch != 0) {
    endEpoch();
  }
  // nextEvent2 skips the TE_CLUSTER_FAILURE of an operation the failure already stopped, so the
  // failure shows only here. The flag clears with the first epoch of a new subscription.
  if (!mNdbConnection->isExpectingHigherQueuedEpochs()
      && Utils::getTimeDiffInSeconds(mSubscribedAt, Utils::getCurrentTime()) > 5) {
    resubscribe("cluster failure", true);
  } else if (polledAt - mLastEpochAt > EPOCH_TIMEOUT) {
    // RonDB's client waits for ever for the first epoch that it has not got from every data node.
    resubscribe("no epoch for " + std::to_string(EPOCH_TIMEOUT.count()) + " s", false);
  }
}

// Every row of a GCI whose epochs have all come was admitted, and is released only once it is deleted.
template<typename TableRow>
void TableTailer<TableRow>::checkLog() {
  if (!isLogTailer() || Clock::now() - mLogCheckedAt < LOG_CHECK_INTERVAL) {
    return;
  }
  // Taken before the read, which can give rows that are released while it runs.
  const boost::unordered_set<std::string> inPipeline = mCatchUp.mAdmission->keys();
  size_t missed = 0;
  try {
    mTable->scanLog(mCatchUp.mScanNdb, std::numeric_limits<Int64>::min(), [&](const TableRow& row, Uint64 gci, Int64) {
      // More epochs of the last GCI may come.
      if (gci < mLastGci && !mTable->staysInLog(row) && inPipeline.find(mTable->getPKStr(row)) == inPipeline.end()) {
        missed++;
      }
      return true;
    });
  } catch (const NdbRetryableError& e) {
    LOG_WARN(mTable->getName() << " could not look for all missed events: " << e.what());
  }
  mLogCheckedAt = Clock::now();
  if (missed > 0) {
    if (mCatchUp.mMissed) {
      mCatchUp.mMissed(missed);
    }
    startCatchUp("the events of " + std::to_string(missed) + " rows never came");
  }
}

template<typename TableRow>
void TableTailer<TableRow>::endEpoch() {
  Uint64 gci = mEpoch >> 32;
  std::vector<Event> events;
  events.swap(mEpochEvents);
  bool lost = mEpochLost;
  mEpochLost = false;
  mEpoch = 0;
  mLastEpochAt = Clock::now();
  mLastGci = std::max(mLastGci, gci);

  if (mMode == LIVE) {
    if (lost) {
      if (isLogTailer()) {
        startCatchUp("events lost in GCI " + std::to_string(gci));
        return;
      }
      LOG_ERROR(mTable->getName() << ": events of GCI " << gci << " lost");
    }
    if (isLogTailer() && !admit(events)) {
      startCatchUp("the pipeline is full");
      return;
    }
    deliver(events, gci);
    return;
  }

  if (mCutGci == 0) {
    mCutGci = gci + 1;
  }
  if (gci >= mCutGci && mHeldAll) {
    if (lost || mHeldEvents + events.size() > mCatchUp.mBufferCap) {
      LOG_INFO(mTable->getName() << ": " << (lost ? "events lost" : "too many events")
               << " while catching up; the log will be read again");
      mHeldAll = false;
      mHeld.clear();
      mHeldEvents = 0;
    } else if (!events.empty()) {
      mHeldEvents += events.size();
      mHeld.push_back({gci, std::move(events)});
    }
  }
  if (mMode == AWAIT_CUT && mLastGci >= mCutGci) {
    LOG_INFO(mTable->getName() << " reads the log below GCI " << mCutGci);
    beforeSweep();
    mMode = SWEEP;
    mCursor = std::numeric_limits<Int64>::min();
  }
}

template<typename TableRow>
bool TableTailer<TableRow>::admit(const std::vector<Event>& events) {
  if (events.empty()) {
    return true;
  }
  std::vector<std::string> keys;
  keys.reserve(events.size());
  for (const Event& event : events) {
    keys.push_back(mTable->getPKStr(event.mRow));
  }
  return mCatchUp.mAdmission->tryAdmit(keys);
}

template<typename TableRow>
void TableTailer<TableRow>::deliver(std::vector<Event>& events, Uint64 gci) {
  if (mBarrier == GCI && gci != mLastDeliveredGci) {
    barrierChanged();
  }
  for (Event& event : events) {
    withNdbRetry(mTable->getName() + " event", [&]() {
      handleEvent(event.mType, event.mPre, event.mRow);
    });
  }
  if (mBarrier == EPOCH) {
    barrierChanged();
  }
  mLastDeliveredGci = gci;
}

template<typename TableRow>
void TableTailer<TableRow>::startCatchUp(const std::string& why) {
  // What was admitted goes ahead of what the log gives.
  barrierChanged();
  mCatchUpReason = why;
  mCatchUpStart = Utils::getCurrentTime();
  mCatchUpRows = 0;
  LOG_INFO(mTable->getName() << " catches up from the log: " << why);
  cutAgain(why);
}

template<typename TableRow>
void TableTailer<TableRow>::cutAgain(const std::string& why) {
  mMode = AWAIT_CUT;
  // Without a whole epoch since subscribing, the first one sets the cut.
  mCutGci = mLastGci == 0 ? 0 : mLastGci + 1;
  mHeld.clear();
  mHeldEvents = 0;
  mHeldAll = true;
}

template<typename TableRow>
void TableTailer<TableRow>::sweep() {
  Admission* admission = mCatchUp.mAdmission;
  size_t room = admission->room();
  // Each pass reads the log from the cursor on: wait for room for a good share of it.
  if (room == 0 || room < std::min<size_t>(admission->capacity() / 4, 10000)) {
    return;
  }
  // Rows released during the pass may still be read by it, and are not to be passed on again.
  const boost::unordered_set<std::string> inPipeline = admission->keys();
  std::vector<TableRow> rows;
  std::vector<std::string> keys;
  bool full = false;
  Int64 resumeAt = mCursor;
  try {
    mTable->scanLog(mCatchUp.mScanNdb, mCursor, [&](const TableRow& row, Uint64 gci, Int64 key) {
      if (gci >= mCutGci || mTable->staysInLog(row)) {
        return true;
      }
      std::string pk = mTable->getPKStr(row);
      if (inPipeline.find(pk) != inPipeline.end()) {
        return true;
      }
      if (rows.size() >= room) {
        // Rows of this key already taken are admitted and skipped next time.
        full = true;
        resumeAt = key;
        return false;
      }
      rows.push_back(row);
      keys.push_back(pk);
      return true;
    });
  } catch (const NdbRetryableError& e) {
    LOG_WARN(mTable->getName() << " waits for RonDB to read the log: " << e.what());
    boost::this_thread::sleep(boost::posix_time::milliseconds(500));
    return;
  }
  if (!rows.empty()) {
    // Only this thread admits rows of this log, and room only grew since it was read.
    admission->tryAdmit(keys);
    for (TableRow& row : rows) {
      withNdbRetry(mTable->getName() + " row from the log", [&]() {
        handleEvent(NdbDictionary::Event::TE_INSERT, row, row);
      });
      // Handed on as a copy: many large rows are not to be held twice. Assigning an empty row would keep the memory of
      // its strings.
      const TableRow done = std::move(row);
    }
    barrierChanged();
    mCatchUpRows += rows.size();
  }
  if (full) {
    mCursor = resumeAt;
    return;
  }
  if (mHeldAll) {
    mMode = REPLAY;
  } else {
    LOG_INFO(mTable->getName() << " read the log below GCI " << mCutGci << " and reads it again");
    cutAgain(mCatchUpReason);
  }
}

template<typename TableRow>
void TableTailer<TableRow>::replay() {
  if (!mHeldAll) {
    cutAgain(mCatchUpReason);
    return;
  }
  if (mCatchUp.mAdmission->room() < mHeldEvents) {
    return;
  }
  for (HeldEpoch& epoch : mHeld) {
    admit(epoch.mEvents);
    deliver(epoch.mEvents, epoch.mGci);
  }
  LOG_INFO(mTable->getName() << " caught up (" << mCatchUpReason << "): " << mCatchUpRows
           << " rows from the log and " << mHeldEvents << " held events in "
           << Utils::getTimeDiffInMilliseconds(mCatchUpStart, Utils::getCurrentTime()) << " ms");
  mHeld.clear();
  mHeldEvents = 0;
  mMode = LIVE;
}

template<typename TableRow>
const char* TableTailer<TableRow>::getEventName(NdbDictionary::Event::TableEvent event) {
  switch (event) {
    case NdbDictionary::Event::TE_INSERT:
      return "INSERT";
    case NdbDictionary::Event::TE_DELETE:
      return "DELETE";
    case NdbDictionary::Event::TE_UPDATE:
      return "UPDATE";
    case NdbDictionary::Event::TE_DROP:
      return "DROP";
    case NdbDictionary::Event::TE_ALTER:
      return "ALTER";
    case NdbDictionary::Event::TE_CREATE:
      return "CREATE";
    case NdbDictionary::Event::TE_GCP_COMPLETE:
      return "GCP_COMPLETE";
    case NdbDictionary::Event::TE_CLUSTER_FAILURE:
      return "CLUSTER_FAILURE";
    case NdbDictionary::Event::TE_STOP:
      return "STOP";
    case NdbDictionary::Event::TE_NODE_FAILURE:
      return "NODE_FAILURE";
    case NdbDictionary::Event::TE_SUBSCRIBE:
      return "SUBSCRIBE";
    case NdbDictionary::Event::TE_UNSUBSCRIBE:
      return "UNSUBSCRIBE";
    case NdbDictionary::Event::TE_EMPTY:
      return "EMPTY";
    case NdbDictionary::Event::TE_INCONSISTENT:
      return "INCONSISTENT";
    case NdbDictionary::Event::TE_OUT_OF_MEMORY:
      return "OUT_OF_MEMORY";
    case NdbDictionary::Event::TE_ALL:
      return "ALL";
  }
  return "UNKOWN";
}

template<typename TableRow>
void TableTailer<TableRow>::barrierChanged() {
  //do nothing
}

template<typename TableRow>
void TableTailer<TableRow>::beforeSweep() {
}

template<typename TableRow>
TableTailer<TableRow>::~TableTailer() {
  delete mNdbConnection;
}
#endif /* TABLETAILER_H */
