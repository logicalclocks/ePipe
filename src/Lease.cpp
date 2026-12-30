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

#include "Lease.h"
#include <ctime>

std::atomic<Lease*> Lease::sLease(nullptr);

namespace {
void sleepMs(Int64 ms) {
  boost::this_thread::sleep(boost::posix_time::milliseconds(std::max<Int64>(ms, 0)));
}
}

Lease::Lease(std::function<Ndb*()> newNdb, const std::string& service, const std::string& instance,
    const std::string& apartFrom, LeaseTimes times)
: DBTableBase("epipe_lease"), mService(service), mInstance(instance), mApartFrom(apartFrom), mTimes(times),
  mNdb(newNdb()), mHandOverNdb(newNdb()), mTable(nullptr), mHeld(false), mStopped(false), mTerm(0), mConfirmedAt(0),
  mSending(0), mCandidateReady(false), mHeldSince(0), mCandidateBeat(0), mCandidateSeenAt(0), mCandidateReadySince(-1) {
  sLease = this;
}

Int64 Lease::nowMs() {
  timespec time;
  clock_gettime(CLOCK_BOOTTIME, &time);
  return static_cast<Int64>(time.tv_sec) * 1000 + time.tv_nsec / 1000000;
}

bool Lease::confirmed() const {
  return mHeld && nowMs() - mConfirmedAt < mTimes.mPauseMs;
}

bool Lease::mayWork() const {
  return confirmed() && !mStopped;
}

Lease::Sending::Sending() : mLease(Lease::get()), mAllowed(true) {
  if (mLease != nullptr) {
    // Counted before the check, so that handOver either sees this request or has already stopped it.
    mLease->mSending++;
    mAllowed = mLease->mayWork();
  }
}

Lease::Sending::~Sending() {
  if (mLease != nullptr) {
    mLease->mSending--;
  }
}

void Lease::acquire() {
  LOG_INFO("Instance " << mInstance << " stands by for " << mService);
  LeaseRow seen;
  Int64 seenAt = -1;
  Int64 stoodByAt = nowMs() - mTimes.mRenewMs;
  for (int attempt = 1; !mHeld; attempt++) {
    std::string failure;
    try {
      const Int64 before = nowMs();
      const LeaseRow row = read(mNdb.get(), mService);
      const Int64 now = nowMs();
      // A slow read may give a row the holder has renewed since.
      const bool same = seenAt >= 0 && now - before < mTimes.mRenewMs && row.mHolder == seen.mHolder
          && row.mTerm == seen.mTerm && row.mBeat == seen.mBeat;
      if (!same) {
        seen = row;
        seenAt = now;
      }
      watchCandidate(row);
      // Only a read that fails starts the count again: a lock that keeps this instance from writing says nothing
      // of the holder.
      try {
        const bool mayTake = row.mHolder.empty() || row.mHolder == mInstance
            || (same && before - seenAt >= mTimes.mTakeOverMs);
        if (!mStopped && mayTake && tryAcquire(seen)) {
          break;
        }
        if (!mStopped && now - stoodByAt >= mTimes.mRenewMs) {
          standBy();
          stoodByAt = now;
        }
      } catch (const NdbRetryableError& e) {
        failure = e.what();
      }
    } catch (const NdbRetryableError& e) {
      seenAt = -1;
      failure = e.what();
    } catch (const NdbTupleDidNotExist& e) {
      seenAt = -1;
      failure = "no row for " + mService;
    }
    if (!failure.empty() && (attempt == 1 || attempt % 30 == 0)) {
      LOG_WARN("Waits for the lease of " << mService << " in RonDB: " << failure);
    }
    sleepMs(WATCH_MS);
  }
  LOG_INFO("Instance " << mInstance << " is active for " << mService << ", term " << mTerm);
  mKeeper = boost::thread(&Lease::keep, this);
}

bool Lease::tryAcquire(const LeaseRow& seen) {
  const Int64 started = nowMs();
  Int64 term = 0;
  const bool acquired = update(mNdb.get(), [&](LeaseRow& row) {
    if (mStopped || row.mHolder != seen.mHolder || row.mTerm != seen.mTerm || row.mBeat != seen.mBeat) {
      return false;
    }
    if (!row.mHolder.empty() && row.mHolder != mInstance) {
      LOG_WARN("Takes " << mService << " over from " << row.mHolder << ", which has not renewed its lease for "
               << mTimes.mTakeOverMs << " ms");
    }
    row.mHolder = mInstance;
    term = ++row.mTerm;
    row.mBeat++;
    if (row.mCandidate == mInstance) {
      row.mCandidate.clear();
    }
    return true;
  });
  if (acquired) {
    mTable = findTable(mNdb.get());
    mTerm = term;
    mConfirmedAt = started;
    mHeldSince = started;
    mCandidate.clear();
    mCandidateReadySince = -1;
    mCandidateReady = false;
    mHeld = true;
  }
  return acquired;
}

void Lease::standBy() {
  update(mNdb.get(), [&](LeaseRow& row) {
    const bool gone = nowMs() - mCandidateSeenAt > CANDIDATE_MISSES * mTimes.mRenewMs;
    if (mStopped || (!row.mCandidate.empty() && row.mCandidate != mInstance && !gone)) {
      return false;
    }
    row.mCandidate = mInstance;
    row.mCandidateBeat++;
    return true;
  });
}

void Lease::watchCandidate(const LeaseRow& row) {
  const Int64 now = nowMs();
  const bool another = row.mCandidate != mCandidate;
  if (another || row.mCandidateBeat != mCandidateBeat) {
    // The beat of the last candidate says nothing of a new one: it is ready once its own beat moves.
    if (another) {
      mCandidateReadySince = -1;
    } else if (mCandidateReadySince < 0) {
      mCandidateReadySince = now;
    }
    mCandidate = row.mCandidate;
    mCandidateBeat = row.mCandidateBeat;
    mCandidateSeenAt = now;
  } else if (now - mCandidateSeenAt > CANDIDATE_MISSES * mTimes.mRenewMs) {
    mCandidateReadySince = -1;
  }
  mCandidateReady = !mCandidate.empty() && mCandidateReadySince >= 0;
}

void Lease::keep() {
  bool failing = false;
  while (!mStopped) {
    const Int64 started = nowMs();
    try {
      renew();
      if (failing) {
        LOG_INFO("Renewed the lease of " << mService << " again");
        failing = false;
      }
      if (shouldMove()) {
        LOG_INFO("Gives " << mService << " to " << mCandidate << ", as this instance has " << mApartFrom << " too");
        handOver();
        LOG_INFO("Exits, to start again as a standby");
        _exit(EXIT_SUCCESS);
      }
      sleepMs(started + mTimes.mRenewMs - nowMs());
    } catch (const NdbRetryableError& e) {
      if (!failing) {
        LOG_WARN("Cannot renew the lease of " << mService << ", and sends nothing after " << mTimes.mPauseMs
                 << " ms without it: " << e.what());
        failing = true;
      }
      sleepMs(100);
    } catch (const NdbTupleDidNotExist& e) {
      lost(LeaseRow());
    }
  }
}

void Lease::renew() {
  const Int64 started = nowMs();
  LeaseRow found;
  const bool renewed = update(mNdb.get(), [&](LeaseRow& row) {
    found = row;
    if (!isMine(row)) {
      return false;
    }
    row.mBeat++;
    return true;
  });
  if (!renewed) {
    lost(found);
  }
  mConfirmedAt = started;
  watchCandidate(found);
}

bool Lease::shouldMove() {
  const Int64 now = nowMs();
  return !mApartFrom.empty() && now - mHeldSince >= mTimes.mBalanceMs && mCandidateReady
      && now - mCandidateReadySince >= std::min(CANDIDATE_READY_MS, mTimes.mBalanceMs)
      && read(mNdb.get(), mApartFrom).mHolder == mInstance;
}

bool Lease::isMine(const LeaseRow& row) const {
  return row.mHolder == mInstance && row.mTerm == mTerm;
}

void Lease::check(NdbTransaction* transaction) {
  const Reading reading = startRead(transaction, mTable, mService, NdbOperation::LM_Read);
  executeTransaction(transaction, NdbTransaction::NoCommit);
  const LeaseRow row = finishRead(reading);
  if (!isMine(row)) {
    // Its locks would hold up what lost() still has to write.
    transaction->close();
    lost(row);
  }
}

void Lease::lost(const LeaseRow& row) {
  while (mStopped) {
    // This process gave the lease away and is about to exit.
    sleepMs(1000);
  }
  if (mBeforeExit) {
    mBeforeExit();
  }
  LOG_FATAL("Instance " << mInstance << " lost the lease of " << mService << " (term " << mTerm << ") to "
            << (row.mHolder.empty() ? "nobody" : row.mHolder) << " (term " << row.mTerm
            << "); it exits, to start again as a standby");
  _exit(EXIT_FAILURE);
}

void Lease::handOver() {
  boost::lock_guard<boost::mutex> guard(mHandOverLock);
  mStopped = true;
  const Int64 started = nowMs();
  while (mSending > 0 && nowMs() - started < mTimes.mDrainMs) {
    sleepMs(20);
  }
  mHeld = false;
  if (mBeforeExit) {
    mBeforeExit();
  }
  for (int attempt = 1; attempt <= 20; attempt++) {
    try {
      update(mHandOverNdb.get(), [&](LeaseRow& row) {
        if (row.mHolder == mInstance) {
          // Without a standby that is ready, any instance may take it at once.
          row.mHolder = mCandidateReady ? row.mCandidate : "";
          row.mTerm++;
          row.mBeat++;
          LOG_INFO("Hands " << mService << " over to " << (row.mHolder.empty() ? "whoever comes" : row.mHolder));
        } else if (row.mCandidate != mInstance) {
          return false;
        }
        row.mCandidate.clear();
        return true;
      });
      return;
    } catch (const NdbRetryableError& e) {
      LOG_WARN("Cannot hand " << mService << " over yet: " << e.what());
      sleepMs(100);
    } catch (const NdbTupleDidNotExist& e) {
      return;
    }
  }
}

const NdbDictionary::Table* Lease::findTable(Ndb* ndb) {
  const NdbDictionary::Dictionary* database = getDatabase(ndb);
  const NdbDictionary::Table* table = database->getTable(getName().c_str());
  if (table == nullptr) {
    // Also while Hopsworks has not created it yet, as when ePipe starts before the migration of an upgrade.
    throw NdbRetryableError(getName(), database->getNdbError());
  }
  return table;
}

void Lease::setKey(NdbOperation* op, const NdbDictionary::Table* table, const std::string& service) {
  if (op->equal("service", get_ndb_varchar(service, table->getColumn("service")->getArrayType()).c_str()) != 0) {
    ndbFail(op->getNdbError());
  }
}

void Lease::setText(NdbOperation* op, const NdbDictionary::Table* table, const char* column, const std::string& value) {
  const std::string bytes = get_ndb_varchar(value, table->getColumn(column)->getArrayType());
  if (op->setValue(column, value.empty() ? static_cast<const char*>(nullptr) : bytes.c_str()) != 0) {
    ndbFail(op->getNdbError());
  }
}

Lease::Reading Lease::startRead(NdbTransaction* transaction, const NdbDictionary::Table* table,
    const std::string& service, NdbOperation::LockMode lock) {
  Reading reading;
  reading.mOp = getNdbOperation(transaction, table);
  if (reading.mOp->readTuple(lock) != 0) {
    ndbFail(reading.mOp->getNdbError());
  }
  setKey(reading.mOp, table, service);
  reading.mHolder = getNdbOperationValue(reading.mOp, "holder");
  reading.mTerm = getNdbOperationValue(reading.mOp, "term");
  reading.mBeat = getNdbOperationValue(reading.mOp, "beat");
  reading.mCandidate = getNdbOperationValue(reading.mOp, "candidate");
  reading.mCandidateBeat = getNdbOperationValue(reading.mOp, "candidate_beat");
  return reading;
}

LeaseRow Lease::finishRead(const Reading& reading) {
  if (!found(reading.mOp)) {
    throw NdbTupleDidNotExist();
  }
  LeaseRow row;
  row.mHolder = get_string(reading.mHolder);
  row.mTerm = reading.mTerm->int64_value();
  row.mBeat = reading.mBeat->int64_value();
  row.mCandidate = get_string(reading.mCandidate);
  row.mCandidateBeat = reading.mCandidateBeat->int64_value();
  return row;
}

LeaseRow Lease::read(Ndb* ndb, const std::string& service) {
  const NdbDictionary::Table* table = findTable(ndb);
  Transaction transaction(startNdbTransaction(ndb));
  const Reading reading = startRead(transaction.mTransaction, table, service, NdbOperation::LM_CommittedRead);
  executeTransaction(transaction.mTransaction, NdbTransaction::Commit);
  return finishRead(reading);
}

bool Lease::update(Ndb* ndb, const std::function<bool(LeaseRow&)>& change) {
  const NdbDictionary::Table* table = findTable(ndb);
  Transaction transaction(startNdbTransaction(ndb));
  const Reading reading = startRead(transaction.mTransaction, table, mService, NdbOperation::LM_Exclusive);
  executeTransaction(transaction.mTransaction, NdbTransaction::NoCommit);
  LeaseRow row = finishRead(reading);
  if (!change(row)) {
    return false;
  }
  NdbOperation* op = getNdbOperation(transaction.mTransaction, table);
  if (op->updateTuple() != 0) {
    ndbFail(op->getNdbError());
  }
  setKey(op, table, mService);
  setText(op, table, "holder", row.mHolder);
  setText(op, table, "candidate", row.mCandidate);
  if (op->setValue("term", row.mTerm) != 0 || op->setValue("beat", row.mBeat) != 0
      || op->setValue("candidate_beat", row.mCandidateBeat) != 0) {
    ndbFail(op->getNdbError());
  }
  executeTransaction(transaction.mTransaction, NdbTransaction::Commit);
  return true;
}

std::string Lease::getMetrics() {
  std::stringstream out;
  out << "epipe_active{service=\"" << mService << "\"} " << (mayWork() ? 1 : 0) << std::endl;
  out << "epipe_candidate_ready{service=\"" << mService << "\"} " << (mHeld && mCandidateReady ? 1 : 0) << std::endl;
  return out.str();
}
