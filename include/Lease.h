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

#ifndef LEASE_H
#define LEASE_H

#include <atomic>
#include <functional>
#include <memory>
#include "http/server/MetricsProvider.h"
#include "tables/DBTableBase.h"

struct LeaseRow {
  // Empty for none.
  std::string mHolder;
  Int64 mTerm = 0;
  Int64 mBeat = 0;
  std::string mCandidate;
  Int64 mCandidateBeat = 0;
};

struct LeaseTimes {
  int mRenewMs = 2000;
  // The holder sends nothing once its last confirmed renewal is older than this.
  int mPauseMs = 8000;
  // A standby takes a lease it has seen unchanged for this long.
  int mTakeOverMs = 12000;
  // How long a holder that hands over waits for the requests it has sent.
  int mDrainMs = 5000;
  // An instance that holds two services gives one away after holding it for this long.
  int mBalanceMs = 300000;
};

/*
 * Decides which of several ePipe instances does the work of a service, with a row in the epipe_lease table. The holder
 * raises the row's beat all the time; an instance that sees it stand still takes the lease and raises its term. Each
 * side times the other with its own clock, so the clocks need not agree.
 *
 * At most one instance works: a holder that cannot confirm its lease stops sending well before another takes it, and
 * a transaction that deletes log rows checks the lease itself, so it fails however late it comes.
 */
class Lease : public DBTableBase, public MetricsProvider {
public:
  // The instance's name is its own: a process that finds its name in the row takes it for its predecessor.
  // With another service named in apartFrom, the lease goes to the standby once this instance holds that one as well.
  Lease(std::function<Ndb*()> newNdb, const std::string& service, const std::string& instance,
        const std::string& apartFrom, LeaseTimes times);

  // The lease of this process, or none before its service is known.
  static Lease* get() {
    return sLease;
  }

  // What a process does before it exits without the lease, and before it gives the lease away. To be set before acquire.
  void beforeExit(std::function<void()> action) {
    // A signal can ask for handOver already.
    boost::lock_guard<boost::mutex> guard(mHandOverLock);
    mBeforeExit = action;
  }

  // Waits as a standby until this instance holds the lease, then keeps it on a thread of its own.
  void acquire();

  // Reads the lease in the transaction, with a lock that holds off another instance until the transaction ends, and
  // executes what the transaction has defined so far. Exits when another instance has the lease.
  void check(NdbTransaction* transaction);

  // Gives the lease to the standby that is ready, or to nobody, and never works again. The process has to exit after.
  void handOver();

  // For each step of a request that Sending allowed, when it may wait between them: false once the lease is not
  // confirmed, and the step must not be taken.
  bool confirmed() const;

  // Around one request to a server: false in it when the lease is not confirmed, and the request must not be sent.
  class Sending {
  public:
    Sending();
    ~Sending();
    explicit operator bool() const {
      return mAllowed;
    }
  private:
    Lease* mLease;
    bool mAllowed;
  };

  std::string getMetrics() override;

private:
  static std::atomic<Lease*> sLease;

  // How often a standby looks at the lease.
  static constexpr int WATCH_MS = 1000;
  // Beats a candidate may miss before it counts as gone.
  static constexpr int CANDIDATE_MISSES = 3;
  // How long a candidate has to be ready before the lease moves to it for balance.
  static constexpr int CANDIDATE_READY_MS = 30000;

  const std::string mService;
  const std::string mInstance;
  const std::string mApartFrom;
  const LeaseTimes mTimes;
  std::unique_ptr<Ndb> mNdb;
  // For handOver, which a signal calls for on another thread, also while the keeper is in it.
  std::unique_ptr<Ndb> mHandOverNdb;
  boost::mutex mHandOverLock;
  boost::thread mKeeper;
  std::function<void()> mBeforeExit;

  // The table's definition, which mNdb keeps.
  std::atomic<const NdbDictionary::Table*> mTable;
  std::atomic<bool> mHeld;
  std::atomic<bool> mStopped;
  std::atomic<Int64> mTerm;
  // When the transaction of the last confirmed renewal started, on nowMs()'s clock.
  std::atomic<Int64> mConfirmedAt;
  std::atomic<int> mSending;
  std::atomic<bool> mCandidateReady;

  Int64 mHeldSince;
  // The candidate as last seen, when its beat last changed, and since when it has kept changing (-1: not yet).
  std::string mCandidate;
  Int64 mCandidateBeat;
  Int64 mCandidateSeenAt;
  Int64 mCandidateReadySince;

  // Runs also while the machine is suspended.
  static Int64 nowMs();

  bool mayWork() const;
  void keep();
  void renew();
  bool shouldMove();
  bool tryAcquire(const LeaseRow& seen);
  void standBy();
  void watchCandidate(const LeaseRow& row);
  bool isMine(const LeaseRow& row) const;
  [[noreturn]] void lost(const LeaseRow& row);

  const NdbDictionary::Table* findTable(Ndb* ndb);
  void setKey(NdbOperation* op, const NdbDictionary::Table* table, const std::string& service);
  void setText(NdbOperation* op, const NdbDictionary::Table* table, const char* column, const std::string& value);

  // The row as an operation of a transaction reads it, once the transaction has executed.
  struct Reading {
    NdbOperation* mOp;
    NdbRecAttr* mHolder;
    NdbRecAttr* mTerm;
    NdbRecAttr* mBeat;
    NdbRecAttr* mCandidate;
    NdbRecAttr* mCandidateBeat;
  };
  Reading startRead(NdbTransaction* transaction, const NdbDictionary::Table* table, const std::string& service,
                    NdbOperation::LockMode lock);
  // Throws NdbTupleDidNotExist when the row is missing.
  LeaseRow finishRead(const Reading& reading);

  LeaseRow read(Ndb* ndb, const std::string& service);
  // Reads the row with an exclusive lock and writes what change makes of it. False, and nothing written, when change
  // returns false.
  bool update(Ndb* ndb, const std::function<bool(LeaseRow&)>& change);
};

#endif /* LEASE_H */
