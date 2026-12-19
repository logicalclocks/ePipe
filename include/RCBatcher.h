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

#ifndef RCBATCHER_H
#define RCBATCHER_H

#include "Batcher.h"
#include "RCTableTailer.h"
#include "NdbDataReaders.h"

template<typename DataRow, typename Conn>
class RCBatcher : public Batcher {
public:
  RCBatcher(RCTableTailer<DataRow>* table_tailer, NdbDataReaders<DataRow, Conn>* ndb_data_readers,
          const int time_before_issuing_ndb_reqs, const int batch_size);

  RCBatcher(RCTableTailer<DataRow>* table_tailer, NdbDataReaders<DataRow, Conn>* ndb_data_readers,
          const int time_before_issuing_ndb_reqs, const int batch_size, const int queue_id);
private:

  RCTableTailer<DataRow>* mTableTailer;
  NdbDataReaders<DataRow, Conn>* mNdbDataReaders;
  const int mQueueId;

  int mCurrentCount;
  boost::mutex mLock;
  std::vector<DataRow>* mOperations;
  virtual void run();
  virtual void processBatch();
};

template<typename DataRow, typename Conn>
RCBatcher<DataRow, Conn>::RCBatcher(RCTableTailer<DataRow>* table_tailer, NdbDataReaders<DataRow, Conn>* ndb_data_readers,
        const int time_before_issuing_ndb_reqs, const int batch_size)
: Batcher(time_before_issuing_ndb_reqs, batch_size), mTableTailer(table_tailer), mNdbDataReaders(ndb_data_readers), mQueueId(SINGLE_QUEUE) {
  mCurrentCount = 0;
  mOperations = new std::vector<DataRow>();
}

template<typename DataRow, typename Conn>
RCBatcher<DataRow, Conn>::RCBatcher(RCTableTailer<DataRow>* table_tailer, NdbDataReaders<DataRow, Conn>* ndb_data_readers,
        const int time_before_issuing_ndb_reqs, const int batch_size, const int queue_id)
: Batcher(time_before_issuing_ndb_reqs, batch_size), mTableTailer(table_tailer), mNdbDataReaders(ndb_data_readers), mQueueId(queue_id) {
  mCurrentCount = 0;
  mOperations = new std::vector<DataRow>();
}

template<typename DataRow, typename Conn>
void RCBatcher<DataRow, Conn>::run() {
  while (true) {
    DataRow row = mTableTailer->consumeMultiQueue(mQueueId);

    mLock.lock();
    mOperations->push_back(row);
    mCurrentCount++;
    bool full = mCurrentCount >= mBatchSize;
    mLock.unlock();

    // Flushes on size even while the timer flushes: during recovery rows arrive far faster than
    // one timer period, and a batch left to grow becomes one bulk request of the whole backlog.
    if (full) {
      resetTimer();
      processBatch();
    }
  }
}

template<typename DataRow, typename Conn>
void RCBatcher<DataRow, Conn>::processBatch() {
  // The timer thread and run() both get here. Checking and handing over under one lock means
  // neither submits an empty batch, and batches reach the readers in the order they were taken.
  boost::lock_guard<boost::mutex> guard(mLock);
  if (mCurrentCount == 0) {
    return;
  }
  LOG_DEBUG("process batch");
  std::vector<DataRow>* added_deleted_batch = mOperations;
  mOperations = new std::vector<DataRow>();
  mCurrentCount = 0;
  mNdbDataReaders->processBatch(added_deleted_batch);
}
#endif /* RCBATCHER_H */

