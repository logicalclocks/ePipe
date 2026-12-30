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

#ifndef NDBDATAREADER_H
#define NDBDATAREADER_H

#include "Cache.h"
#include "Utils.h"
#include "TimedRestBatcher.h"

using namespace Utils;

class DataReaderOutHandler{
  public:
    virtual void writeOutput(eBulk out) = 0;
};

template<typename Data>
struct IndexedDataBatch{
  std::vector<Data>* mDataBatch;
  Uint64 mIndex;
  IndexedDataBatch(){
    
  }
  IndexedDataBatch(Uint64 index, std::vector<Data>* data){
   mIndex = index;
   mDataBatch = data;
  }
};

template<typename Data, typename Conn>
class NdbDataReader {
public:
  NdbDataReader(Conn connection, const bool hopsworks);
  void start(int readerId, DataReaderOutHandler* outHandler);
  void processBatch(Uint64 index, std::vector<Data>* data_batch);
  virtual ~NdbDataReader();
  
protected:
  boost::thread mThread;
  Conn mNdbConnection;
  const bool mHopsworksEnabled;
  virtual void processAddedandDeleted(std::vector<Data>* data_batch,
      eBulk& bulk) = 0;
  
 private:
  int mReaderId;
  DataReaderOutHandler* mOutHandler;
  ConcurrentQueue<IndexedDataBatch<Data> >* mBatchedQueue;
  void run();
};

template<typename Data, typename Conn>
NdbDataReader<Data, Conn>::NdbDataReader(Conn connection, const bool hopsworks)
: mNdbConnection(connection), mHopsworksEnabled(hopsworks) {
  mBatchedQueue = new ConcurrentQueue<IndexedDataBatch<Data> >();
}

template<typename Data, typename Conn>
void NdbDataReader<Data, Conn>::start(int readerId, DataReaderOutHandler* outHandler) {
  mOutHandler = outHandler;
  mThread = boost::thread(&NdbDataReader::run, this);
  mReaderId = readerId;
}

template<typename Data, typename Conn>
void NdbDataReader<Data, Conn>::run() {
  while (true) {
    IndexedDataBatch<Data> batch;
    mBatchedQueue->wait_and_pop(batch);

    // Every index gets an output, an empty bulk included: NdbDataReaders releases bulks in
    // index order, so an index left unanswered would hold back every bulk after it.
    eBulk bulk;
    bulk.mProcessingIndex = batch.mIndex;
    if (!batch.mDataBatch->empty()) {
      withNdbRetry("Reader-" + std::to_string(mReaderId), [&]() {
        eBulk attempt;
        attempt.mProcessingIndex = batch.mIndex;
        attempt.mStartProcessing = getCurrentTime();
        try {
          processAddedandDeleted(batch.mDataBatch, attempt);
        } catch (...) {
          for (const LogHandler* handler : attempt.mLogHandlers) {
            delete handler;
          }
          throw;
        }
        attempt.mEndProcessing = getCurrentTime();
        bulk = std::move(attempt);
      });

      bulk.sortArrivalTimes();

      LOG_DEBUG("Reader-" << mReaderId << " processing batch " << batch.mIndex << " of size [" << batch.mDataBatch->size() << "] took "
          << getTimeDiffInMilliseconds(bulk.mStartProcessing, bulk.mEndProcessing) << " msec");
    }
    mOutHandler->writeOutput(std::move(bulk));
    // The batcher allocates each batch and hands it to this reader alone.
    delete batch.mDataBatch;
  }
}

template<typename Data, typename Conn>
void NdbDataReader<Data, Conn>::processBatch(Uint64 index, std::vector<Data>* data_batch) {
  mBatchedQueue->push(IndexedDataBatch<Data>(index, data_batch));
  LOG_DEBUG("Reader-" << mReaderId << ": Process batch " << index);
}

template<typename Data, typename Conn>
NdbDataReader<Data, Conn>::~NdbDataReader() {

}

#endif /* NDBDATAREADER_H */

