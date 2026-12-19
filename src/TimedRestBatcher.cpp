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

#include "TimedRestBatcher.h"

TimedRestBatcher::TimedRestBatcher(const HttpClientConfig elastic_client_config, int time_to_wait_before_inserting,
    int bulk_size, int lanes)
    : mElasticConnetionFailed(false), mCurrentQueueSize(0), mTimeToWait(time_to_wait_before_inserting),
      mBatchSize(static_cast<Uint32>(bulk_size)), mShutdown(false) {
  for (int i = 0; i < std::max(1, lanes); i++) {
    mLanes.push_back(new Lane(elastic_client_config));
  }
}

void TimedRestBatcher::start() {
  for (int i = 0; i < getLanes(); i++) {
    mLanes[i]->mThread = boost::thread(&TimedRestBatcher::runLane, this, i);
  }
}

void TimedRestBatcher::waitToFinish() {
  for (Lane* lane : mLanes) {
    if (lane->mThread.joinable()) {
      lane->mThread.join();
    }
  }
}

void TimedRestBatcher::shutdown() {
  LOG_INFO("Shutting down timed rest batcher...");
  mShutdown = true;
  for (Lane* lane : mLanes) {
    boost::lock_guard<boost::mutex> guard(lane->mLock);
    lane->mChanged.notify_all();
  }
}

void TimedRestBatcher::addData(eBulk data) {
  if (data.mEvents.empty()) {
    LOG_DEBUG("Skip empty bulk: " << data.toString());
    return;
  }
  mCurrentQueueSize += data.mEvents.size();
  if (getLanes() == 1) {
    enqueue(0, std::move(data));
    return;
  }
  std::vector<eBulk> byLane(getLanes());
  for (eEvent& event : data.mEvents) {
    byLane[static_cast<Uint64>(event.getKey()) % getLanes()].add(event);
  }
  for (int i = 0; i < getLanes(); i++) {
    if (byLane[i].mEvents.empty()) {
      continue;
    }
    byLane[i].mProcessingIndex = data.mProcessingIndex;
    byLane[i].mStartProcessing = data.mStartProcessing;
    byLane[i].mEndProcessing = data.mEndProcessing;
    byLane[i].sortArrivalTimes();
    enqueue(i, std::move(byLane[i]));
  }
}

void TimedRestBatcher::enqueue(int index, eBulk bulk) {
  Lane* lane = mLanes[index];
  boost::lock_guard<boost::mutex> guard(lane->mLock);
  lane->mBytes += bulk.mJSONLength;
  lane->mPending.emplace_back(Utils::getCurrentTime(), std::move(bulk));
  lane->mChanged.notify_one();
}

void TimedRestBatcher::runLane(int index) {
  Lane* lane = mLanes[index];
  while (true) {
    std::vector<eBulk>* data = new std::vector<eBulk>();
    Uint32 events = 0;
    {
      boost::unique_lock<boost::mutex> lock(lane->mLock);
      while (true) {
        if (lane->mPending.empty()) {
          if (mShutdown) {
            LOG_INFO("Shutdown lane " << index << " of the timed rest batcher.");
            delete data;
            return;
          }
          lane->mChanged.wait_for(lock, boost::chrono::milliseconds(500));
          continue;
        }
        int waited = Utils::getTimeDiffInMilliseconds(lane->mPending.front().first, Utils::getCurrentTime());
        if (lane->mBytes >= mBatchSize || mShutdown || waited >= mTimeToWait) {
          break;
        }
        lane->mChanged.wait_for(lock, boost::chrono::milliseconds(mTimeToWait - waited));
      }
      Uint32 bytes = 0;
      while (!lane->mPending.empty() && (data->empty() || bytes < mBatchSize)) {
        eBulk& bulk = lane->mPending.front().second;
        bytes += bulk.mJSONLength;
        events += bulk.mEvents.size();
        data->push_back(std::move(bulk));
        lane->mPending.pop_front();
      }
      lane->mBytes -= bytes;
    }
    mCurrentQueueSize -= events;
    process(index, data);
    delete data;
  }
}

ParsingResponse TimedRestBatcher::httpPostRequest(int lane, std::string requestUrl, std::string json) {
  LOG_DEBUG("POST " << requestUrl << "\n" << json);
  ptime t1 = Utils::getCurrentTime();
  ParsingResponse resp = handleHttpRequestWithRetry(lane, requestUrl, json);
  ptime t2 = Utils::getCurrentTime();
  LOG_INFO("POST " << requestUrl << " [" << json.length() << "]  took " <<
                   Utils::getTimeDiffInMilliseconds(t1, t2) << " msec");
  return resp;
}

ParsingResponse TimedRestBatcher::handleHttpRequestWithRetry(int lane, std::string requestUrl, std::string json) {
  ptime firstFailure;
  for (int attempt = 1;; attempt++) {
    HttpResponse res = mLanes[lane]->mHttpClient.post(requestUrl, json);
    if (res.mSuccess) {
      ParsingResponse pr = parseResponse(res.mResponse);
      if (!pr.mRetryable) {
        mElasticConnetionFailed = false;
        return pr;
      }
    }
    if (attempt == 1) {
      firstFailure = Utils::getCurrentTime();
      boost::lock_guard<boost::mutex> guard(mFailureLock);
      if (!mElasticConnetionFailed) {
        mTimeElasticConnectionFailed = firstFailure;
        mElasticConnetionFailed = true;
      }
    }
    LOG_ERROR("Failed to connect to elastic, " << Utils::getTimeDiffInSeconds(firstFailure, Utils::getCurrentTime())
              << " seconds have passed since first failure");
    boost::this_thread::sleep(boost::posix_time::milliseconds(std::max(mTimeToWait, 1000)));
  }
}

TimedRestBatcher::~TimedRestBatcher() {
  for (Lane* lane : mLanes) {
    delete lane;
  }
}
