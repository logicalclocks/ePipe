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

#ifndef TIMEDRESTBATCHER_H
#define TIMEDRESTBATCHER_H
#include "common.h"
#include <atomic>
#include <deque>
#include "rapidjson/document.h"
#include "Utils.h"
#include "ConcurrentQueue.h"
#include "tables/DBTableBase.h"
#include "http/HttpClient.h"
#include "tables/DBWatchTable.h"

struct eEvent{
  enum EventType{
    EventNA = 0,
    AddEvent = 1,
    UpdateEvent = 2,
    DeleteEvent = 3
  };
  enum AssetType{
    AssetNA = 0,
    INode = 1,
    Dataset = 2,
    Project = 3
  };

  // key: the _id of the document the event writes, which decides the request lane it takes. An
  // empty json removes the log row without writing a document.
  eEvent(const LogHandler* ptr, const Int64 key, const ptime arrivalTime, const
  std::string json, const EventType eventType, const AssetType assetType) 
  : mLogHandler(ptr), mKey(key), mArrivalTime(arrivalTime), mEventType(eventType), mAssetType(assetType){
    mJSON = json.empty() ? json : Utils::validUtf8(json) + "\n";
  }

  Int64 getKey() const {
    return mKey;
  }

  const LogHandler* getLogHandler(){
    return mLogHandler;
  };

  const ptime& getArrivalTime(){
    return mArrivalTime;
  }

  const std::string& getJSON(){
    return mJSON;
  }

  EventType getEventType(){
    return mEventType;
  }

  AssetType getAssetType(){
    return mAssetType;
  }

  std::string getAssetTypeString(){
    switch(mAssetType){
      case AssetType::INode:
        return "inodes";
      case AssetType::Dataset:
        return "datasets";
      case AssetType::Project:
        return "projects";
    }
    return "";
  }
  
private:
  const LogHandler* mLogHandler;
  Int64 mKey;
  ptime mArrivalTime;
  std::string mJSON;
  EventType mEventType;
  AssetType mAssetType;
};

struct eBulk {
  Uint64 mProcessingIndex = 0;
  std::deque<eEvent> mEvents;
  Uint32 mJSONLength = 0;
  ptime mStartProcessing;
  ptime mEndProcessing;

  std::vector<const LogHandler*> mLogHandlers;

  void push(const Int64 key, const ptime arrivaltime, const std::string json){
    push(nullptr, key, arrivaltime, json);
  }

  void push(const LogHandler* lh, const Int64 key, const ptime arrivaltime, const std::string json){
    push(lh, key, arrivaltime, json, eEvent::EventType::EventNA, eEvent::AssetType::AssetNA);
  }

  void push(const LogHandler* lh, const Int64 key, const ptime arrivaltime, const
  std::string json, const eEvent::EventType eventType, const eEvent::AssetType assetType){
    add(eEvent(lh, key, arrivaltime, json, eventType, assetType));
  }

  void add(eEvent e){
    mEvents.push_back(e);
    mJSONLength += e.getJSON().length();
    mArrivalTimes.push_back(e.getArrivalTime());
    mLogHandlers.push_back(e.getLogHandler());
    if(e.getLogHandler() != nullptr) {
      if (mLogHandlerCounters.find(e.getLogHandler()->getType()) ==
          mLogHandlerCounters.end()) {
        mLogHandlerCounters[e.getLogHandler()->getType()] = 1;
      } else {
        mLogHandlerCounters[e.getLogHandler()->getType()] += 1;
      }
    }
  }

  std::string batchJSON(){
    std::string out;
    for(auto e : mEvents){
      out += e.getJSON();
    }
    if (!out.empty()) {
      out += "\n";
    }
    return out;
  }

  int getCount(LogType type){
    if(mLogHandlerCounters.find(type) ==
       mLogHandlerCounters.end()){
      return 0;
    }
    return mLogHandlerCounters[type];
  }

  void sortArrivalTimes(){
    sort(mArrivalTimes.begin(), mArrivalTimes.end());
  }

  ptime getFirstArrivalTime() const{
    return mArrivalTimes[0];
  }

  ptime getLastArrivalTime() const{
    return mArrivalTimes[mArrivalTimes.size() - 1];
  }

  int getBatchTimeMS() const{
    return Utils::getTimeDiffInMilliseconds(getFirstArrivalTime(),
        getLastArrivalTime());
  }

  int getWaitTimeMS() const{
    return Utils::getTimeDiffInMilliseconds(getLastArrivalTime(),
                                            mStartProcessing);
  }

  int getProcessingTimeMS() const{
    return Utils::getTimeDiffInMilliseconds(mStartProcessing,
                                            mEndProcessing);
  }

  int geteWaitTimeMS(ptime done) const{
    return Utils::getTimeDiffInMilliseconds(mEndProcessing, done);
  }

  int getTotalTimeMS(ptime done) const{
    return Utils::getTimeDiffInMilliseconds(getFirstArrivalTime(), done);
  }

  std::string toString() const{
    std::stringstream out;
    out << "Bulk[" << mProcessingIndex << "] " << std::endl 
        << mEvents.size() << " events" << std::endl;
    for(auto event : mEvents){
      std::string _logdesc = "N/A";
      if(event.getLogHandler() != nullptr){
        _logdesc = event.getLogHandler()->getDescription();
      }
      out << "LogHandler: " <<  _logdesc << std::endl << "EventJSON: " << event.getJSON();
    }
    return out.str();
  }

private:
  std::vector<ptime> mArrivalTimes;
  boost::unordered_map<LogType, int> mLogHandlerCounters;

};

// What OpenSearch made of a bulk request.
struct BulkResult{
  enum Outcome {
    // Every document is written, except the mRejected ones, which no retry would write.
    DONE,
    // Some documents may be written; the same request may succeed later.
    RETRY,
    // Nothing is written: the request itself is malformed or too large.
    REFUSED
  };
  Outcome mOutcome;
  std::string mError;
  std::vector<std::string> mRejected;
};

/*
 * Sends bulks to OpenSearch over several lanes, each with one request in flight. An event takes
 * the lane of its document (eEvent::getKey), so the events of one document reach OpenSearch in
 * the order addData received them. A lane sends once it holds bulkSize bytes, or bulks have
 * waited timeToWait ms, and puts about bulkSize bytes in a request.
 */
class TimedRestBatcher {
public:
  TimedRestBatcher(const HttpClientConfig elastic_client_config, int time_to_wait_before_inserting,
                   int bulk_size, int lanes);

  void start();
  // Waits while a lane the data goes to holds more than MAX_LANE_BYTES, so a fast producer cannot fill the memory.
  void addData(eBulk data);
  // Sends what was added, then stops the lanes.
  void shutdown();
  void waitToFinish();

  virtual ~TimedRestBatcher();

protected:
  std::atomic<Uint32> mCurrentQueueSize;

  // Retries until the outcome is DONE or REFUSED.
  BulkResult httpPostRequest(int lane, const std::string& requestUrl, const std::string& json);

  // Called on the lane's own thread with the lane's next bulks.
  virtual void process(int lane, std::vector<eBulk>* data) = 0;

  virtual BulkResult parseResponse(unsigned int code, const std::string& response) = 0;

  int getLanes() const {
    return static_cast<int>(mLanes.size());
  }

  // Whether a lane's request is failing, and since when the one failing longest is.
  bool elasticFailing(ptime& since) {
    boost::lock_guard<boost::mutex> guard(mFailureLock);
    bool failing = false;
    for (const Lane* lane : mLanes) {
      if (lane->mFailingSince && (!failing || *lane->mFailingSince < since)) {
        since = *lane->mFailingSince;
        failing = true;
      }
    }
    return failing;
  }

private:
  struct Lane {
    boost::mutex mLock;
    boost::condition_variable mChanged;
    std::deque<std::pair<ptime, eBulk>> mPending;
    Uint64 mBytes = 0;
    // Guarded by mFailureLock.
    boost::optional<ptime> mFailingSince;
    boost::thread mThread;
    HttpClient mHttpClient;
    explicit Lane(const HttpClientConfig& config) : mHttpClient(config) {
    }
  };

  static constexpr Uint64 MAX_LANE_BYTES = 16 * 1024 * 1024;

  const int mTimeToWait;
  const Uint32 mBatchSize;
  std::vector<Lane*> mLanes;
  std::atomic<bool> mShutdown;
  boost::mutex mFailureLock;

  void enqueue(int lane, eBulk bulk);
  void runLane(int lane);
};
#endif //TIMEDRESTBATCHER_H