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

#include "ProjectsElasticSearch.h"
#include "Admission.h"

using namespace Utils;

ProjectsElasticSearch::ProjectsElasticSearch(const HttpClientConfig elastic_client_config,
        int time_to_wait_before_inserting,
        int bulk_size, const bool stats, std::vector<MConn> conns) : ElasticSearchBase
        (elastic_client_config, time_to_wait_before_inserting, bulk_size, static_cast<int>(conns.size()), stats,
         new MovingCountersBulkSet("fs")),
         mConns(conns) {
  mElasticBulkAddr = getElasticSearchBulkUrl();
}

void ProjectsElasticSearch::process(int lane, std::vector<eBulk>* bulks) {
  const MConn& conn = mConns[lane];
  std::vector<const LogHandler*> logRHandlers;
  std::vector<eEvent*> events;
  int fslogs=0, hopsworkslogs=0;
  for (eBulk& bulk : *bulks) {
    LOG_DEBUG(bulk.toString());
    for (eEvent& event : bulk.mEvents) {
      // An event that only removes its log row has nothing to send.
      if (!event.getJSON().empty()) {
        events.push_back(&event);
      }
    }
    logRHandlers.insert(logRHandlers.end(), bulk.mLogHandlers.begin(),
        bulk.mLogHandlers.end());
    fslogs += bulk.getCount(LogType::FSLOG);
    hopsworkslogs += bulk.getCount(LogType::HOPSWORKSLOG);
    if(mStats){
      boost::lock_guard<boost::mutex> guard(mCountersLock);
      mCounters->bulkReceived(bulk);
    }
  }

  ptime start_time = Utils::getCurrentTime();
  if (!events.empty()) {
    send(lane, events, 0, events.size());
  }
  if (fslogs > 0) {
    withNdbRetry("Deleting hdfs_metadata_log rows", [&]() {
      FsMutationsLogTable().removeLogs(conn.hopsConnection, logRHandlers);
    });
  }
  if (hopsworkslogs > 0) {
    withNdbRetry("Deleting ops_log rows", [&]() {
      HopsworksOpsLogTable().removeLogs(conn.hopsworksConnection, logRHandlers);
    });
  }
  if (mStats) {
    boost::lock_guard<boost::mutex> guard(mCountersLock);
    mCounters->bulksProcessed(start_time, bulks);
  }

  // The reader or tailer that built a bulk allocates one handler per log row; this is their last use.
  for (const eBulk& bulk : *bulks) {
    for (const LogHandler* handler : bulk.mLogHandlers) {
      if (handler != nullptr) {
        Admission::released(handler);
        handler->done();
        delete handler;
      }
    }
  }
}


void ProjectsElasticSearch::send(int lane, const std::vector<eEvent*>& events, size_t first, size_t last) {
  std::string batch;
  for (size_t i = first; i < last; i++) {
    batch += events[i]->getJSON();
  }
  batch += "\n";
  BulkResult result = httpPostRequest(lane, mElasticBulkAddr, batch);
  if (result.mOutcome == BulkResult::DONE) {
    for (const std::string& rejected : result.mRejected) {
      mRejectedDocuments++;
      LOG_ERROR("OpenSearch rejected " << rejected);
    }
  } else if (last - first == 1) {
    mRejectedDocuments++;
    LOG_ERROR("OpenSearch refused document " << events[first]->getKey() << ": " << result.mError);
  } else {
    LOG_WARN("OpenSearch refused a request of " << (last - first) << " events, sending it in halves: " << result.mError);
    size_t middle = first + (last - first) / 2;
    send(lane, events, first, middle);
    send(lane, events, middle, last);
  }
}

ProjectsElasticSearch::~ProjectsElasticSearch() {
}

