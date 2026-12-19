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
  std::string batch;
  int fslogs=0, hopsworkslogs=0;
  for (auto it = bulks->begin(); it != bulks->end();++it) {
    eBulk& bulk = *it;
    LOG_DEBUG(bulk.toString());
    batch += bulk.batchJSON();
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
  // A request of events that only remove their log rows has nothing to send.
  if (batch.empty() || httpPostRequest(lane, mElasticBulkAddr, batch).mSuccess) {
    if (fslogs > 0) {
      withNdbRetry("Deleting hdfs_metadata_log rows", [&]() {
        FsMutationsLogTable().removeLogs(conn.hopsConnection, logRHandlers);
      });
    }

    if(hopsworkslogs > 0){
      withNdbRetry("Deleting ops_log rows", [&]() {
        HopsworksOpsLogTable().removeLogs(conn.hopsworksConnection, logRHandlers);
      });
    }

    if (mStats) {
      boost::lock_guard<boost::mutex> guard(mCountersLock);
      mCounters->bulksProcessed(start_time, bulks);
    }
  }else{
    for (auto it = bulks->begin(); it != bulks->end();++it) {
      eBulk& bulk = *it;
      for(eEvent event : bulk.mEvents){
        if(!bulkRequest(lane, event)){
          const LogHandler* handler = event.getLogHandler();
          LOG_FATAL("Failure while processing log : " << (handler == nullptr ? "N/A" : handler->getDescription())
          << std::endl << event.getJSON());
        }
      }
      if (mStats) {
        boost::lock_guard<boost::mutex> guard(mCountersLock);
        mCounters->bulkProcessed(start_time, bulk);
      }
    }
  }

  // The reader or tailer that built a bulk allocates one handler per log row; this is their last use.
  for (const eBulk& bulk : *bulks) {
    for (const LogHandler* handler : bulk.mLogHandlers) {
      if (handler != nullptr) {
        Admission::released(handler);
        delete handler;
      }
    }
  }
}


bool ProjectsElasticSearch::bulkRequest(int lane, eEvent& event) {
  if (event.getJSON().empty() || httpPostRequest(lane, mElasticBulkAddr, event.getJSON()).mSuccess){
    const LogHandler* handler = event.getLogHandler();
    if(handler == nullptr){
      return true;
    }
    const MConn& conn = mConns[lane];
    withNdbRetry("Deleting a log row", [&]() {
      if(handler->getType() == LogType::FSLOG){
        handler->removeLog(conn.hopsConnection);
      }else if(handler->getType() == LogType::HOPSWORKSLOG){
        handler->removeLog(conn.hopsworksConnection);
      }
    });
    return true;
  }
  return false;
}

ProjectsElasticSearch::~ProjectsElasticSearch() {
}

