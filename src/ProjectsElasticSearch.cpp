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

// RonDB changes MaxDMLOperationsPerTransaction rows at most in one transaction, 32768 by default. Rows whose event has
// nothing to send add no bytes to a request, so their number has no other bound.
static const size_t MAX_ROWS_PER_TRANSACTION = 1000;

template<typename LogTable>
static void removeLogs(Ndb* connection, const std::vector<const LogHandler*>& rows) {
  for (size_t first = 0; first < rows.size(); first += MAX_ROWS_PER_TRANSACTION) {
    const std::vector<const LogHandler*> some(rows.begin() + first,
        rows.begin() + std::min(rows.size(), first + MAX_ROWS_PER_TRANSACTION));
    LogTable table;
    withNdbRetry("Deleting " + table.getName() + " rows", [&]() { table.removeLogs(connection, some); });
  }
}

void ProjectsElasticSearch::process(int lane, std::vector<eBulk>* bulks) {
  const MConn& conn = mConns[lane];
  std::vector<const LogHandler*> fsLogs, hopsworksLogs;
  std::vector<eEvent*> events;
  for (eBulk& bulk : *bulks) {
    LOG_DEBUG(bulk.toString());
    for (eEvent& event : bulk.mEvents) {
      // An event that only removes its log row has nothing to send.
      if (!event.getJSON().empty()) {
        events.push_back(&event);
      }
    }
    for (const LogHandler* handler : bulk.mLogHandlers) {
      if (handler != nullptr && handler->getType() == LogType::FSLOG) {
        fsLogs.push_back(handler);
      } else if (handler != nullptr && handler->getType() == LogType::HOPSWORKSLOG) {
        hopsworksLogs.push_back(handler);
      }
    }
    if(mStats){
      boost::lock_guard<boost::mutex> guard(mCountersLock);
      mCounters->bulkReceived(bulk);
    }
  }

  ptime start_time = Utils::getCurrentTime();
  if (!events.empty()) {
    send(lane, events, 0, events.size());
  }
  removeLogs<FsMutationsLogTable>(conn.hopsConnection, fsLogs);
  removeLogs<HopsworksOpsLogTable>(conn.hopsworksConnection, hopsworksLogs);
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
      sRejectedDocuments++;
      LOG_ERROR("OpenSearch rejected " << rejected);
    }
  } else if (last - first == 1) {
    sRejectedDocuments++;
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

