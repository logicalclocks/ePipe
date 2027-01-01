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

#ifndef EPIPE_ELASTICSEARCHBASE_H
#define EPIPE_ELASTICSEARCHBASE_H

#include "TimedRestBatcher.h"
#include "http/server/MetricsProvider.h"
#include "MetricsMovingCounters.h"

class ElasticSearchBase : public TimedRestBatcher, public
    MetricsProvider {
public:
  ElasticSearchBase(const HttpClientConfig elastic_client_config, int
  time_to_wait_before_inserting, int bulk_size, int lanes, const bool statsEnabled,
  MovingCountersSet* const metricsCounters);
  
  virtual ~ElasticSearchBase();

  std::string getMetrics() final override;

  // Set while the index is rebuilt and search results are incomplete.
  static std::atomic<bool> sRebuilding;
  // The logs whose events ePipe does not get: all while it waits for RonDB or OpenSearch at start or rebuilds the index.
  static std::atomic<int> sLogsNotFollowed;
  // Log rows that ePipe found in the logs because RonDB never gave their events.
  static std::atomic<Uint64> sMissedEvents;
  // Documents OpenSearch rejected since ePipe started, those of a rebuild included.
  static std::atomic<Uint64> sRejectedDocuments;

protected:
  std::string getElasticSearchBulkUrl(std::string index);
  std::string getElasticSearchBulkUrl();
  BulkResult parseResponse(unsigned int code, const std::string& response) override;

  const bool mStats;
  MovingCountersSet* const mCounters;
  // The lanes and the metrics server share mCounters.
  boost::mutex mCountersLock;
  const std::string DEFAULT_TYPE;
};
#endif //EPIPE_ELASTICSEARCHBASE_H
