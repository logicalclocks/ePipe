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

#ifndef PROJECTSELASTICSEARCH_H
#define PROJECTSELASTICSEARCH_H

#include "ElasticSearchBase.h"
#include "FsMutationsTableTailer.h"
#include "MetricsMovingCounters.h"
#include "tables/HopsworksOpsLogTable.h"

class ProjectsElasticSearch : public ElasticSearchBase{
public:
  // One lane per connection pair: a lane deletes the log rows of its requests through its own.
  ProjectsElasticSearch(const HttpClientConfig elastic_client_config, int time_to_wait_before_inserting,
          int bulk_size, const bool stats, std::vector<MConn> conns);
          
  virtual ~ProjectsElasticSearch();
private:
  std::string mElasticBulkAddr;
  std::vector<MConn> mConns;

  virtual void process(int lane, std::vector<eBulk>* bulks);

  // Sends the events from first up to last. A request OpenSearch refuses is halved until only the events it cannot
  // take are left out.
  void send(int lane, const std::vector<eEvent*>& events, size_t first, size_t last);
};

#endif /* PROJECTSELASTICSEARCH_H */

