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

#ifndef HOPSWORKSOPSLOGTAILER_H
#define HOPSWORKSOPSLOGTAILER_H

#include "TableTailer.h"
#include <functional>
#include "ProjectsElasticSearch.h"
#include "tables/HopsworksOpsLogTable.h"
#include "tables/ProjectTable.h"
#include "tables/DatasetTable.h"
#include "DatasetProjectCache.h"

class HopsworksOpsLogTailer : public TableTailer<HopsworksOpRow> {
public:
  // indexDataset tells whether the directory of a dataset exists. For an Add it first writes the documents of the files
  // that are in it, and returns once OpenSearch has them: Hopsworks adds a dataset when it turns search on for one that
  // already holds files.
  HopsworksOpsLogTailer(Ndb* ndb, const int poll_maxTimeToWait, const Barrier barrier, CatchUpConf catchUp,
          ProjectsElasticSearch* elastic, const int lru_cap, const std::string search_index,
          std::function<bool(Int64, bool)> indexDataset);

  virtual ~HopsworksOpsLogTailer();
private:
  HopsworksOpsLogTable mHopsworksLogTable;
  virtual void handleEvent(NdbDictionary::Event::TableEvent eventType, HopsworksOpRow pre, HopsworksOpRow row);

  void handleDataset(ptime arrivalTime, eBulk &bulk, HopsworksOpRow logEvent);
  void handleProject(ptime arrivalTime, eBulk &bulk, HopsworksOpRow logEvent);

  ProjectsElasticSearch* mElasticSearch;

  ProjectTable mProjectTable;
  DatasetTable mDatasetTable;
  std::string mSearchIndex;
  std::function<bool(Int64, bool)> mIndexDataset;
};

#endif /* HOPSWORKSOPSLOGTAILER_H */

