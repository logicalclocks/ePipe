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

#ifndef REINDEXER_H
#define REINDEXER_H
#include "ProjectsElasticSearch.h"
#include "tables/INodeTable.h"
#include "tables/XAttrTable.h"
#include <stack>

// Writes a document for every project, indexed dataset and file in it into an empty index.
class Reindexer {
public:
  Reindexer(Ndb* hops_connection, Ndb* hopsworks_connection,
          const HttpClientConfig elastic_client_config, const std::string search_index, int
          elastic_batch_size, int elastic_issue_time, int lru_cap, int lanes);
  virtual ~Reindexer();

  void run();
private:
  int copyFiles(INodeTable& inodesTable, Int64 datasetInodeId, int projectId);
  void copyXAttrs(const INodeRow& inode);
  Ndb* mHopsConnection;
  Ndb* mHopsworksConnection;
  ProjectsElasticSearch* mElasticSearch;
  std::string mSearchIndex;
  int mLRUCap;
  XAttrTable mXAttrTable;
};

#endif /* REINDEXER_H */

