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

// Writes a document for every project, indexed dataset and file in it into an empty index.
class Reindexer {
public:
  Reindexer(Ndb* hops_connection, Ndb* hopsworks_connection,
          const HttpClientConfig elastic_client_config, const std::string search_index, int
          elastic_batch_size, int elastic_issue_time, int lru_cap);
  virtual ~Reindexer();

  void run();
  // Writes the documents of one dataset and of the files already in it, as run() does for every dataset; nothing
  // when the dataset is gone or has metadata off. Returns once OpenSearch has them.
  void runDataset(Int64 datasetInodeId, int projectId);
private:
  int copyFiles(INodeTable& inodesTable, Int64 datasetInodeId, int projectId, ULSet& inodesWithXAttrs);
  void copyXAttrs(const ULSet& inodesWithXAttrs, const ULSet& datasetInodeIds);
  Ndb* mHopsConnection;
  Ndb* mHopsworksConnection;
  ProjectsElasticSearch* mElasticSearch;
  std::string mSearchIndex;
  int mLRUCap;
};

#endif /* REINDEXER_H */

