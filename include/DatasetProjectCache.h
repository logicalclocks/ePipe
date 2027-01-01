/*
 * This file is part of ePipe
 * Copyright (C) 2023, Logical Clocks AB. All rights reserved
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

#ifndef DATASETPROJECTCACHE_H
#define DATASETPROJECTCACHE_H
#include "Cache.h"
#include <boost/thread/recursive_mutex.hpp>
#include "Utils.h"
#include "tables/DBTableBase.h"
#include "tables/INodeTable.h"
#include "tables/DatasetTable.h"
#include "tables/ProjectTable.h"

class DatasetProjectCache {
public:
  typedef boost::unordered_map<std::string, int> PCKMap;

  DatasetProjectCache(int lru_cap, const char* prefix) :
          mDatasetInodes(lru_cap, prefix), mProjectInodes(lru_cap, prefix),
          mProjects(lru_cap, prefix), mProjectDatasets(lru_cap, prefix), mDatasets(lru_cap, prefix) {
  }

  // The dataset's project when ePipe indexes the dataset: only for a
  // dataset directly under /Projects/<project> that DatasetRow::isIndexed accepts.
  boost::optional<int> loadDatasetFromInode(Int64 datasetInodeId, Ndb* hopsConnection, INodeTable& inodesTable, Ndb* hopsworksConnection,
                            ProjectTable& projectTable, DatasetTable& datasetTable, INodeRow projectsInode) {
    Guard guard(mLock);
    LOG_DEBUG("handling mutation - cache load - dataset inode");
    INodeRow datasetInode = loadDatasetInode(datasetInodeId, hopsConnection, inodesTable);
    if(datasetInode.mId != datasetInodeId) {
      return boost::none;
    }
    LOG_DEBUG("handling mutation - cache load - project inode");
    Int64 projectInodeId = loadProjectInode(datasetInode, hopsConnection, inodesTable, projectsInode);
    if (projectInodeId == DONT_EXIST_INT64()) {
      return boost::none;
    }
    if (projectInodeId != datasetInode.mParentId) {
      return boost::none;
    }
    INodeRow projectInode = mProjectInodes.get(projectInodeId).get();
    LOG_DEBUG("handling mutation - cache load - project");
    ProjectRow project = loadProjectFromName(projectInode.mName, hopsworksConnection, projectTable);
    if (project.mProjectName != projectInode.mName) {
      return boost::none;
    }
    LOG_DEBUG("handling mutation - cache load - dataset");
    DatasetRow dataset = loadDataset(datasetInode.mName, project.mId, hopsworksConnection, datasetTable);
    if (dataset.mDatasetName != datasetInode.mName) {
      return boost::none;
    }
    return dataset.isIndexed(project.mProjectName) ? boost::optional<int>(project.mId) : boost::none;
  }

  // Reads the dataset again, as after a change of it.
  DatasetRow refreshDataset(int datasetId, Ndb* hopsworksConnection, DatasetTable& datasetTable) {
    Guard guard(mLock);
    DatasetRow dataset = datasetTable.get(hopsworksConnection, datasetId);
    if (dataset.mId == datasetId) {
      mDatasets.put(datasetId, dataset);
    } else {
      mDatasets.remove(datasetId);
    }
    return dataset;
  }

  // Reads the project again, as after a change of it.
  ProjectRow refreshProject(int projectId, Ndb* hopsworksConnection, ProjectTable& projectTable) {
    Guard guard(mLock);
    mProjects.remove(projectId);
    return loadProjectFromId(projectId, hopsworksConnection, projectTable);
  }

  ProjectRow loadProjectFromId(int projectId, Ndb* hopsworksConnection, ProjectTable& projectTable) {
    Guard guard(mLock);
    boost::optional<ProjectRow> opt = mProjects.get(projectId);
    if(opt) {
      return opt.get();
    } else {
      ProjectRow project = projectTable.get(hopsworksConnection, projectId);
      if(project.mId == projectId) {
        mProjects.put(project.mId, project);
        mProjectNames.put(project.mProjectName, project.mId);
      }
      return project;
    }
  }

  void removeDatasetByInodeId(Int64 datasetInodeId) {
    Guard guard(mLock);
    boost::optional<INodeRow> datasetInodeOpt = mDatasetInodes.get(datasetInodeId);
    if(datasetInodeOpt) {
      //if possible, clean up DatasetRow too
      removeDatasetRow(datasetInodeOpt.get().mName, datasetInodeOpt.get().mParentId);
    }
    mDatasetInodes.remove(datasetInodeId);
  }

  void removeProjectByInodeId(Int64 projectInodeId) {
    Guard guard(mLock);
    boost::optional<INodeRow> projectInodeOpt = mProjectInodes.get(projectInodeId);
    if(projectInodeOpt) {
      //if possible, clean up ProjectRow and leftover DatasetRows
      removeProjectRowByName(projectInodeOpt.get().mName);
    }
    mProjectInodes.remove(projectInodeId);
  }

private:
  // The readers and the ops_log tailer share the cache, and its maps of a project's datasets.
  typedef boost::lock_guard<boost::recursive_mutex> Guard;
  boost::recursive_mutex mLock;

  Cache<Int64, INodeRow> mDatasetInodes;
  Cache<Int64, INodeRow> mProjectInodes;
  Cache<std::string, int> mProjectNames;
  Cache<int, ProjectRow> mProjects;
  Cache<int, boost::shared_ptr<PCKMap>> mProjectDatasets;
  Cache<int, DatasetRow> mDatasets;

  INodeRow loadDatasetInode(Int64 inodeId, Ndb* hopsConnection, INodeTable& inodesTable) {
    boost::optional<INodeRow> opt = mDatasetInodes.get(inodeId);
    INodeRow inode;
    if(opt) {
      inode = opt.get();
    } else {
      inode = inodesTable.getByInodeId(hopsConnection, inodeId);
      if(inode.mId == inodeId) {
        mDatasetInodes.put(inodeId, inode);
      }
    }
    return inode;
  }

  Int64 loadProjectInode(INodeRow datasetInode, Ndb* hopsConnection, INodeTable& inodesTable, INodeRow projectsInode) {
    boost::optional<INodeRow> opt = mProjectInodes.get(datasetInode.mParentId);
    INodeRow inode;
    if(opt) {
      inode = opt.get();
    } else {
      inode = inodesTable.getByInodeId(hopsConnection, datasetInode.mParentId);
      if(inode.mId == datasetInode.mParentId) {
        if(inode.mParentId != projectsInode.mId) {
          LOG_DEBUG("skipping cache load - not a dataset:" << datasetInode.mName);
          return DONT_EXIST_INT64();
        }
        mProjectInodes.put(inode.mId, inode);
      }
    }
    return inode.mId;
  }

  ProjectRow loadProjectFromName(std::string name, Ndb* hopsworksConnection, ProjectTable& projectTable) {
    boost::optional<int> opt = mProjectNames.get(name);
    if(opt) {
      return loadProjectFromId(opt.get(), hopsworksConnection, projectTable);
    } else {
      ProjectRow project = projectTable.getByName(hopsworksConnection, name);
      if(project.mProjectName == name) {
        mProjects.put(project.mId, project);
        mProjectNames.put(name, project.mId);
      }
      return project;
    }
  }

  DatasetRow loadDataset(std::string name, int projectId, Ndb* hopsworksConnection, DatasetTable& datasetTable) {
    boost::optional<boost::shared_ptr<PCKMap>> opt = mProjectDatasets.get(projectId);
    boost::shared_ptr<PCKMap> projectDatasets = opt ? opt.get() : boost::make_shared<PCKMap>();
    if (!opt) {
      mProjectDatasets.put(projectId, projectDatasets);
    }
    auto link = projectDatasets->find(name);
    if (link != projectDatasets->end()) {
      boost::optional<DatasetRow> cached = mDatasets.get(link->second);
      DatasetRow dataset = cached ? cached.get() : datasetTable.get(hopsworksConnection, link->second);
      if (dataset.mId == link->second && dataset.mDatasetName == name && dataset.mProjectId == projectId) {
        mDatasets.put(dataset.mId, dataset);
        return dataset;
      }
      // Deleted, and perhaps created again with another id.
      projectDatasets->erase(link);
    }
    DatasetRow dataset = datasetTable.get(hopsworksConnection, name, projectId);
    if (dataset.mDatasetName == name) {
      (*projectDatasets)[name] = dataset.mId;
      mDatasets.put(dataset.mId, dataset);
    }
    return dataset;
  }

  void removeDatasetRow(std::string datasetName, Int64 projectInodeId) {
    boost::optional<INodeRow> projectInodeOpt = mProjectInodes.get(projectInodeId);
    if(projectInodeOpt) {
      INodeRow projectInode = projectInodeOpt.get();
      boost::optional<int> projectNameOpt = mProjectNames.get(projectInode.mName);
      if(projectNameOpt) {
        boost::optional<ProjectRow> projectOpt = mProjects.get(projectNameOpt.get());
        if (projectOpt) {
          ProjectRow project = projectOpt.get();
          boost::optional<boost::shared_ptr<PCKMap>> projectDatasetsOpt = mProjectDatasets.get(project.mId);
          if (projectDatasetsOpt) {
            boost::shared_ptr<PCKMap> projectDatasets = projectDatasetsOpt.get();
            auto dataset = projectDatasets->find(datasetName);
            if (dataset != projectDatasets->end()) {
              mDatasets.remove(dataset->second);
              projectDatasets->erase(dataset);
            }
          }
        }
      }
    }
  }

  void removeProjectRowByName(std::string projectName) {
    boost::optional<int> projectNameOpt = mProjectNames.get(projectName);
    if(projectNameOpt) {
      removeProjectRowById(projectNameOpt.get());
      mProjectNames.remove(projectName);
    }
  }

  void removeProjectRowById(int projectId) {
    boost::optional<ProjectRow> projectOpt = mProjects.get(projectId);
    if (projectOpt) {
      ProjectRow project = projectOpt.get();
      boost::optional<boost::shared_ptr<PCKMap>> projectDatasetsOpt = mProjectDatasets.get(project.mId);
      if (projectDatasetsOpt) {
        boost::shared_ptr<PCKMap> projectDatasets = projectDatasetsOpt.get();
        for (auto it = projectDatasets->begin(); it != projectDatasets->end(); it++) {
          mDatasets.remove(it->second);
        }
      }
      mProjectDatasets.remove(project.mId);
      mProjects.remove(project.mId);
    }
  }
};

class DPCache : public DatasetProjectCache {
public:

  DPCache(int lru_cap, const char* prefix) : DatasetProjectCache(lru_cap, prefix) {
  }
};

typedef CacheSingleton<DPCache> DatasetProjectSCache;

#endif /* DATASETPROJECTCACHE_H */

