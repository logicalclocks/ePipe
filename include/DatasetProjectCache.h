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

  // Caches the dataset's project and returns whether ePipe indexes the dataset: true only for a
  // dataset directly under /Projects/<project> that DatasetRow::isIndexed accepts.
  bool loadDatasetFromInode(Int64 datasetInodeId, Ndb* hopsConnection, INodeTable& inodesTable, Ndb* hopsworksConnection,
                            ProjectTable& projectTable, DatasetTable& datasetTable, INodeRow projectsInode) {
    Guard guard(mLock);
    LOG_DEBUG("handling mutation - cache load - dataset inode");
    INodeRow datasetInode = loadDatasetInode(datasetInodeId, hopsConnection, inodesTable);
    if(datasetInode.mId != datasetInodeId) {
      return false;
    }
    LOG_DEBUG("handling mutation - cache load - project inode");
    Int64 projectInodeId = loadProjectInode(datasetInode, hopsConnection, inodesTable, projectsInode);
    if (projectInodeId == DONT_EXIST_INT64()) {
      return false;
    }
    if (projectInodeId != datasetInode.mParentId) {
      return false;
    }
    INodeRow projectInode = mProjectInodes.get(projectInodeId).get();
    mDatasetProjectInode.put(datasetInode.mId, projectInode.mId);
    LOG_DEBUG("handling mutation - cache load - project");
    ProjectRow project = loadProjectFromName(projectInode.mName, hopsworksConnection, projectTable);
    if (project.mProjectName != projectInode.mName) {
      return false;
    }
    LOG_DEBUG("handling mutation - cache load - dataset");
    DatasetRow dataset = loadDataset(datasetInode.mName, project.mId, hopsworksConnection, datasetTable);
    if (dataset.mDatasetName != datasetInode.mName) {
      return false;
    }
    return dataset.isIndexed(project.mProjectName);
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

  std::string getProjectName(Int64 datasetInodeId) {
    Guard guard(mLock);
    boost::optional<Int64> projectInodeIdOpt = mDatasetProjectInode.get(datasetInodeId);
    if(projectInodeIdOpt) {
      boost::optional<INodeRow> projectInodeOpt = mProjectInodes.get(projectInodeIdOpt.get());
      if(projectInodeOpt) {
        return projectInodeOpt.get().mName;
      }
    }
    return DONT_EXIST_STR();
  }

  int getProjectId(Int64 datasetInodeId) {
    Guard guard(mLock);
    boost::optional<Int64> projectInodeIdOpt = mDatasetProjectInode.get(datasetInodeId);
    if(projectInodeIdOpt) {
      boost::optional<INodeRow> projectInodeOpt = mProjectInodes.get(projectInodeIdOpt.get());
      if(projectInodeOpt) {
        boost::optional<int> projectOpt = mProjectNames.get(projectInodeOpt.get().mName);
        if(projectOpt) {
          return projectOpt.get();
        }
      }
    }
    return DONT_EXIST_INT();
  }

  std::string getDatasetName(Int64 datasetInodeId) {
    Guard guard(mLock);
    boost::optional<INodeRow> datasetInodeOpt = mDatasetInodes.get(datasetInodeId);
    if(datasetInodeOpt) {
      return datasetInodeOpt.get().mName;
    }
    return DONT_EXIST_STR();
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
  Cache<Int64, Int64> mDatasetProjectInode;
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
    DatasetRow dataset;
    boost::shared_ptr<PCKMap> projectDatasets;
    if(opt) {
      projectDatasets = opt.get();
    } else {
      projectDatasets = boost::make_shared<PCKMap>();
      mProjectDatasets.put(projectId, projectDatasets);
    }
    if(projectDatasets->find(name) == projectDatasets->end()) {
      dataset = datasetTable.get(hopsworksConnection, name, projectId);
      if(dataset.mDatasetName == name) {
        std::pair<std::string, int> newDatasetLink(name, dataset.mId);
        projectDatasets->insert(newDatasetLink);
        mDatasets.put(dataset.mId, dataset);
      }
    } else {
      int datasetId = projectDatasets->at(name);
      boost::optional<DatasetRow> datasetOpt = mDatasets.get(datasetId);
      if(datasetOpt) {
        dataset = datasetOpt.get();
      } else {
        dataset = datasetTable.get(hopsworksConnection, datasetId);
        if (dataset.mId == datasetId) {
          std::pair<std::string, int> newDatasetLink(name, dataset.mId);
          projectDatasets->erase(name);
          projectDatasets->insert(newDatasetLink);
          mDatasets.put(dataset.mId, dataset);
        }
      }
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
            for (auto it = projectDatasets->begin(); it != projectDatasets->end(); it++) {
              mDatasets.remove(it->second);
            }
            projectDatasets->erase(datasetName);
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

