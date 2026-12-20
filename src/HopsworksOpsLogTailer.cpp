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

#include "HopsworksOpsLogTailer.h"

HopsworksOpsLogTailer::HopsworksOpsLogTailer(Ndb *ndb, const int poll_maxTimeToWait, const Barrier barrier, CatchUpConf catchUp, ProjectsElasticSearch *elastic, const int lru_cap, const std::string search_index,
    std::function<void(Int64, int)> indexDatasetFiles)
    : TableTailer(ndb, new HopsworksOpsLogTable(), poll_maxTimeToWait, barrier, catchUp),
      mElasticSearch(elastic), mProjectTable(lru_cap), mDatasetTable(lru_cap), mSearchIndex(search_index),
      mIndexDatasetFiles(indexDatasetFiles){
}

void HopsworksOpsLogTailer::handleEvent(NdbDictionary::Event::TableEvent eventType, HopsworksOpRow pre, HopsworksOpRow row){
  LOG_DEBUG(row.to_string());
  eBulk bulk;
  ptime arrivalTime = Utils::getCurrentTime();
  bulk.mStartProcessing = Utils::getCurrentTime();
  switch (row.mOpOn)
  {
  case Dataset:
    handleDataset(arrivalTime, bulk, row);
    break;
  case Project:
    handleProject(arrivalTime, bulk, row);
    break;
  default:
    LOG_ERROR("Unknown ops_log entry " << row.to_string());
    // Its log row goes, or every catch-up would read it again.
    bulk.push(mHopsworksLogTable.getLogRemovalHandler(row), row.mInodeId, arrivalTime, "");
  }
  bulk.mEndProcessing = Utils::getCurrentTime();
  mElasticSearch->addData(bulk);
}

void HopsworksOpsLogTailer::handleDataset(ptime arrivalTime, eBulk &bulk, HopsworksOpRow logEvent){
  std::string json;
  eEvent::EventType eventType;
  Int64 docId = logEvent.mDatasetINodeId;
  if (logEvent.mOpType == HopsworksDelete){
    docId = logEvent.mInodeId;
    json = DatasetRow::to_delete_json(mSearchIndex, logEvent.mInodeId);
    eventType = eEvent::EventType::DeleteEvent;
    DatasetProjectSCache::getInstance().removeDatasetByInodeId(logEvent.mInodeId);
  } else {
    DatasetRow dataset = DatasetProjectSCache::getInstance().loadDatasetFromId(logEvent.mOpId, mNdbConnection, mDatasetTable);
    ProjectRow project = DatasetProjectSCache::getInstance().loadProjectFromId(dataset.mProjectId, mNdbConnection, mProjectTable);
    if (dataset.isIndexed(project.mProjectName)) {
      // Before the log row goes with this bulk, so a crash during the walk reads the Add again.
      if (logEvent.mOpType == HopsworksAdd) {
        mIndexDatasetFiles(logEvent.mDatasetINodeId, dataset.mProjectId);
      }
      json = dataset.to_upsert_json(mSearchIndex, logEvent.mDatasetINodeId);
      eventType = logEvent.mOpType == HopsworksAdd ? eEvent::EventType::AddEvent : eEvent::EventType::UpdateEvent;
    } else {
      // Hopsworks logs the feature store's Hive database as a searchable dataset, and the
      // dataset may be gone by the time ePipe reads the log.
      LOG_DEBUG("Dataset " << dataset.mDatasetName << " is not indexed, deleting " << logEvent.mDatasetINodeId);
      json = DatasetRow::to_delete_json(mSearchIndex, logEvent.mDatasetINodeId);
      eventType = eEvent::EventType::DeleteEvent;
    }
  }
  bulk.push(mHopsworksLogTable.getLogRemovalHandler(logEvent), docId, arrivalTime, json, eventType, eEvent::AssetType::Dataset);
}

void HopsworksOpsLogTailer::handleProject(ptime arrivalTime, eBulk &bulk, HopsworksOpRow logEvent){
  std::string json;
  eEvent::EventType eventType;
  if (logEvent.mOpType == HopsworksDelete){
    json = ProjectRow::to_delete_json(mSearchIndex, logEvent.mInodeId);
    eventType = eEvent::EventType::DeleteEvent;
    DatasetProjectSCache::getInstance().removeProjectByInodeId(logEvent.mInodeId);
  } else {
    ProjectRow project = DatasetProjectSCache::getInstance().loadProjectFromId(logEvent.mOpId, mNdbConnection, mProjectTable);
    if (project.mId == logEvent.mOpId) {
      json = project.to_upsert_json(mSearchIndex, logEvent.mInodeId);
      eventType = logEvent.mOpType == HopsworksAdd ? eEvent::EventType::AddEvent : eEvent::EventType::UpdateEvent;
    } else {
      json = ProjectRow::to_delete_json(mSearchIndex, logEvent.mInodeId);
      eventType = eEvent::EventType::DeleteEvent;
    }
  }
  bulk.push(mHopsworksLogTable.getLogRemovalHandler(logEvent), logEvent.mInodeId, arrivalTime, json, eventType, eEvent::AssetType::Project);
}

HopsworksOpsLogTailer::~HopsworksOpsLogTailer(){
}
