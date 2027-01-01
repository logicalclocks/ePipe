/*
 * This file is part of ePipe
 * Copyright (C) 2026, Hopsworks AB. All rights reserved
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

#ifndef EVENTRULETABLE_H
#define EVENTRULETABLE_H

#include <algorithm>
#include <map>
#include <set>
#include <sstream>
#include "DatasetTable.h"
#include "ProjectTable.h"

struct EventRule {
  std::string mName;
  int mProjectId = DONT_EXIST_INT();
  int mDatasetId = DONT_EXIST_INT();
  // The dataset's directory in HopsFS.
  Int64 mDatasetInodeId = DONT_EXIST_INT64();
  // The directory the rule covers, with all below it.
  std::string mPath;
  // What the name of a file has to end with; empty for any.
  std::string mSuffix;
  // The types of events, as they are published.
  std::set<std::string> mTypes;
  std::string mTopic;
  // Set by EventRuleReader.
  std::string mProject;
  std::string mDataset;

  bool covers(const std::string& path) const {
    return isWithin(path, mPath);
  }

  bool matches(const std::string& type, const std::string& path, bool isDir) const {
    return mTypes.count(type) > 0 && covers(path) && (mSuffix.empty() || (!isDir && endsWith(path, mSuffix)));
  }

  // A moved directory stands for the files below it, whatever their names, and may hold the rule's directory.
  bool matchesMovedDir(const std::string& type, const std::string& path) const {
    return mTypes.count(type) > 0 && (covers(path) || isWithin(mPath, path));
  }

private:
  static bool isWithin(const std::string& path, const std::string& dir) {
    return path.compare(0, dir.size(), dir) == 0 && (path.size() == dir.size() || path[dir.size()] == '/');
  }

  static bool endsWith(const std::string& text, const std::string& end) {
    return text.size() >= end.size() && text.compare(text.size() - end.size(), end.size(), end) == 0;
  }
};

typedef std::vector<EventRule> EventRules;

class EventRuleTable : public DBTable<EventRule> {
public:
  EventRuleTable() : DBTable("fs_event_rule") {
    addColumn("name");
    addColumn("project_id");
    addColumn("dataset_id");
    addColumn("dataset_inode_id");
    addColumn("path");
    addColumn("suffix");
    addColumn("events");
    addColumn("topic");
  }

  EventRule getRow(NdbRecAttr* value[]) override {
    EventRule rule;
    rule.mName = get_string(value[0]);
    rule.mProjectId = value[1]->int32_value();
    rule.mDatasetId = value[2]->int32_value();
    rule.mDatasetInodeId = value[3]->int64_value();
    rule.mPath = get_string(value[4]);
    rule.mSuffix = get_string(value[5]);
    std::stringstream types(get_string(value[6]));
    for (std::string type; std::getline(types, type, ',');) {
      rule.mTypes.insert(type);
    }
    rule.mTopic = get_string(value[7]);
    return rule;
  }

  EventRules getByDataset(Ndb* ndb, Int64 datasetInodeId) {
    AnyMap key;
    key[3] = datasetInodeId;
    return doRead(ndb, "dataset_inode_id", key);
  }

  std::set<Int64> getDatasets(Ndb* ndb) {
    std::set<Int64> datasets;
    getAll(ndb);
    while (next()) {
      datasets.insert(currRow().mDatasetInodeId);
    }
    return datasets;
  }
};

// Reads rules with the names of their project and dataset, for one thread.
class EventRuleReader {
public:
  explicit EventRuleReader(Ndb* ndb) : mNdb(ndb), mProjects(1), mDatasets(1) {
  }

  // The rules of a dataset, but for those that are being deleted with their project or dataset.
  EventRules read(Int64 datasetInodeId) {
    EventRules rules = mRules.getByDataset(mNdb.get(), datasetInodeId);
    rules.erase(std::remove_if(rules.begin(), rules.end(), [this](EventRule& rule) { return !name(rule); }), rules.end());
    return rules;
  }

private:
  static constexpr size_t MAX_NAMES = 10000;

  const std::unique_ptr<Ndb> mNdb;
  EventRuleTable mRules;
  ProjectTable mProjects;
  DatasetTable mDatasets;
  // By dataset id: neither name changes, and no id is used again.
  std::map<int, std::pair<std::string, std::string>> mNames;

  bool name(EventRule& rule) {
    auto names = mNames.find(rule.mDatasetId);
    if (names == mNames.end()) {
      const std::string project = mProjects.get(mNdb.get(), rule.mProjectId).mProjectName;
      const std::string dataset = mDatasets.get(mNdb.get(), rule.mDatasetId).mDatasetName;
      if (project.empty() || dataset.empty()) {
        return false;
      }
      if (mNames.size() >= MAX_NAMES) {
        mNames.clear();
      }
      names = mNames.emplace(rule.mDatasetId, std::make_pair(project, dataset)).first;
    }
    rule.mProject = names->second.first;
    rule.mDataset = names->second.second;
    return true;
  }
};

#endif /* EVENTRULETABLE_H */
