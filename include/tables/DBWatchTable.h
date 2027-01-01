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

#ifndef DBWATCHTABLE_H
#define DBWATCHTABLE_H
#include "DBTable.h"

#define PRIMARY_INDEX "PRIMARY"

typedef std::vector<NdbDictionary::Event::TableEvent> TEventVec;
typedef typename TEventVec::size_type evtvec_size_type;

enum LogType{
  FSLOG,
  HOPSWORKSLOG,
  // A file a walk of its directory found: no log row stands behind it.
  WALK
};

struct LogHandler{
  virtual ~LogHandler() = default;
  virtual void removeLog(Ndb* connection) const= 0;
  virtual LogType getType() const = 0;
  virtual std::string getDescription() const = 0;
  // The row's key as its table's getPKStr gives it.
  virtual std::string getPKStr() const = 0;
  // Called once OpenSearch has the event and its log row is gone.
  virtual void done() const {
  }
};

template<typename TableRow>
class DBWatchTable : public DBTable<TableRow> {
public:
  DBWatchTable(const std::string table);
  evtvec_size_type getNoEvents() const;
  NdbDictionary::Event::TableEvent getEvent(evtvec_size_type index) const;
  virtual ~DBWatchTable();
  virtual std::string getPKStr(TableRow row);
  virtual LogHandler* getLogRemovalHandler(TableRow row);

  // A log table, whose rows stay until ePipe deletes them, can be read again after events are lost.
  bool isLog() const {
    return !mRecoveryIndex.empty();
  }

  // Whether the row stays in the log although the tailer has passed it on and holds it no longer.
  virtual bool staysInLog(const TableRow& row) const {
    return false;
  }

  // The rows of a log table in the order of its recovery index, from the key `from` on, each with
  // the GCI of its write and its key in that index, until visit returns false. Rows of one file
  // come in the order HopsFS wrote them.
  template<typename Visit>
  void scanLog(Ndb* connection, Int64 from, Visit visit) {
    this->scanIndexFrom(connection, mRecoveryIndex, from, [&](const TableRow& row, Uint64 gci) {
      return visit(row, gci, getIndexKey(row));
    });
  }

protected:
  // The row's key in the recovery index.
  virtual Int64 getIndexKey(const TableRow& row) {
    return 0;
  }

private:
  TEventVec mWatchEvents;
  std::string mRecoveryIndex;

protected:
  void addWatchEvent(NdbDictionary::Event::TableEvent event);
  void addRecoveryIndex(const std::string recovery);

};

template<typename TableRow>
DBWatchTable<TableRow>::DBWatchTable(const std::string table) : DBTable<TableRow>(table) {
}

template<typename TableRow>
void DBWatchTable<TableRow>::addWatchEvent(NdbDictionary::Event::TableEvent event) {
  mWatchEvents.push_back(event);
}

template<typename TableRow>
evtvec_size_type DBWatchTable<TableRow>::getNoEvents() const {
  return mWatchEvents.size();
}

template<typename TableRow>
NdbDictionary::Event::TableEvent DBWatchTable<TableRow>::getEvent(evtvec_size_type index) const {
  if (index < mWatchEvents.size()) {
    return mWatchEvents[index];
  }
  return NdbDictionary::Event::TE_INSERT;
}

template<typename TableRow>
void DBWatchTable<TableRow>::addRecoveryIndex(const std::string recovery) {
  mRecoveryIndex = recovery;
}

template<typename TableRow>
DBWatchTable<TableRow>::~DBWatchTable() {
}

template<typename TableRow>
std::string DBWatchTable<TableRow>::getPKStr(TableRow row) {
  return "";
}

template<typename TableRow>
LogHandler* DBWatchTable<TableRow>::getLogRemovalHandler(TableRow row) {
  return nullptr;
}
#endif /* DBWATCHTABLE_H */

