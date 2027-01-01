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

#ifndef EVENTLOGTABLE_H
#define EVENTLOGTABLE_H

#include <set>
#include "DBWatchTable.h"

enum FileOperation {
  FileCreated = 0,
  FileModified = 1,
  FileDeleted = 2,
  FileMoved = 3,
  FileAttributes = 4,
  FileTagged = 5,
  // Changes in the row's dataset were left out of the log. There is one such row for a dataset at most, with inode id
  // and logical time 0.
  FileOverflow = 6
};

struct EventRow {
  // For a move the dataset the file is in afterwards, or the one it left when that is not in a dataset with events.
  Int64 mDatasetId = 0;
  Int64 mInodeId = 0;
  // Grows with each change of the inode. A move takes two numbers and has the second.
  int mLogicalTime = 0;
  FileOperation mOperation = FileCreated;
  // Empty for a file that moved to where there are no events.
  std::string mPath;
  // Of a move; empty and 0 for a file that came from where there are no events.
  std::string mOldPath;
  Int64 mOldDatasetId = 0;
  bool mIsDir = false;
  Int64 mSize = 0;
  // Milliseconds since 1970.
  Int64 mTime = 0;
  // Empty when HopsFS made the change by itself.
  std::string mUser;
};

/*
 * The log of file events, which HopsFS writes in the transaction of each change and ePipe empties.
 *
 * The size of an overflow row is 0 until ePipe starts to send it. A change that HopsFS leaves out while ePipe is sending
 * sets it back to 0, and ePipe then sends another.
 */
class EventLogTable : public DBWatchTable<EventRow> {
public:
  EventLogTable() : DBWatchTable("hdfs_event_log") {
    addColumn("dataset_id");
    addColumn("inode_id");
    addColumn("logical_time");
    addColumn("operation");
    addColumn("path");
    addColumn("old_path");
    addColumn("old_dataset_id");
    addColumn("is_dir");
    addColumn("size");
    addColumn("event_time");
    addColumn("user_name");
    addWatchEvent(NdbDictionary::Event::TE_INSERT);
    // Counted per inode: in this order the rows of a file come as HopsFS wrote them.
    addRecoveryIndex("logical_time");
  }

  EventRow getRow(NdbRecAttr* value[]) override {
    EventRow row;
    row.mDatasetId = value[0]->int64_value();
    row.mInodeId = value[1]->int64_value();
    row.mLogicalTime = value[2]->int32_value();
    row.mOperation = static_cast<FileOperation>(value[3]->short_value());
    row.mPath = get_string(value[4]);
    row.mOldPath = get_string(value[5]);
    row.mOldDatasetId = value[6]->isNULL() == 0 ? value[6]->int64_value() : 0;
    row.mIsDir = value[7]->int8_value() != 0;
    row.mSize = value[8]->int64_value();
    row.mTime = value[9]->int64_value();
    row.mUser = get_string(value[10]);
    return row;
  }

  static std::string key(const EventRow& row) {
    return std::to_string(row.mDatasetId) + "-" + std::to_string(row.mInodeId) + "-" + std::to_string(row.mLogicalTime);
  }

  std::string getPKStr(EventRow row) override {
    return key(row);
  }

  // EventPublisher looks for the overflows by itself.
  bool staysInLog(const EventRow& row) const override {
    return row.mOperation == FileOverflow;
  }

  // Deletes the rows, and notes an overflow for each of the datasets in the same transaction. Rows that are gone
  // already are fine. Only the holder of the lease may delete rows; an overflow too many does no harm.
  void remove(Ndb* ndb, const std::vector<EventRow>& rows, const std::set<Int64>& overflows, Int64 now) {
    const NdbDictionary::Table* table = getTable(getDatabase(ndb));
    Transaction transaction(startNdbTransaction(ndb));
    std::vector<NdbOperation*> deletes;
    for (const EventRow& row : rows) {
      NdbOperation* op = getNdbOperation(transaction.mTransaction, table);
      if (op->deleteTuple() != 0) {
        ndbFail(op->getNdbError());
      }
      setKey(op, row.mDatasetId, row.mInodeId, row.mLogicalTime);
      if (op->setAbortOption(NdbOperation::AO_IgnoreError) != 0) {
        ndbFail(op->getNdbError());
      }
      deletes.push_back(op);
    }
    for (Int64 dataset : overflows) {
      NdbOperation* op = getNdbOperation(transaction.mTransaction, table);
      if (op->writeTuple() != 0) {
        ndbFail(op->getNdbError());
      }
      setKey(op, dataset, 0, 0);
      const std::string noPath = get_ndb_varchar("", table->getColumn("path")->getArrayType());
      if (op->setValue("operation", static_cast<Int16>(FileOverflow)) != 0
          || op->setValue("path", noPath.data()) != 0
          || op->setValue("old_path", static_cast<const char*>(nullptr)) != 0
          || op->setValue("old_dataset_id", static_cast<const char*>(nullptr)) != 0
          || op->setValue("is_dir", static_cast<Int8>(0)) != 0
          || op->setValue("size", UNSENT) != 0
          || op->setValue("event_time", now) != 0
          || op->setValue("user_name", static_cast<const char*>(nullptr)) != 0) {
        ndbFail(op->getNdbError());
      }
    }
    if (rows.empty()) {
      executeTransaction(transaction.mTransaction, NdbTransaction::Commit);
    } else {
      commit(transaction.mTransaction);
    }
    for (NdbOperation* op : deletes) {
      found(op);
    }
  }

  // The datasets with an overflow.
  std::vector<Int64> getOverflows(Ndb* ndb) {
    const NdbDictionary::Dictionary* database = getDatabase(ndb);
    Transaction transaction(startNdbTransaction(ndb));
    NdbIndexScanOperation* scan = getNdbIndexScanOperation(transaction.mTransaction, getIndex(database, "logical_time"));
    const Int32 time = 0;
    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0
        || scan->setBound("logical_time", NdbIndexScanOperation::BoundEQ, &time) != 0) {
      ndbFail(scan->getNdbError());
    }
    NdbRecAttr* dataset = getNdbOperationValue(scan, "dataset_id");
    executeTransaction(transaction.mTransaction, NdbTransaction::NoCommit);
    std::vector<Int64> datasets;
    while (nextScanRow(scan, true)) {
      datasets.push_back(dataset->int64_value());
    }
    return datasets;
  }

  // Before an overflow is sent: notes that it does not cover the changes left out from now on.
  void startOverflow(Ndb* ndb, Int64 dataset) {
    const NdbDictionary::Table* table = getTable(getDatabase(ndb));
    Transaction transaction(startNdbTransaction(ndb));
    if (!lockOverflow(transaction.mTransaction, table, dataset)) {
      return;
    }
    NdbOperation* op = getNdbOperation(transaction.mTransaction, table);
    if (op->updateTuple() != 0) {
      ndbFail(op->getNdbError());
    }
    setKey(op, dataset, 0, 0);
    if (op->setValue("size", SENDING) != 0) {
      ndbFail(op->getNdbError());
    }
    commit(transaction.mTransaction);
  }

  // Once an overflow is sent: deletes it, or returns false when changes were left out since startOverflow.
  bool finishOverflow(Ndb* ndb, Int64 dataset) {
    const NdbDictionary::Table* table = getTable(getDatabase(ndb));
    Transaction transaction(startNdbTransaction(ndb));
    const boost::optional<Int64> size = lockOverflow(transaction.mTransaction, table, dataset);
    if (!size) {
      return true;
    }
    if (*size == UNSENT) {
      return false;
    }
    NdbOperation* op = getNdbOperation(transaction.mTransaction, table);
    if (op->deleteTuple() != 0) {
      ndbFail(op->getNdbError());
    }
    setKey(op, dataset, 0, 0);
    commit(transaction.mTransaction);
    return true;
  }

protected:
  Int64 getIndexKey(const EventRow& row) override {
    return row.mLogicalTime;
  }

private:
  static constexpr Int64 UNSENT = 0;
  static constexpr Int64 SENDING = 1;

  void setKey(NdbOperation* op, Int64 dataset, Int64 inode, int logicalTime) {
    if (op->equal("dataset_id", dataset) != 0 || op->equal("inode_id", inode) != 0
        || op->equal("logical_time", static_cast<Int32>(logicalTime)) != 0) {
      ndbFail(op->getNdbError());
    }
  }

  void commit(NdbTransaction* transaction) {
    if (Lease::get() != nullptr) {
      Lease::get()->check(transaction);
    }
    executeTransaction(transaction, NdbTransaction::Commit);
  }

  // The size of a dataset's overflow, which stays locked until the transaction ends; none without one.
  boost::optional<Int64> lockOverflow(NdbTransaction* transaction, const NdbDictionary::Table* table, Int64 dataset) {
    NdbOperation* op = getNdbOperation(transaction, table);
    if (op->readTuple(NdbOperation::LM_Exclusive) != 0) {
      ndbFail(op->getNdbError());
    }
    setKey(op, dataset, 0, 0);
    NdbRecAttr* size = getNdbOperationValue(op, "size");
    try {
      executeTransaction(transaction, NdbTransaction::NoCommit);
    } catch (const NdbTupleDidNotExist&) {
      return boost::none;
    }
    if (!found(op)) {
      return boost::none;
    }
    return size->int64_value();
  }
};

#endif /* EVENTLOGTABLE_H */
