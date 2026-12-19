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

#ifndef DBTABLE_H
#define DBTABLE_H

#include <boost/any.hpp>
#include <exception>
#include <limits>
#include <memory>
#include "boost/optional.hpp"
#include "DBTableBase.h"

typedef NdbRecAttr** Row;
typedef boost::unordered_map<int, Row> UIRowMap;
typedef boost::any Any;
typedef boost::unordered_map<int, Any> AnyMap;
typedef std::vector<AnyMap> AnyVec;

template<typename TableRow>
class DBTable : public DBTableBase {
public:
  DBTable(const std::string table);

  void getAll(Ndb* connection);
  bool next();
  TableRow currRow();
  Uint64 currEpoch();

  virtual TableRow getRow(NdbRecAttr* values[]) = 0;

  virtual ~DBTable();

private:
  bool mReadEpoch;
  const NdbDictionary::Dictionary* mDatabase;
  const NdbDictionary::Table* mTable;
  const NdbDictionary::Index* mIndex;

  NdbTransaction* mCurrentTransaction;
  NdbOperation* mCurrentOperation;
  NdbRecAttr** mCurrentRow;

  void close();
  void abortTransaction();
  void applyConditionOnOperation(NdbOperation* operation, AnyMap& any);
  
protected:
  // Closes the transaction of a method that an exception leaves, so a retry starts clean. A
  // method that keeps its transaction open on return, as getAll does for next, keeps it.
  class TransactionGuard {
  public:
    explicit TransactionGuard(DBTable* table) : mTable(table), mExceptions(std::uncaught_exceptions()) {
    }
    ~TransactionGuard() {
      if (std::uncaught_exceptions() > mExceptions) {
        mTable->abortTransaction();
      }
    }
  private:
    DBTable* mTable;
    int mExceptions;
  };

  // A scan's nextResult: true for a row, false at the end, NdbRetryableError or exit on an error.
  bool nextScanRow(NdbScanOperation* operation, bool fetch);

  // Reads the rows of an ordered index in its order, from the key `from` on (inclusive; the
  // smallest Int64 reads them all), and hands each row with the GCI of its last write to visit
  // until visit returns false.
  template<typename Visit>
  void scanIndexFrom(Ndb* connection, const std::string& index, Int64 from, Visit visit);

  NdbRecAttr** getColumnValues(NdbOperation* op);
  void start(Ndb* connection);
  void start(Ndb* connection, boost::optional<Int64> partitionId);
  void end();

  TableRow doRead(Ndb* connection, Any any);
  TableRow doRead(Ndb* connection, AnyMap& any);
  std::vector<TableRow> doRead(Ndb* connection, AnyVec& pks);
  boost::unordered_map<int, TableRow> doRead(Ndb* connection, UISet& ids);
  boost::unordered_map<Int64, TableRow> doRead(Ndb* connection, ULSet& ids);
  
  std::vector<TableRow> doRead(Ndb* connection, std::string index, AnyMap& anys);
  std::vector<TableRow> doRead(Ndb* connection, std::string index, AnyMap& anys, boost::optional<Int64> partitionId);
  std::vector<TableRow> doReadByUniqueIndex(Ndb* connection, std::string index, AnyMap& anys);
  bool rowsExists(Ndb* connection, std::string index, AnyMap& anys);

  void doDelete(Any any);
  void doDelete(AnyMap& any);
  int deleteByIndex(Ndb* connection, std::string index, AnyMap& anys);
  int deleteByIndex(Ndb* connection, std::string index, AnyMap& anys, boost::optional<Int64> partitionId);

  void getAll(Ndb* connection, std::string index);
  void setReadEpoch(bool readEpoch);
  
  int getColumnIdInDB(int colIndex);
  int getColumnIdInDB(const char* colName);
  
  virtual void applyConditionOnGetAll(NdbScanFilter& filter);
  void convert(UISet& ids, AnyVec& resultAny, IVec& resultVec);
  void convert(ULSet& ids, AnyVec& resultAny, LVec& resultVec);
  Int64 getRandomPartitionId();
};

template<typename TableRow>
DBTable<TableRow>::DBTable(const std::string table)
: DBTableBase(table), mReadEpoch(false), mDatabase(NULL), mTable(NULL), mIndex(NULL),
  mCurrentTransaction(NULL), mCurrentOperation(NULL), mCurrentRow(NULL) {

}

template<typename TableRow>
void DBTable<TableRow>::setReadEpoch(bool readEpoch) {
  mReadEpoch = readEpoch;
  LOG_DEBUG(getName() << " -- ReadEpoch : " << mReadEpoch);
}
template<typename TableRow>
NdbRecAttr** DBTable<TableRow>::getColumnValues(NdbOperation* op) {
  int numCols = mReadEpoch ? getNoColumns() + 1 : getNoColumns();
  NdbRecAttr** values = new NdbRecAttr*[numCols];
  for (strvec_size_type i = 0; i < getNoColumns(); i++) {
    values[i] = getNdbOperationValue(op, getColumn(i).c_str());
  }
  if (mReadEpoch) {
    values[getNoColumns()] = getNdbOperationValue(op,
        NdbDictionary::Column::ROW_GCI64);
  }
  return values;
}

template<typename TableRow>
void DBTable<TableRow>::getAll(Ndb* connection) {
  TransactionGuard guard(this);
  start(connection);
  LOG_DEBUG(getName() << " -- GetAll");
  NdbScanOperation* operation = getNdbScanOperation(mCurrentTransaction, mTable);
  operation->readTuples(NdbOperation::LM_CommittedRead);
  mCurrentOperation = operation;
  NdbScanFilter filter(mCurrentOperation);
  applyConditionOnGetAll(filter);
  mCurrentRow = getColumnValues(mCurrentOperation);
  executeTransaction(mCurrentTransaction, NdbTransaction::Commit);
}

template<typename TableRow>
void DBTable<TableRow>::getAll(Ndb* connection, std::string index) {
  TransactionGuard guard(this);
  start(connection);
  LOG_DEBUG(getName() << " -- GetAll with index : " << index);
  mIndex = getIndex(mDatabase, index);
  NdbIndexScanOperation* operation = getNdbIndexScanOperation(mCurrentTransaction, mIndex);
  operation->readTuples(NdbOperation::LM_CommittedRead, NdbScanOperation::SF_OrderBy);
  mCurrentOperation = operation;
  mCurrentRow = getColumnValues(mCurrentOperation);
  executeTransaction(mCurrentTransaction, NdbTransaction::Commit);
}

template<typename TableRow>
template<typename Visit>
void DBTable<TableRow>::scanIndexFrom(Ndb* connection, const std::string& index, Int64 from, Visit visit) {
  TransactionGuard guard(this);
  start(connection);
  mIndex = getIndex(mDatabase, index);
  NdbIndexScanOperation* operation = getNdbIndexScanOperation(mCurrentTransaction, mIndex);
  if (operation->readTuples(NdbOperation::LM_CommittedRead, NdbScanOperation::SF_OrderBy) != 0) {
    ndbFail(operation->getNdbError());
  }
  mCurrentOperation = operation;
  if (from != std::numeric_limits<Int64>::min()) {
    const NdbDictionary::Column* key = mIndex->getColumn(0);
    Int32 from32 = static_cast<Int32>(std::max<Int64>(from, std::numeric_limits<Int32>::min()));
    const void* bound = nullptr;
    if (key->getType() == NdbDictionary::Column::Bigint) {
      bound = &from;
    } else if (key->getType() == NdbDictionary::Column::Int) {
      bound = &from32;
    } else {
      LOG_FATAL(getName() << ": index " << index << " starts with a column that is neither int nor bigint");
    }
    if (operation->setBound(key->getName(), NdbIndexScanOperation::BoundLE, bound) != 0) {
      ndbFail(operation->getNdbError());
    }
  }
  bool readEpoch = mReadEpoch;
  mReadEpoch = true;
  mCurrentRow = getColumnValues(mCurrentOperation);
  mReadEpoch = readEpoch;
  executeTransaction(mCurrentTransaction, NdbTransaction::NoCommit);
  while (nextScanRow(operation, true)) {
    // ROW_GCI64 holds the GCI in its high word; without extra GCI bits on the table, the low word
    // is all ones rather than the epoch within the GCI.
    Uint64 gci = mCurrentRow[getNoColumns()]->u_64_value() >> 32;
    if (!visit(getRow(mCurrentRow), gci)) {
      break;
    }
  }
  close();
}

template<typename TableRow>
void DBTable<TableRow>::start(Ndb* connection) {
  start(connection, boost::none);
}

template<typename TableRow>
void DBTable<TableRow>::start(Ndb* connection, boost::optional<Int64> partitionId) {
  abortTransaction();
  mDatabase = getDatabase(connection);
  mTable = getTable(mDatabase);
  if(partitionId){
    Int64 partId = partitionId.get();
    Ndb::Key_part_ptr distkey[2];
    distkey[0].ptr= (const void*) &partId;
    distkey[0].len= sizeof(partId);
    distkey[1].ptr= NULL;
    distkey[1].len= 0;

    LOG_DEBUG(getName() << " -- Starting Transaction with partitionId " << partId << " of size " << distkey[0].len);
    mCurrentTransaction = startNdbTransaction(connection, mTable, distkey);
    LOG_DEBUG(getName() << " -- Start Transaction with partitionId " << partId);
  }else{
    mCurrentTransaction = startNdbTransaction(connection);
    LOG_DEBUG(getName() << " -- Start Transaction ");
  }
}

template<typename TableRow>
void DBTable<TableRow>::end() {
  TransactionGuard guard(this);
  try{
    executeTransaction(mCurrentTransaction, NdbTransaction::Commit);
    close();
  }catch(NdbTupleDidNotExist& e){
    close();
    throw e;
  }
}

template<typename TableRow>
void DBTable<TableRow>::close() {
  abortTransaction();
  LOG_DEBUG(getName() << " -- Close Transaction");
}

template<typename TableRow>
void DBTable<TableRow>::abortTransaction() {
  if (mCurrentTransaction != NULL) {
    mCurrentTransaction->close();
  }
  mCurrentOperation = NULL;
  mCurrentTransaction = NULL;
  // getColumnValues allocates the array; the NdbRecAttrs it points to belong to the closed transaction.
  delete[] mCurrentRow;
  mCurrentRow = NULL;
}

template<typename TableRow>
bool DBTable<TableRow>::nextScanRow(NdbScanOperation* operation, bool fetch) {
  int result = operation->nextResult(fetch);
  if (result == -1) {
    ndbFail(operation->getNdbError());
  }
  return result == 0;
}

template<typename TableRow>
bool DBTable<TableRow>::next() {
  if (mCurrentOperation != NULL) {
    if (mCurrentOperation->getType() != NdbOperation::PrimaryKeyAccess) {
      TransactionGuard guard(this);
      NdbScanOperation* operation = dynamic_cast<NdbScanOperation*> (mCurrentOperation);
      bool hasNext = nextScanRow(operation, true);
      if (!hasNext) {
        operation->close();
        close();
      }
      return hasNext;
    } else {
      LOG_ERROR("Next should only be called on scan or index operations");
    }
  } else {
    LOG_INFO("Operation is null");
  }
  return false;
}

template<typename TableRow>
TableRow DBTable<TableRow>::currRow() {
  return getRow(mCurrentRow);
}

template<typename TableRow>
Uint64 DBTable<TableRow>::currEpoch() {
  Uint64 epoch = 0;
  if (mReadEpoch) {
    epoch = mCurrentRow[getNoColumns()]->u_64_value();
  }
  return epoch;
}

template<typename TableRow>
TableRow DBTable<TableRow>::doRead(Ndb* connection, Any any){
  AnyMap a;
  a[0] = any; 
  return doRead(connection, a);
}

template<typename TableRow>
TableRow DBTable<TableRow>::doRead(Ndb* connection, AnyMap& any) {
  TransactionGuard guard(this);
  start(connection);
  LOG_DEBUG(getName() << " -- doRead ");
  mCurrentOperation = getNdbOperation(mCurrentTransaction, mTable);
  mCurrentOperation->readTuple(NdbOperation::LM_CommittedRead);
  applyConditionOnOperation(mCurrentOperation, any);
  mCurrentRow = getColumnValues(mCurrentOperation);
  executeTransaction(mCurrentTransaction, NdbTransaction::Commit);
  // A missing row leaves the transaction committed and the operation with error 626, whose
  // values are undefined: a default row stands in for it.
  TableRow row = mCurrentOperation->getNdbError().code == 626 ? TableRow() : getRow(mCurrentRow);
  close();
  return row;
}

template<typename TableRow>
std::vector<TableRow> DBTable<TableRow>::doRead(Ndb* connection, std::string index, AnyMap& any){
  return doRead(connection, index, any, boost::none);
}

template<typename TableRow>
std::vector<TableRow> DBTable<TableRow>::doRead(Ndb* connection, std::string index, AnyMap& any, boost::optional<Int64> partitionId){
  TransactionGuard guard(this);
  start(connection, partitionId);
  LOG_DEBUG(getName() << " -- doRead with index : " << index);
  mIndex = getIndex(mDatabase, index);
  NdbIndexScanOperation* operation = getNdbIndexScanOperation(mCurrentTransaction, mIndex);
  operation->readTuples(NdbOperation::LM_CommittedRead);
  mCurrentOperation = operation;
  applyConditionOnOperation(operation, any);
  mCurrentRow = getColumnValues(mCurrentOperation);
  executeTransaction(mCurrentTransaction, NdbTransaction::Commit);
  std::vector<TableRow> results;
  while (nextScanRow(operation, true)){
    TableRow row = getRow(mCurrentRow);
    results.push_back(row);
  }
  close();
  return results;
}

template<typename TableRow>
std::vector<TableRow> DBTable<TableRow>::doReadByUniqueIndex(Ndb* connection, std::string index, AnyMap& any){
  TransactionGuard guard(this);
  start(connection);
  LOG_DEBUG(getName() << " -- doRead with unique index : " << index);
  mIndex = getIndex(mDatabase, index);
  NdbIndexOperation* operation = getNdbIndexOperation(mCurrentTransaction, mIndex);
  operation->readTuple(NdbOperation::LM_CommittedRead);
  mCurrentOperation = operation;
  applyConditionOnOperation(operation, any);
  mCurrentRow = getColumnValues(mCurrentOperation);
  std::vector<TableRow> results;
  if (mCurrentTransaction->execute(NdbTransaction::Commit) == 0) {
    results.push_back(getRow(mCurrentRow));
  } else if (mCurrentTransaction->getNdbError().code != 626) {
    ndbFail(mCurrentTransaction->getNdbError());
  }
  close();
  return results;
}

template<typename TableRow>
int DBTable<TableRow>::deleteByIndex(Ndb* connection, std::string index, AnyMap& any) {
  return deleteByIndex(connection, index, any, boost::none);
}

template<typename TableRow>
int DBTable<TableRow>::deleteByIndex(Ndb* connection, std::string index, AnyMap& any, boost::optional<Int64> partitionId) {
  TransactionGuard guard(this);
  start(connection, partitionId);
  LOG_INFO(getName() << " -- deleteByIndex with index : " << index);
  mIndex = getIndex(mDatabase, index);
  NdbIndexScanOperation* operation = getNdbIndexScanOperation(mCurrentTransaction, mIndex);
  operation->readTuples(NdbOperation::LM_Exclusive);
  mCurrentOperation = operation;
  applyConditionOnOperation(operation, any);
  executeTransaction(mCurrentTransaction, NdbTransaction::NoCommit);

  int count = 0;
  while(nextScanRow(operation, true)) // Outer loop for each batch of rows
  {
    do
    {
      operation->deleteCurrentTuple(); // Inner loop for each row within batch
      count++;
    } while(nextScanRow(operation, false));
    executeTransaction(mCurrentTransaction, NdbTransaction::NoCommit); // When no more rows in batch, exeute all defined deletes
  }

  executeTransaction(mCurrentTransaction, NdbTransaction::Commit);
  close();
  return count;
}

template<typename TableRow>
bool DBTable<TableRow>::rowsExists(Ndb* connection, std::string index,
    AnyMap& any){
  TransactionGuard guard(this);
  start(connection);
  LOG_DEBUG(getName() << " -- hasResults with index : " << index);
  mIndex = getIndex(mDatabase, index);
  NdbIndexScanOperation* operation = getNdbIndexScanOperation(mCurrentTransaction, mIndex);
  operation->readTuples(NdbOperation::LM_CommittedRead);
  mCurrentOperation = operation;
  applyConditionOnOperation(operation, any);
  mCurrentRow = getColumnValues(mCurrentOperation);
  executeTransaction(mCurrentTransaction, NdbTransaction::Commit);
  bool hasMoreRows = nextScanRow(operation, true);
  close();
  return hasMoreRows;
}

template<typename TableRow>
void DBTable<TableRow>::doDelete(Any any) {
  AnyMap a;
  a[0] = any;
  doDelete(a);
}

template<typename TableRow>
void DBTable<TableRow>::doDelete(AnyMap& any) {
  TransactionGuard guard(this);
  LOG_DEBUG(getName() << " -- doDelete ");
  mCurrentOperation = getNdbOperation(mCurrentTransaction, mTable);
  mCurrentOperation->deleteTuple();
  applyConditionOnOperation(mCurrentOperation, any);
}


template<typename TableRow>
boost::unordered_map<int, TableRow> DBTable<TableRow>::doRead(Ndb* connection, UISet& ids){
  AnyVec anyVec;
  IVec idsVec;
  convert(ids, anyVec, idsVec);
  std::vector<TableRow> rows = doRead(connection, anyVec);
  boost::unordered_map<int, TableRow> results;
  int i=0;
  for(typename std::vector<TableRow>::iterator it = rows.begin(); it!=rows.end(); ++it, i++){
    results[idsVec[i]]=*it;
  }
  return results;
}

template<typename TableRow>
boost::unordered_map<Int64, TableRow> DBTable<TableRow>::doRead(Ndb* connection, ULSet& ids){
  AnyVec anyVec;
  LVec idsVec;
  convert(ids, anyVec, idsVec);
  std::vector<TableRow> rows = doRead(connection, anyVec);
  boost::unordered_map<Int64, TableRow> results;
  int i=0;
  for(typename std::vector<TableRow>::iterator it = rows.begin(); it!=rows.end(); ++it, i++){
    results[idsVec[i]]=*it;
  }
  return results;
}

template<typename TableRow>
std::vector<TableRow> DBTable<TableRow>::doRead(Ndb* connection, AnyVec& pks){
  TransactionGuard guard(this);
  start(connection);
  LOG_DEBUG(getName() << " -- doRead : " << pks.size() << " rows");
  std::vector<std::unique_ptr<NdbRecAttr*[]>> rows;
  for(AnyVec::iterator it=pks.begin(); it != pks.end(); ++it){
    AnyMap pk = *it;
    NdbOperation* op = getNdbOperation(mCurrentTransaction, mTable);
    op->readTuple(NdbOperation::LM_CommittedRead);
    applyConditionOnOperation(op, pk);
    rows.emplace_back(getColumnValues(op));
  }
  executeTransaction(mCurrentTransaction, NdbTransaction::Commit);
  
  std::vector<TableRow> results;
  for(auto& values : rows){
    results.push_back(getRow(values.get()));
  }
  close();
  return results;
}

template<typename TableRow>
int DBTable<TableRow>::getColumnIdInDB(int colIndex) {
  return getColumnIdInDB(getColumn(colIndex).c_str());
}

template<typename TableRow>
int DBTable<TableRow>::getColumnIdInDB(const char* colName) {
  if(mTable != NULL){
    int id = mTable->getColumn(colName)->getColumnNo();
    LOG_DEBUG(getName() << " -- Got id [" << id << "] for Column [" << colName << "]");
    return id;
  }
  return DONT_EXIST_INT();
}

template<typename TableRow>
void DBTable<TableRow>::applyConditionOnGetAll(NdbScanFilter& filter) {
//Do nothing, override to add conditions
}

template<typename TableRow>
void DBTable<TableRow>::applyConditionOnOperation(NdbOperation* operation, AnyMap& any) {
  std::stringstream log;
  LOG_DEBUG(getName() << " -- apply condition");
  for (AnyMap::iterator it = any.begin(); it != any.end(); ++it) {
    int i = it->first;
    Any a = it->second;
    std::string colName = getColumn(i);
    if (a.type() == typeid (int)) {
      int pk = boost::any_cast<int>(a);
      log << colName << " = " << pk << std::endl;
      operation->equal(colName.c_str(), pk);
    } else if(a.type() == typeid(Int64)){
      Int64 pk = boost::any_cast<Int64>(a);
      log << colName << " = " << pk << std::endl;
      operation->equal(colName.c_str(), pk);
    } else if(a.type() == typeid(Int8)){
      Int8 pk = boost::any_cast<Int8>(a);
      log << colName << " = " << (int) pk << std::endl;
      operation->equal(colName.c_str(), pk);
    } else if(a.type() == typeid(Int16)){
      Int16 pk = boost::any_cast<Int16>(a);
      log << colName << " = " << pk << std::endl;
      operation->equal(colName.c_str(), pk);
    } else if (a.type() == typeid (std::string)) {
      std::string pk = boost::any_cast<std::string>(a);
      log << colName << " = " << pk << std::endl;
      operation->equal(colName.c_str(), get_ndb_varchar(utf8_to_latin1(pk),
              mTable->getColumn(colName.c_str())->getArrayType()).c_str());
    }else{
      LOG_ERROR(getName() << " -- apply where unknown type" << a.type().name());
    }
  }
  LOG_DEBUG(getName() << " -- apply conditions on operation " << std::endl << log.str());
}

template<typename TableRow>
void DBTable<TableRow>::convert(UISet& ids, AnyVec& resultAny, IVec& resultVec){
  for(UISet::iterator it=ids.begin(); it != ids.end(); ++it){
    int id = *it;
    AnyMap a;
    a[0]=id;
    resultAny.push_back(a);
    resultVec.push_back(id);
  }
}

template<typename TableRow>
void DBTable<TableRow>::convert(ULSet& ids, AnyVec& resultAny, LVec& resultVec){
  for(ULSet::iterator it=ids.begin(); it != ids.end(); ++it){
    Int64 id = *it;
    AnyMap a;
    a[0]=id;
    resultAny.push_back(a);
    resultVec.push_back(id);
  }
}

template<typename TableRow>
Int64 DBTable<TableRow>:: getRandomPartitionId(){
  std::srand(std::time(nullptr));
  Int64 partitionId = 1 + std::rand()/((RAND_MAX + 1u)/6);
  return partitionId;
}

template<typename TableRow>
DBTable<TableRow>::~DBTable() {

}
#endif /* TABLE_H */

