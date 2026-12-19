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

#ifndef DBTABLEBASE_H
#define DBTABLEBASE_H
#include "Utils.h"

inline static int DONT_EXIST_INT() {
  return -1;
}

inline const static std::string DONT_EXIST_STR() {
  return "-1";
}

inline static Int64 DONT_EXIST_INT64() {
  return -1;
}

typedef typename std::vector<std::string>::size_type strvec_size_type;

struct NdbTupleDidNotExist : public std::exception {
  const char * what () const throw () {
    return "Tuple did not exist";
  }
};

// An NDB error that clears once RonDB is reachable again: a node or cluster failure, a node
// restart, a timeout or overload.
struct NdbRetryableError : public std::runtime_error {
  NdbRetryableError(const std::string& context, const NdbError& error)
  : std::runtime_error(context + " - error " + std::to_string(error.code) + ": " + error.message) {
  }
};

inline bool isRetryable(const NdbError& error) {
  return error.status == NdbError::TemporaryError || error.status == NdbError::UnknownResult;
}

// Runs fn until it returns without an NdbRetryableError, so work waits for RonDB while it is down
// or restarting instead of failing. Each failed attempt must leave nothing half done.
template<typename Fn>
void withNdbRetry(const std::string& what, Fn fn) {
  for (int attempt = 1;; attempt++) {
    try {
      fn();
      if (attempt > 1) {
        LOG_INFO(what << " succeeded after " << attempt << " attempts");
      }
      return;
    } catch (const NdbRetryableError& e) {
      if (attempt == 1 || attempt % 20 == 0) {
        LOG_WARN(what << " waits for RonDB, attempt " << attempt << ": " << e.what());
      }
      boost::this_thread::sleep(boost::posix_time::milliseconds(std::min(5000, 100 << std::min(attempt, 6))));
    }
  }
}

class DBTableBase {
public:
  DBTableBase(const std::string table) : mTableName(table) {

  }

  const std::string getName() const {
    return mTableName;
  }

  const std::string getColumn(unsigned int index) const {
    if (index < mColumns.size()) {
      return mColumns[index];
    }
    LOG_ERROR(mTableName << ": no column at index " << index);
    return "";
  }

  strvec_size_type getNoColumns() const {
    return mColumns.size();
  }

 const char** getColumns() {
    const char** columns = new const char*[getNoColumns()];
    for (strvec_size_type i = 0; i < getNoColumns(); i++) {
      std::string colStr = getColumn(i);
      char* col = new char[colStr.size() + 1];
      strcpy(col, colStr.c_str());
      columns[i] = col;
    }
    return columns;
  }
  
private:
  const std::string mTableName;
  StrVec mColumns;
  boost::unordered_map<std::string, std::string> mOrderedIndexByColumn;

protected:

  // Throws NdbRetryableError for an error that clears once RonDB is back, and exits on any other.
  void ndbFail(const NdbError& error) const {
    if (isRetryable(error)) {
      throw NdbRetryableError(getName(), error);
    }
    LOG_NDB_API_FATAL(getName(), error);
  }

  /*
   * Make sure to add the primary key columns first
   */
  void addColumn(std::string column) {
    mColumns.push_back(column);
  }

  const NdbDictionary::Dictionary* getDatabase(Ndb* connection) {
    const NdbDictionary::Dictionary* database = connection->getDictionary();
    if (!database) ndbFail(connection->getNdbError());
    return database;
  }

  const NdbDictionary::Table* getTable(const NdbDictionary::Dictionary* database) {
    return getTable(database, getName());
  }

  const NdbDictionary::Table* getTable(const NdbDictionary::Dictionary*
  database, std::string name) {
    const NdbDictionary::Table* table = database->getTable(name.c_str());
    if (!table) ndbFail(database->getNdbError());
    return table;
  }

  const NdbDictionary::Index* getIndex(const NdbDictionary::Dictionary* database, const std::string& index_name) {
    return getIndex(database, index_name, getName());
  }
  const NdbDictionary::Index* getIndex(const NdbDictionary::Dictionary* database, const std::string& index_name,
          const std::string& table_name) {
    const NdbDictionary::Index* index = database->getIndex(index_name.c_str(), table_name.c_str());
    if (!index) {
      LOG_ERROR(getName() << " get index:" << index_name << " error");
      ndbFail(database->getNdbError());
    }
    return index;
  }

  NdbOperation* getNdbOperation(NdbTransaction* transaction, const NdbDictionary::Table* table) {
    NdbOperation* op = transaction->getNdbOperation(table);
    if (!op) ndbFail(transaction->getNdbError());
    return op;
  }

  NdbScanOperation* getNdbScanOperation(NdbTransaction* transaction, const NdbDictionary::Table* table) {
    NdbScanOperation* op = transaction->getNdbScanOperation(table);
    if (!op) ndbFail(transaction->getNdbError());
    return op;
  }

  NdbRecAttr* getNdbOperationValue(NdbOperation* op, const std::string& column_name) {
    NdbRecAttr* col = op->getValue(column_name.c_str());
    if (!col) ndbFail(op->getNdbError());
    return col;
  }

  NdbRecAttr* getNdbOperationValue(NdbOperation* op, const NdbDictionary::Column* column) {
    NdbRecAttr* col = op->getValue(column);
    if (!col) ndbFail(op->getNdbError());
    return col;
  }

  bool hasIndex(Ndb* connection, const std::string& index_name) {
    return getDatabase(connection)->getIndex(index_name.c_str(), getName().c_str()) != nullptr;
  }

  /*
   * The narrowest ordered index whose first column is the given column; exits
   * when the table has none. Use it where index names differ between schema
   * versions of the same table, as in the Hive metastore before and after the
   * upgrade to Hive 4.
   */
  std::string getOrderedIndexOn(Ndb* connection, const std::string& column) {
    auto cached = mOrderedIndexByColumn.find(column);
    if (cached != mOrderedIndexByColumn.end()) {
      return cached->second;
    }
    const NdbDictionary::Dictionary* database = getDatabase(connection);
    NdbDictionary::Dictionary::List list;
    if (database->listIndexes(list, getName().c_str()) != 0) {
      ndbFail(database->getNdbError());
    }
    std::string best;
    unsigned bestNoOfColumns = 0;
    for (unsigned i = 0; i < list.count; i++) {
      if (list.elements[i].type != NdbDictionary::Object::OrderedIndex) {
        continue;
      }
      const NdbDictionary::Index* index = database->getIndex(list.elements[i].name, getName().c_str());
      if (index == nullptr || column != index->getColumn(0)->getName()) {
        continue;
      }
      if (best.empty() || index->getNoOfColumns() < bestNoOfColumns) {
        best = list.elements[i].name;
        bestNoOfColumns = index->getNoOfColumns();
      }
    }
    if (best.empty()) {
      LOG_FATAL(getName() << " has no ordered index that starts with column " << column);
    }
    LOG_INFO(getName() << " uses index " << best << " for lookups on " << column);
    mOrderedIndexByColumn[column] = best;
    return best;
  }

  NdbIndexOperation* getNdbIndexOperation(NdbTransaction* transaction, const NdbDictionary::Index* index) {
    NdbIndexOperation* op = transaction->getNdbIndexOperation(index);
    if (!op) ndbFail(transaction->getNdbError());
    return op;
  }

  NdbIndexScanOperation* getNdbIndexScanOperation(NdbTransaction* transaction, const NdbDictionary::Index* index) {
    NdbIndexScanOperation* op = transaction->getNdbIndexScanOperation(index);
    if (!op) ndbFail(transaction->getNdbError());
    return op;
  }

  NdbTransaction* startNdbTransaction(Ndb* connection) {
    NdbTransaction* ts = connection->startTransaction();
    if (!ts) ndbFail(connection->getNdbError());
    return ts;
  }

  NdbTransaction* startNdbTransaction(Ndb* connection, const NdbDictionary::Table* table, const Ndb::Key_part_ptr* keyData) {
    NdbTransaction* ts = connection->startTransaction(table, keyData);
    if (!ts) ndbFail(connection->getNdbError());
    return ts;
  }

  void executeTransaction(NdbTransaction* transaction, NdbTransaction::ExecType exec_type) {
    if (transaction->execute(exec_type) == -1) {
      const NdbError& error = transaction->getNdbError();
      if(error.classification == NdbError::NoDataFound && error.code == 626){
        throw NdbTupleDidNotExist();
      }else{
        ndbFail(transaction->getNdbError());
      }
    }
  }

  std::string get_ndb_varchar(std::string str, NdbDictionary::Column::ArrayType array_type) {
    std::stringstream data;
    int len = str.length();

    switch (array_type) {
      case NdbDictionary::Column::ArrayTypeFixed:
        /*
         No prefix length is stored in aRef. Data starts from aRef's first byte
         data might be padded with blank or null bytes to fill the whole column
         */
        data << str;
        break;
      case NdbDictionary::Column::ArrayTypeShortVar:
        /*
         First byte of aRef has the length of data stored
         Data starts from second byte of aRef
         */
        data << ((char) len) << str;
        break;
      case NdbDictionary::Column::ArrayTypeMediumVar:
        /*
         First two bytes of aRef has the length of data stored
         Data starts from third byte of aRef
         */
        int m = len / 256;
        int l = len % 256;
        data << ((char) l) << ((char) m) << str;
        break;
    }
    return data.str();
  }

  /*
   * Based on The example file ndbapi_array_simple.cpp found in 
   * the MySQL Cluster source distribution's storage/ndb/ndbapi-examples directory
   */

  /* extracts the length and the start byte of the data stored */
  int get_byte_array(const NdbRecAttr* attr,
          const char*& first_byte,
          size_t& bytes) {
    const NdbDictionary::Column::ArrayType array_type =
            attr->getColumn()->getArrayType();
    const size_t attr_bytes = attr->get_size_in_bytes();
    const char* aRef = attr->aRef();

    switch (array_type) {
      case NdbDictionary::Column::ArrayTypeFixed:
        /*
         No prefix length is stored in aRef. Data starts from aRef's first byte
         data might be padded with blank or null bytes to fill the whole column
         */
        first_byte = aRef;
        bytes = attr_bytes;
        return 0;
      case NdbDictionary::Column::ArrayTypeShortVar:
        /*
         First byte of aRef has the length of data stored
         Data starts from second byte of aRef
         */
        first_byte = aRef + 1;
        bytes = (size_t) ((unsigned char) aRef[0]);
        return 0;
      case NdbDictionary::Column::ArrayTypeMediumVar:
        /*
         First two bytes of aRef has the length of data stored
         Data starts from third byte of aRef
         */
        first_byte = aRef + 2;
        bytes = (size_t) ((unsigned char) aRef[1]) * 256 + (size_t) ((unsigned char) aRef[0]);
        return 0;
      default:
        first_byte = NULL;
        bytes = 0;
        return -1;
    }
  }

  std::string latin1_to_utf8(std::string &str) {
    std::string strOut;
    for (std::string::iterator it = str.begin(); it != str.end(); ++it) {
      uint8_t ch = *it;
      if (ch < 0x80) {
        strOut.push_back(ch);
      } else {
        strOut.push_back(0xc0 | ch >> 6);
        strOut.push_back(0x80 | (ch & 0x3f));
      }
    }
    return strOut;
  }

  // Inverse of latin1_to_utf8, for strings read with get_string and used again as keys.
  std::string utf8_to_latin1(const std::string &str) {
    std::string strOut;
    for (size_t i = 0; i < str.size(); i++) {
      uint8_t ch = str[i];
      if (ch < 0x80) {
        strOut.push_back(ch);
      } else if ((ch & 0xe0) == 0xc0 && i + 1 < str.size()) {
        unsigned codePoint = ((ch & 0x1f) << 6) | (static_cast<uint8_t>(str[i + 1]) & 0x3f);
        strOut.push_back(codePoint <= 0xff ? static_cast<char>(codePoint) : '?');
        i++;
      } else {
        // Beyond Latin-1, which no latin1 column can hold: skip the continuation bytes.
        while (i + 1 < str.size() && (static_cast<uint8_t>(str[i + 1]) & 0xc0) == 0x80) {
          i++;
        }
        strOut.push_back('?');
      }
    }
    return strOut;
  }

  /*
   Extracts the string from given NdbRecAttr
   Uses get_byte_array internally
   */
  std::string get_string(const NdbRecAttr* attr) {
    if (attr->isNULL() != 0) {
      return "";
    }
    size_t attr_bytes;
    const char* data_start_ptr = NULL;

    /* get stored length and data using get_byte_array */
    if (get_byte_array(attr, data_start_ptr, attr_bytes) == 0) {
      /* we have length of the string and start location */
      std::string str = std::string(data_start_ptr, attr_bytes);
      if (attr->getType() == NdbDictionary::Column::Char) {
        /* Fixed Char : remove blank spaces at the end */
        size_t endpos = str.find_last_not_of(" ");
        if (std::string::npos != endpos) {
          str = str.substr(0, endpos + 1);
        }
      }
      switch (attr->getType()) {
        // Binary columns (xattr values) already hold the client's UTF-8 bytes.
        case NdbDictionary::Column::Binary:
        case NdbDictionary::Column::Varbinary:
        case NdbDictionary::Column::Longvarbinary:
          return str;
        default:
          return latin1_to_utf8(str);
      }
    }
    return "";
  }
};



#endif /* DBTABLEBASE_H */

