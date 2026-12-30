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

private:
  const std::string mTableName;
  StrVec mColumns;

protected:
  // Closes the transaction at the end of its scope, and so aborts one that is not committed.
  struct Transaction {
    explicit Transaction(NdbTransaction* transaction) : mTransaction(transaction) {
    }
    ~Transaction() {
      mTransaction->close();
    }
    Transaction(const Transaction&) = delete;
    Transaction& operator=(const Transaction&) = delete;
    NdbTransaction* const mTransaction;
  };

  // Throws NdbRetryableError for an error that clears once RonDB is back, and exits on any other.
  void ndbFail(const NdbError& error) const {
    if (isRetryable(error)) {
      throw NdbRetryableError(getName(), error);
    }
    if (error.classification == NdbError::SchemaError) {
      LOG_FATAL(getName() << " - got error code: " << error.code << ", msg: " << error.message << ". The table "
                "changed under ePipe, as in an initial restart of RonDB; ePipe exits, and checks its index "
                "against RonDB when it starts again.");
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
    const NdbDictionary::Dictionary* database = getDatabase(connection);
    if (database->getIndex(index_name.c_str(), getName().c_str()) != nullptr) {
      return true;
    }
    if (isRetryable(database->getNdbError())) {
      ndbFail(database->getNdbError());
    }
    return false;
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

  // Whether a committed read found its row. Such a read can fail while its transaction succeeds, and its values are
  // undefined then.
  bool found(const NdbOperation* read) {
    const NdbError& error = read->getNdbError();
    if (error.code != 0 && error.code != 626) {
      ndbFail(error);
    }
    return error.code == 0;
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

  // The character of a byte in 0x80 to 0x9f: RonDB's latin1 is Windows-1252, with a control character for each of the
  // five bytes that one leaves undefined.
  static unsigned latin1High(uint8_t ch) {
    static const uint16_t characters[32] = {
      0x20ac, 0x0081, 0x201a, 0x0192, 0x201e, 0x2026, 0x2020, 0x2021, 0x02c6, 0x2030, 0x0160, 0x2039, 0x0152, 0x008d,
      0x017d, 0x008f, 0x0090, 0x2018, 0x2019, 0x201c, 0x201d, 0x2022, 0x2013, 0x2014, 0x02dc, 0x2122, 0x0161, 0x203a,
      0x0153, 0x009d, 0x017e, 0x0178};
    return characters[ch - 0x80];
  }

  std::string latin1_to_utf8(const std::string &str) {
    std::string strOut;
    for (uint8_t ch : str) {
      unsigned codePoint = ch >= 0x80 && ch <= 0x9f ? latin1High(ch) : ch;
      if (codePoint < 0x80) {
        strOut.push_back(codePoint);
      } else if (codePoint < 0x800) {
        strOut.push_back(0xc0 | codePoint >> 6);
        strOut.push_back(0x80 | (codePoint & 0x3f));
      } else {
        strOut.push_back(0xe0 | codePoint >> 12);
        strOut.push_back(0x80 | (codePoint >> 6 & 0x3f));
        strOut.push_back(0x80 | (codePoint & 0x3f));
      }
    }
    return strOut;
  }

  // Inverse of latin1_to_utf8, for strings read with get_string and used again as keys.
  std::string utf8_to_latin1(const std::string &str) {
    std::string strOut;
    for (size_t i = 0; i < str.size(); i++) {
      uint8_t ch = str[i];
      unsigned codePoint = ch < 0x80 ? ch : ch & (ch >= 0xf0 ? 0x07 : ch >= 0xe0 ? 0x0f : 0x1f);
      while (ch >= 0x80 && i + 1 < str.size() && (static_cast<uint8_t>(str[i + 1]) & 0xc0) == 0x80) {
        codePoint = codePoint << 6 | (static_cast<uint8_t>(str[++i]) & 0x3f);
      }
      // No latin1 column holds any other character.
      char latin1 = codePoint < 0x80 || (codePoint >= 0xa0 && codePoint <= 0xff) ? static_cast<char>(codePoint) : '?';
      for (unsigned high = 0x80; latin1 == '?' && high <= 0x9f; high++) {
        if (latin1High(high) == codePoint) {
          latin1 = static_cast<char>(high);
        }
      }
      strOut.push_back(latin1);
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

