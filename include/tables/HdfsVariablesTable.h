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

#ifndef HDFSVARIABLESTABLE_H
#define HDFSVARIABLESTABLE_H

#include "DBTable.h"

struct HdfsVariableRow {
  int mId = -1;
  std::string mValue;
};

class HdfsVariablesTable : public DBTable<HdfsVariableRow> {
public:

  HdfsVariablesTable() : DBTable("hdfs_variables") {
    addColumn("id");
    addColumn("value");
  }

  HdfsVariableRow getRow(NdbRecAttr* values[]) {
    HdfsVariableRow row;
    row.mId = values[0]->int32_value();
    row.mValue = get_string(values[1]);
    return row;
  }

  /*
   * The id of the block pool HopsFS created when it was formatted, which stays with its metadata
   * through upgrades and backups and changes only with a new file system. None while RonDB holds
   * no formatted HopsFS.
   */
  boost::optional<std::string> getBlockPoolId(Ndb* connection) {
    NdbDictionary::Dictionary* database = connection->getDictionary();
    // A definition cached from before an initial restart would hide that the table is gone.
    database->invalidateTable(getName().c_str());
    if (database->getTable(getName().c_str()) == nullptr) {
      if (database->getNdbError().classification == NdbError::SchemaError) {
        return boost::none;
      }
      ndbFail(database->getNdbError());
    }
    HdfsVariableRow row = doRead(connection, STORAGE_INFO);
    if (row.mId != STORAGE_INFO) {
      return boost::none;
    }
    return parseBlockPoolId(row.mValue);
  }

private:
  // Variable.Finder.StorageInfo in hops-metadata-dal.
  static constexpr int STORAGE_INFO = 4;

  /*
   * HopsFS writes the storage info as an ArrayVariable: layout version, namespace id, cluster id,
   * creation time, block pool id and node type, each a type byte and its value. Integers and longs
   * are big-endian; a string is a length byte and its bytes.
   */
  std::string parseBlockPoolId(const std::string& value) {
    size_t pos = 0;
    for (int element = 0; pos < value.size(); element++) {
      int type = static_cast<unsigned char>(value[pos++]);
      size_t length;
      switch (type) {
        case 20: // GenericInteger
          length = 4;
          break;
        case 21: // GenericLong
        case 31: // GenericDouble
          length = 8;
          break;
        case 22: // GenericString
        case 23: // GenericByteArray
          if (pos >= value.size()) {
            length = value.size();
            break;
          }
          length = static_cast<unsigned char>(value[pos++]);
          break;
        default:
          length = value.size();
      }
      if (pos + length > value.size()) {
        break;
      }
      if (element == 4 && type == 22) {
        return value.substr(pos, length);
      }
      pos += length;
    }
    LOG_FATAL(getName() << ": HopsFS storage info in a format ePipe does not know, so it cannot tell "
              "which file system RonDB holds");
    return "";
  }
};

#endif /* HDFSVARIABLESTABLE_H */
