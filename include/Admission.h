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

#ifndef ADMISSION_H
#define ADMISSION_H

#include "tables/DBWatchTable.h"

// The log rows of one log table that ePipe holds: a row is admitted when it enters the pipeline
// and released once its log row is deleted. Admission is bounded, so memory is too; a row that
// finds no room stays in its log table until a catch-up reads it from there.
class Admission {
public:
  explicit Admission(size_t capacity) : mCapacity(capacity) {
  }

  // Admits all of keys or none. A key already admitted takes no more room.
  bool tryAdmit(const std::vector<std::string>& keys) {
    boost::lock_guard<boost::mutex> guard(mLock);
    size_t fresh = 0;
    for (const std::string& key : keys) {
      if (mAdmitted.find(key) == mAdmitted.end()) {
        fresh++;
      }
    }
    if (mAdmitted.size() + fresh > mCapacity) {
      return false;
    }
    mAdmitted.insert(keys.begin(), keys.end());
    return true;
  }

  bool isAdmitted(const std::string& key) {
    boost::lock_guard<boost::mutex> guard(mLock);
    return mAdmitted.find(key) != mAdmitted.end();
  }

  void release(const std::string& key) {
    boost::lock_guard<boost::mutex> guard(mLock);
    mAdmitted.erase(key);
  }

  size_t room() {
    boost::lock_guard<boost::mutex> guard(mLock);
    return mAdmitted.size() >= mCapacity ? 0 : mCapacity - mAdmitted.size();
  }

  size_t admitted() {
    boost::lock_guard<boost::mutex> guard(mLock);
    return mAdmitted.size();
  }

  size_t capacity() const {
    return mCapacity;
  }

  // The admission of the log a handler's row belongs to; null when none is registered.
  static Admission* of(LogType type) {
    auto it = registry().find(type);
    return it == registry().end() ? nullptr : it->second;
  }

  // Registered before any tailer starts, and never removed.
  static void registerFor(LogType type, Admission* admission) {
    registry()[type] = admission;
  }

  // Gives back the room of a handler's row once its log row is deleted.
  static void released(const LogHandler* handler) {
    Admission* admission = of(handler->getType());
    if (admission != nullptr) {
      admission->release(handler->getPKStr());
    }
  }

private:
  const size_t mCapacity;
  boost::mutex mLock;
  boost::unordered_set<std::string> mAdmitted;

  static boost::unordered_map<int, Admission*>& registry() {
    static boost::unordered_map<int, Admission*> admissions;
    return admissions;
  }
};

#endif /* ADMISSION_H */
