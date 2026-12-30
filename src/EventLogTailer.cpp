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

#include "EventLogTailer.h"
#include <algorithm>

EventLogTailer::EventLogTailer(Ndb* ndb, int pollMaxTimeToWait, Barrier barrier, CatchUpConf catchUp)
: TableTailer(ndb, new EventLogTable(), pollMaxTimeToWait, barrier, catchUp), mAdmission(catchUp.mAdmission),
  mCurrent(boost::make_shared<std::vector<EventRow>>()) {
}

void EventLogTailer::handleEvent(NdbDictionary::Event::TableEvent type, EventRow pre, EventRow row) {
  // EventPublisher looks for overflows by itself: their rows come again with the same key.
  if (row.mOperation == FileOverflow) {
    mAdmission->release(EventLogTable::key(row));
    return;
  }
  mCurrent->push_back(std::move(row));
}

void EventLogTailer::barrierChanged() {
  if (mCurrent->empty()) {
    return;
  }
  // RonDB gives the changes of an epoch in no order.
  std::sort(mCurrent->begin(), mCurrent->end(), [](const EventRow& a, const EventRow& b) {
    return a.mInodeId != b.mInodeId ? a.mInodeId < b.mInodeId : a.mLogicalTime < b.mLogicalTime;
  });
  mBatches.push(mCurrent);
  mCurrent = boost::make_shared<std::vector<EventRow>>();
}

EventBatch EventLogTailer::consume() {
  EventBatch batch;
  mBatches.wait_and_pop(batch);
  return batch;
}
