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

#ifndef EVENTLOGTAILER_H
#define EVENTLOGTAILER_H

#include "ConcurrentQueue.h"
#include "TableTailer.h"
#include "tables/EventLogTable.h"

typedef boost::shared_ptr<std::vector<EventRow>> EventBatch;

// Reads the log of file events, and gives the rows of a file in the order of its changes.
class EventLogTailer : public TableTailer<EventRow> {
public:
  EventLogTailer(Ndb* ndb, int pollMaxTimeToWait, Barrier barrier, CatchUpConf catchUp);

  EventBatch consume();

private:
  void handleEvent(NdbDictionary::Event::TableEvent type, EventRow pre, EventRow row) override;
  void barrierChanged() override;

  Admission* const mAdmission;
  EventBatch mCurrent;
  ConcurrentQueue<EventBatch> mBatches;
};

#endif /* EVENTLOGTAILER_H */
