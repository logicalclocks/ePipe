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

#include "ClusterConnectionBase.h"

// Defined by librondbclient; RonDB's mysqld sets it too (storage/ndb/plugin/ha_ndbcluster_connection.cc).
extern int global_flag_skip_waiting_for_clean_cache;

ClusterConnectionBase::ClusterConnectionBase(const char* connection_string,
        const char* database_name, const char* meta_database_name)
: mDatabaseName(database_name), mMetaDatabaseName(meta_database_name) {
  mClusterConnection = connect_to_cluster(connection_string);
}

Ndb* ClusterConnectionBase::create_ndb_connection(const char* database) {
  Ndb* ndb = new Ndb(mClusterConnection, database);
  if (ndb->init() == -1) {
    LOG_NDB_API_FATAL(database, ndb->getNdbError());
  }

  return ndb;
}

Ndb* ClusterConnectionBase::create_event_ndb_connection(const char* database, int eventBufferMaxMB) {
  Ndb* ndb = create_ndb_connection(database);
  ndb->set_eventbuf_max_alloc(static_cast<Uint64>(eventBufferMaxMB) * 1024 * 1024);
  return ndb;
}

bool ClusterConnectionBase::isConnected() const {
  return mClusterConnection->get_no_ready() > 0;
}

Ndb_cluster_connection* ClusterConnectionBase::connect_to_cluster(const char *connection_string) {
  Ndb_cluster_connection* c;

  if (ndb_init()){
    LOG_FATAL("Failed to intialize NDB.\n\n");
  }

  // After every data node is lost, librondbclient reconnects only once no Ndb object holds a cached
  // table definition, and ePipe's idle readers and lanes hold theirs for good. Table definitions
  // survive a system restart. An initial restart creates the tables anew: the tailers see their
  // events gone and exit, and an operation on a stale definition fails with a schema error.
  global_flag_skip_waiting_for_clean_cache = 1;
  c = new Ndb_cluster_connection(connection_string);

  c->set_name("ePipe");
  
  // Waits for RonDB however long it takes to come up, or to have a free API node slot: ePipe has
  // nothing to do without it. 1 is an error that may pass.
  int connected;
  while ((connected = c->connect(5, DELAY_BETWEEN_RETRIES, VERBOSE)) == 1) {
    LOG_WARN("Waiting to connect to RonDB: " << c->get_latest_error_msg());
  }
  if (connected != 0) {
    LOG_FATAL("Unable to connect to RonDB: " << c->get_latest_error_msg());
  }

  while (c->wait_until_ready(WAIT_UNTIL_READY, WAIT_UNTIL_READY) < 0) {
    LOG_WARN("Waiting for a RonDB data node to be ready");
  }
  
  LOG_INFO("Succefully connected to NDB cluster with NodeId " << c->node_id());

  return c;
}

ClusterConnectionBase::~ClusterConnectionBase() {
  delete mClusterConnection;
}
