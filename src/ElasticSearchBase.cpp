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

#include "ElasticSearchBase.h"
#include "Admission.h"

std::atomic<bool> ElasticSearchBase::sRebuilding(false);
std::atomic<int> ElasticSearchBase::sLogsNotFollowed(1);
std::atomic<Uint64> ElasticSearchBase::sMissedEvents(0);
std::atomic<Uint64> ElasticSearchBase::sRejectedDocuments(0);

ElasticSearchBase::ElasticSearchBase(const HttpClientConfig
elastic_client_config, int time_to_wait_before_inserting, int bulk_size, int lanes,
const bool statsEnabled, MovingCountersSet* const
metricsCounters) : TimedRestBatcher(elastic_client_config,
    time_to_wait_before_inserting, bulk_size, lanes), mStats
    (statsEnabled), mCounters(metricsCounters), DEFAULT_TYPE("_doc") {
}

std::string ElasticSearchBase::getElasticSearchBulkUrl(std::string index) {
  std::string str = "/" + index + "/" + DEFAULT_TYPE + "/_bulk";
  return str;
}

std::string ElasticSearchBase::getElasticSearchBulkUrl() {
  std::string str = "/_bulk";
  return str;
}

static std::string text(const rapidjson::Value& object, const char* member) {
  return object.IsObject() && object.HasMember(member) && object[member].IsString() ? object[member].GetString() : "";
}

BulkResult ElasticSearchBase::parseResponse(unsigned int code, const std::string& response) {
  LOG_DEBUG("ES Response: \n" << response);
  const std::string shown = std::to_string(code) + " " + response.substr(0, 1000);
  rapidjson::Document d;
  // A 400 without OpenSearch's own error comes from something in between, which would refuse any request.
  if (code == 413 || (code == 400 && !d.Parse(response.c_str()).HasParseError() && d.IsObject() && d.HasMember("error")
      && !text(d["error"], "type").empty())) {
    return {BulkResult::REFUSED, shown, {}};
  }
  // Anything else than the answer to a bulk request comes from a server that is not ready, or from a proxy.
  if (code != 200 || d.Parse(response.c_str()).HasParseError() || !d.IsObject() || !d.HasMember("errors")
      || !d["errors"].IsBool()) {
    return {BulkResult::RETRY, shown, {}};
  }
  BulkResult result{BulkResult::DONE, "", {}};
  if (!d["errors"].GetBool()) {
    return result;
  }
  if (!d.HasMember("items") || !d["items"].IsArray()) {
    return {BulkResult::RETRY, shown, {}};
  }
  for (const rapidjson::Value& item : d["items"].GetArray()) {
    if (!item.IsObject() || item.MemberCount() != 1) {
      continue;
    }
    const rapidjson::Value& action = item.MemberBegin()->value;
    if (!action.IsObject() || !action.HasMember("error")) {
      continue;
    }
    const rapidjson::Value& error = action["error"];
    int status = action.HasMember("status") && action["status"].IsInt() ? action["status"].GetInt() : 500;
    std::string type = text(error, "type");
    std::string message = "document " + text(action, "_id") + ": " + std::to_string(status) + " " + type + ": "
        + text(error, "reason");
    if (type == "strict_dynamic_mapping_exception") {
      // Every document would be lost, not this one.
      LOG_FATAL("The index lacks a field ePipe writes, delete it for ePipe to rebuild it: " << message);
    }
    // A closed index refuses every document until it is opened again, as while a snapshot is restored.
    if ((status == 400 && type != "index_closed_exception") || (status == 404 && type != "index_not_found_exception")) {
      result.mRejected.push_back(message);
    } else {
      result.mOutcome = BulkResult::RETRY;
      result.mError = message;
    }
  }
  return result;
}

ElasticSearchBase::~ElasticSearchBase() {

}

std::string ElasticSearchBase::getMetrics(){
  ptime failedSince;
  bool failing = elasticFailing(failedSince);
  std::stringstream out;
  for (auto log : {std::make_pair(LogType::FSLOG, "hdfs_metadata_log"), std::make_pair(LogType::HOPSWORKSLOG, "ops_log")}) {
    Admission* admission = Admission::of(log.first);
    if (admission != nullptr) {
      out << "epipe_fs_pending_log_rows{log=\"" << log.second << "\"} " << admission->admitted() << std::endl;
    }
  }
  out << "epipe_fs_rejected_documents_total " << sRejectedDocuments << std::endl;
  out << "epipe_fs_rebuilding " << (sRebuilding ? 1 : 0) << std::endl;
  out << "epipe_fs_following_logs " << (sLogsNotFollowed == 0 ? 1 : 0) << std::endl;
  out << "epipe_fs_missed_events_total " << sMissedEvents << std::endl;
  boost::lock_guard<boost::mutex> guard(mCountersLock);
  out << mCounters->getMetrics(mCurrentQueueSize, failing, failedSince);
  return out.str();
}