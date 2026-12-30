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

#ifndef SEARCHINDEX_H
#define SEARCHINDEX_H

#include "http/HttpClient.h"
#include <rapidjson/document.h>
#include <rapidjson/pointer.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>
#include <algorithm>
#include <initializer_list>
#include <random>

/*
 * The search index as a whole. The _meta of its mapping records the HopsFS file system it was
 * built from, the version of the documents in it, and the index's own UUID: another instance of
 * ePipe may have made the index anew since, and a mark that comes late must not count for that
 * one. Every call waits for OpenSearch while it is
 * unreachable or does not let ePipe's user in, as before it has loaded that account, and exits on
 * any other answer than the ones it expects.
 */
class SearchIndex {
public:
  SearchIndex(const HttpClientConfig& config, const std::string& index)
  : mClient(config), mIndex(index) {
  }

  const std::string& getName() const {
    return mIndex;
  }

  // The block pool id of the HopsFS the index was built from; none for a missing or unmarked index.
  boost::optional<std::string> getBuiltFrom() {
    rapidjson::Document meta = getMeta();
    if (meta.IsObject() && meta.HasMember(META_KEY) && meta[META_KEY].IsObject()
        && meta[META_KEY].HasMember(BLOCK_POOL) && meta[META_KEY][BLOCK_POOL].IsString()) {
      return std::string(meta[META_KEY][BLOCK_POOL].GetString());
    }
    return boost::none;
  }

  // False for a missing or unmarked index, for one with the mark of another index, and for one written by an ePipe
  // whose documents differ.
  bool holdsCurrentDocuments() {
    std::string uuid;
    rapidjson::Document meta = getMeta(&uuid);
    return meta.IsObject() && meta.HasMember(META_KEY) && meta[META_KEY].IsObject()
        && meta[META_KEY].HasMember(DOCUMENTS) && meta[META_KEY][DOCUMENTS].IsInt()
        && meta[META_KEY][DOCUMENTS].GetInt() == DOCUMENTS_VERSION
        && meta[META_KEY].HasMember(INDEX_UUID) && meta[META_KEY][INDEX_UUID] == uuid.c_str();
  }

  // Deletes the index and creates it again from its template, empty and marked as being rebuilt.
  void recreate() {
    send(http::verb::delete_, "/" + mIndex, "", {200, 404});
    create();
    std::random_device random;
    mRebuild = std::to_string(random()) + "-" + std::to_string(random());
    rapidjson::Document meta = getMeta(&mRebuiltUuid);
    rapidjson::Value epipe(rapidjson::kObjectType);
    epipe.AddMember(rapidjson::StringRef(REBUILD), rapidjson::Value(mRebuild.c_str(), meta.GetAllocator()),
                    meta.GetAllocator());
    mark(meta, epipe);
  }

  // Marks the index as built from the block pool. False, and nothing marked, when it is not the one recreate() made:
  // deleted meanwhile, it was created again by the next document written.
  bool finishRebuild(const std::string& blockPoolId) {
    rapidjson::Document meta = getMeta();
    if (!meta.IsObject() || !meta.HasMember(META_KEY) || !meta[META_KEY].IsObject()
        || !meta[META_KEY].HasMember(REBUILD) || meta[META_KEY][REBUILD] != mRebuild.c_str()) {
      return false;
    }
    rapidjson::Document::AllocatorType& allocator = meta.GetAllocator();
    rapidjson::Value epipe(rapidjson::kObjectType);
    epipe.AddMember(rapidjson::StringRef(BLOCK_POOL), rapidjson::Value(blockPoolId.c_str(), allocator), allocator);
    epipe.AddMember(rapidjson::StringRef(DOCUMENTS), DOCUMENTS_VERSION, allocator);
    epipe.AddMember(rapidjson::StringRef(INDEX_UUID), rapidjson::Value(mRebuiltUuid.c_str(), allocator), allocator);
    mark(meta, epipe);
    return true;
  }

private:
  static constexpr const char* META_KEY = "epipe";
  static constexpr const char* BLOCK_POOL = "hopsfs_block_pool";
  static constexpr const char* DOCUMENTS = "documents";
  static constexpr const char* REBUILD = "rebuild";
  static constexpr const char* INDEX_UUID = "index_uuid";
  // Raised when the documents gain or change a field, so that an index built before is rebuilt.
  // 2: modification_time, extension, is_dir and name.sort. 3: top_dir. 4: tags.
  // 5: dataset_id is the inode id in a dataset's document too, and xattr holds user xattrs only. 6: hidden.
  static constexpr int DOCUMENTS_VERSION = 6;
  // Sent when ePipe creates the index. The projects index template of the olk chart says the same, but ePipe can
  // start before an install creates it or an upgrade replaces it.
  static constexpr const char* CREATE_BODY = R"({
    "settings": {"analysis": {"normalizer": {"epipe_lowercase": {"type": "custom", "filter": ["lowercase"]}}}},
    "mappings": {"dynamic": "strict", "properties": {
      "doc_type": {"type": "keyword"},
      "project_id": {"type": "integer"},
      "dataset_id": {"type": "long"},
      "public_ds": {"type": "boolean"},
      "description": {"type": "text"},
      "parent_id": {"type": "long"},
      "partition_id": {"type": "long"},
      "user": {"type": "keyword"},
      "group": {"type": "keyword"},
      "operation": {"type": "short"},
      "size": {"type": "long"},
      "timestamp": {"type": "long"},
      "xattr": {"type": "nested", "dynamic": true},
      "name": {"type": "text", "fields": {"sort": {"type": "keyword", "normalizer": "epipe_lowercase", "ignore_above": 1024}}},
      "modification_time": {"type": "date", "format": "epoch_millis"},
      "extension": {"type": "keyword"},
      "is_dir": {"type": "boolean"},
      "top_dir": {"type": "keyword"},
      "hidden": {"type": "boolean"},
      "tags": {"type": "nested", "properties": {
        "schema": {"type": "keyword"},
        "schema_id": {"type": "integer"},
        "value": {"type": "text", "fields": {"keyword": {"type": "keyword", "ignore_above": 256}}}
      }}
    }}
  })";

  HttpClient mClient;
  const std::string mIndex;
  std::string mRebuild;
  std::string mRebuiltUuid;

  // Replaces what ePipe keeps in the index's _meta and leaves the rest of it.
  void mark(rapidjson::Document& meta, rapidjson::Value& epipe) {
    if (!meta.IsObject()) {
      meta.SetObject();
    }
    meta.RemoveMember(META_KEY);
    meta.AddMember(rapidjson::StringRef(META_KEY), epipe, meta.GetAllocator());
    rapidjson::Document mapping(rapidjson::kObjectType);
    mapping.AddMember("_meta", rapidjson::Value(meta, mapping.GetAllocator()), mapping.GetAllocator());
    send(http::verb::put, "/" + mIndex + "/_mapping", toJson(mapping), {200});
  }

  // The _meta of the index's mapping, and the index's UUID: null when the index is missing, an object otherwise.
  rapidjson::Document getMeta(std::string* uuid = nullptr) {
    rapidjson::Document meta;
    HttpResponse response = send(http::verb::get, "/" + mIndex, "", {200, 404});
    if (response.mCode == 404) {
      return meta;
    }
    rapidjson::Document indices;
    indices.Parse(response.mResponse.c_str());
    meta.SetObject();
    // Keyed by the index's name, or by the name of the index behind an alias.
    const rapidjson::Value* found = indices.HasParseError() || !indices.IsObject() || indices.MemberCount() == 0
        ? nullptr : rapidjson::Pointer("/settings/index/uuid").Get(indices.MemberBegin()->value);
    if (found == nullptr || !found->IsString()) {
      LOG_FATAL("OpenSearch answered GET /" << mIndex << " with " << response.mResponse);
    }
    if (uuid != nullptr) {
      *uuid = found->GetString();
    }
    const rapidjson::Value& index = indices.MemberBegin()->value;
    if (index.HasMember("mappings") && index["mappings"].HasMember("_meta") && index["mappings"]["_meta"].IsObject()) {
      meta.CopyFrom(index["mappings"]["_meta"], meta.GetAllocator());
    }
    return meta;
  }

  void create() {
    HttpResponse response = send(http::verb::put, "/" + mIndex, CREATE_BODY, {200, 400});
    if (response.mCode == 400 && response.mResponse.find("resource_already_exists_exception") == std::string::npos) {
      LOG_FATAL("OpenSearch refused to create " << mIndex << ": " << response.mResponse);
    }
  }

  HttpResponse send(http::verb verb, const std::string& target, const std::string& body,
      std::initializer_list<unsigned int> expected) {
    for (int attempt = 1;; attempt++) {
      HttpResponse response = mClient.send(verb, target, body);
      // A 404 that does not name the index is not OpenSearch's, and says nothing about the index.
      const bool notFromOpenSearch = response.mCode == 404
          && response.mResponse.find("index_not_found_exception") == std::string::npos;
      if (response.mSuccess && !notFromOpenSearch
          && std::find(expected.begin(), expected.end(), response.mCode) != expected.end()) {
        return response;
      }
      if (response.mSuccess && !notFromOpenSearch && response.mCode < 500 && response.mCode != 429
          && response.mCode != 401 && response.mCode != 403) {
        LOG_FATAL("OpenSearch answered " << verb << " " << target << " with " << response.mCode << ": "
                  << response.mResponse);
      }
      if (attempt == 1 || attempt % 20 == 0) {
        LOG_WARN(verb << " " << target << " waits for OpenSearch, attempt " << attempt << ": "
                 << (response.mSuccess ? std::to_string(response.mCode) + " " + response.mResponse : "unreachable"));
      }
      boost::this_thread::sleep(boost::posix_time::milliseconds(std::min(5000, 100 << std::min(attempt, 6))));
    }
  }

  static std::string toJson(const rapidjson::Value& value) {
    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    value.Accept(writer);
    return buffer.GetString();
  }
};

#endif /* SEARCHINDEX_H */
