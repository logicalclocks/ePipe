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

#include "EventService.h"
#include "Notifier.h"
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/program_options.hpp>
#include "Version.h"
#include <algorithm>
#include <csignal>
#include <unistd.h>

namespace po = boost::program_options;

// Nothing is lost by stopping at once: a log row is deleted only after its document is written. Handing the lease over
// spares the other instance the wait for it to run out.
static void waitForStop(const sigset_t signals) {
  int signal;
  sigwait(&signals, &signal);
  boost::thread([]() {
    boost::this_thread::sleep(boost::posix_time::seconds(10));
    _exit(EXIT_SUCCESS);
  }).detach();
  if (Lease::get() != nullptr) {
    Lease::get()->handOver();
  }
  _exit(EXIT_SUCCESS);
}

static std::string hostName() {
  char name[256] = "";
  gethostname(name, sizeof(name) - 1);
  return name;
}

int main(int argc, char** argv) {
  // Blocked in every thread but the one that waits for them. The kernel discards an unblocked signal without a handler
  // for the first process of a container.
  sigset_t signals;
  sigemptyset(&signals);
  sigaddset(&signals, SIGTERM);
  sigaddset(&signals, SIGINT);
  pthread_sigmask(SIG_BLOCK, &signals, nullptr);
  boost::thread(waitForStop, signals).detach();

  try {
    std::string connection_string;
    std::string database_name = "hops";
    std::string meta_database_name = "hopsworks";

    int poll_maxTimeToWait = 2000;
    std::string elastic_addr = "localhost:9200";
    LogSeverityLevel log_level = LogSeverityLevel::info;

    TableUnitConf mutations_tu = TableUnitConf();

    bool hopsworks = true;
    std::string elastic_index = "projects";
    int elastic_batch_size = 5000;
    int elastic_issue_time = 5000;
    int elastic_concurrency = 4;
    int max_pending_events = 100000;
    int eventbuffer_max_mb = 128;
    // In Kubernetes the pod's name.
    std::string instance = hostName();
    std::string service = "search";
    KafkaConfig kafka;
    int balance_time = LeaseTimes().mBalanceMs;

    int lru_cap = DEFAULT_MAX_CAPACITY;
    bool stats = true;

    Barrier barrier = EPOCH;

    bool reindex = false;

    std::string metricsServer = "0.0.0.0:9191";

    bool sslEnabled = false;
    std::string caPath = "";
    std::string username = "";
    std::string password = "";

    int log_rotation_size = 64 * 1024 * 1024;
    std::string log_dir = "/tmp/epipe/logs";
    int log_max_files = 10;

    po::options_description generalOptions("General");
    generalOptions.add_options()
        ("help,h", "Help screen")
        ("desc,d", "Description of the allowed configuration parameters")
        ("version,v", "ePipe version")
        ("config,c", po::value<std::string>(), "Config file");


    po::options_description fileOptions("Allowed options");
    fileOptions.add_options()
        ("connection", po::value<std::string>(&connection_string),
         "connection std::string/ ndb host")
        ("database",
         po::value<std::string>(&database_name)->default_value(database_name),
         "database name.")
        ("meta_database", po::value<std::string>(&meta_database_name)->default_value(
            meta_database_name), "database name for metadata")
        ("poll_maxTimeToWait",
         po::value<int>(&poll_maxTimeToWait)->default_value(poll_maxTimeToWait),
         "max time to wait in miliseconds while waiting for events in pollEvents")
        ("fs_mutations_tu",
         po::value<std::vector<int> >()->default_value(mutations_tu.getVector(),
                                                  mutations_tu.getString())->multitoken(),
         "WAIT_TIME BATCH_SIZE NUM_READERS")
         ("elastic_addr",
         po::value<std::string>(&elastic_addr)->default_value(elastic_addr),
         "host:port of the OpenSearch servers, comma separated")
        ("hopsworks", po::value<bool>(&hopsworks)->default_value(hopsworks),
         "enable or disable hopsworks")
        ("index", po::value<std::string>(&elastic_index)->default_value(elastic_index), "Elastic index to add the data to.")
        ("elastic_batch",
         po::value<int>(&elastic_batch_size)->default_value(elastic_batch_size),
         "Elastic batch size in bytes for bulk requests")
        ("ewait_time",
         po::value<int>(&elastic_issue_time)->default_value(elastic_issue_time),
         "time to wait in miliseconds before issuing a bulk request to Elasticsearch if the batch size wasn't reached")
        ("elastic_concurrency",
         po::value<int>(&elastic_concurrency)->default_value(elastic_concurrency),
         "bulk requests to OpenSearch in flight at once; the requests for one document stay in order")
        ("max_pending_events",
         po::value<int>(&max_pending_events)->default_value(max_pending_events),
         "log rows held in memory at most; the rest wait in their log table until there is room")
        ("eventbuffer_max_mb",
         po::value<int>(&eventbuffer_max_mb)->default_value(eventbuffer_max_mb),
         "cap in MB on each RonDB event buffer; past it events are read from the log table instead")
        ("instance", po::value<std::string>(&instance)->default_value(instance),
         "name of this instance, which no other running instance has; one instance at a time does the work and the others stand by")
        ("service", po::value<std::string>(&service)->default_value(service),
         "what this process does: search keeps the search index in OpenSearch, events publishes file events to Kafka")
        ("balance_time", po::value<int>(&balance_time)->default_value(balance_time),
         "time in milliseconds an instance works for both services before it leaves events to one that stands by")
        ("kafka_brokers", po::value<std::string>(&kafka.mBrokers),
         "host:port of the Kafka brokers, comma separated")
        ("kafka_check_hostname", po::value<bool>(&kafka.mCheckHostname)->default_value(true),
         "Whether the certificate of a Kafka broker has to name the host that ePipe connects to")
        ("kafka_ca_path", po::value<std::string>(&kafka.mCaPath),
         "PEM file with the CA certificates that verify the brokers; TLS is on when it is given")
        ("kafka_cert_path", po::value<std::string>(&kafka.mCertPath), "PEM file with ePipe's certificate for Kafka")
        ("kafka_key_path", po::value<std::string>(&kafka.mKeyPath), "PEM file with the key of that certificate")
        ("lru_cap", po::value<int>(&lru_cap)->default_value(lru_cap), "LRU Cache max capacity")
        ("stats", po::value<bool>(&stats)->default_value(stats),
         "enable or disable the metrics server")
        ("metricsServer", po::value<std::string>(&metricsServer)->default_value
            (metricsServer),"binding ip and port for the metrics server")
        ("barrier", po::value<int>()->default_value(barrier),
         "Table tailer barrier type. EPOCH=0, GCI=1")
        ("reindex", po::value<bool>(&reindex)->default_value(reindex),
         "rebuild the index from RonDB at start, unless it was built from the HopsFS that RonDB holds")
        ("ssl_enabled", po::value<bool>(&sslEnabled)->default_value(sslEnabled),
         "ssl enabled or disabled for elastic communication")
        ("ca_path", po::value<std::string>(&caPath)->default_value(caPath),
        "path to the ca cert used to verify the elastic server")
        ("username", po::value<std::string>(&username)->default_value(username),
         "username to access the elastic server")
        ("password", po::value<std::string>(&password)->default_value(password),
         "password to access the elastic server")
        ("log_level", po::value<int>()->default_value(log_level),
         "log level trace=0, debug=1, info=2, warn=3, error=4, fatal=5")
        ("log_rotation_size", po::value<int>(&log_rotation_size)->default_value(log_rotation_size),
         "log rotation size in bytes.")
        ("log_dir", po::value<std::string>(&log_dir)->default_value(log_dir),
         "log directory; empty logs to stdout.")
        ("log_max_files", po::value<int>(&log_max_files)->default_value(log_max_files),
         "max number of log files to keep.");


    po::variables_map vm;
    po::store(po::parse_command_line(argc, argv, generalOptions), vm);
    po::notify(vm);

    if (vm.count("help")) {
      std::cout << generalOptions << std::endl;
      return EXIT_SUCCESS;
    }

    if (vm.count("desc")) {
      std::cout << fileOptions << std::endl;
      return EXIT_SUCCESS;
    }

    if (vm.count("version")) {
      std::cout << "ePipe " << EPIPE_VERSION_MAJOR << "." << EPIPE_VERSION_MINOR
           << "." << EPIPE_VERSION_BUILD << std::endl;
      return EXIT_SUCCESS;
    }

    // EPIPE_<OPTION> overrides the config file, so a container can take a
    // secret such as EPIPE_PASSWORD from its environment. Other EPIPE_ names,
    // such as the ones Kubernetes sets for a Service called epipe-*, are skipped.
    po::store(po::parse_environment(fileOptions, [&fileOptions](const std::string& name) -> std::string {
      const std::string prefix = "EPIPE_";
      if (name.compare(0, prefix.size(), prefix) != 0) {
        return "";
      }
      std::string option = boost::algorithm::to_lower_copy(name.substr(prefix.size()));
      return fileOptions.find_nothrow(option, false) != nullptr ? option : "";
    }), vm);

    std::vector<std::string> unknownOptions;
    if (vm.count("config")) {
      std::ifstream ifs(vm["config"].as<std::string>().c_str());
      if (ifs) {
        // Options of earlier versions, such as hivecleaner, are left in config files on upgrade.
        po::parsed_options parsed = po::parse_config_file(ifs, fileOptions, true);
        po::store(parsed, vm);
        for (const po::option& option : parsed.options) {
          if (option.unregistered) {
            unknownOptions.push_back(option.string_key);
          }
        }
      }
    }
    po::notify(vm);


    if (vm.count("fs_mutations_tu")) {
      mutations_tu.update(vm["fs_mutations_tu"].as<std::vector<int> >());
    }

    if (vm.count("barrier")) {
      barrier = static_cast<Barrier> (vm["barrier"].as<int>());
    }

    if (vm.count("log_level")) {
      log_level = static_cast<LogSeverityLevel> (vm["log_level"].as<int>());
    }

    Logger::initLogging("epipe", log_dir, log_rotation_size, log_max_files, log_level);
    for (const std::string& option : unknownOptions) {
      LOG_WARN("Ignoring option " << option << ", which this version of ePipe does not have");
    }

    // Values the code divides by, sizes its caches and threads with, or waits for.
    const std::vector<std::pair<bool, std::string>> options = {
      {lru_cap >= 1, "lru_cap is at least 1"},
      {poll_maxTimeToWait >= 0, "poll_maxTimeToWait is not negative"},
      {barrier == EPOCH || barrier == GCI, "barrier is 0 (EPOCH) or 1 (GCI)"},
      {elastic_batch_size >= 1 && elastic_issue_time >= 1 && elastic_concurrency >= 1,
       "elastic_batch, ewait_time and elastic_concurrency are at least 1"},
      {!instance.empty() && instance.size() <= 253
           && std::all_of(instance.begin(), instance.end(), [](unsigned char c) { return c > ' ' && c < 127; }),
       "instance has 1 to 253 ASCII characters, none of them a space"},
      {service == "search" || service == "events", "service is search or events"},
      {service == "search" || !kafka.mBrokers.empty(), "events needs kafka_brokers"},
      {kafka.mCertPath.empty() == kafka.mKeyPath.empty(), "kafka_cert_path and kafka_key_path go together"},
      {balance_time >= 0, "balance_time is not negative"},
      {max_pending_events >= 1 && eventbuffer_max_mb >= 1, "max_pending_events and eventbuffer_max_mb are at least 1"},
      {mutations_tu.mWaitTime >= 0 && mutations_tu.mBatchSize >= 0 && mutations_tu.mNumReaders >= 0,
       "the three values of fs_mutations_tu are not negative"},
    };
    for (const std::pair<bool, std::string>& option : options) {
      if (!option.first) {
        LOG_ERROR("Not starting: " << option.second);
        return EXIT_FAILURE;
      }
    }

    if (connection_string.empty() || database_name.empty() ||
        meta_database_name.empty()) {
      LOG_ERROR(
          "you should provide at least connection, database, meta_database");
      return EXIT_FAILURE;
    }

    if (service == "events") {
      LeaseTimes times;
      times.mBalanceMs = balance_time;
      kafka.mClientId = "epipe-" + instance;
      EventService events(connection_string.c_str(), database_name.c_str(), meta_database_name.c_str(),
                          {poll_maxTimeToWait, barrier, max_pending_events, eventbuffer_max_mb, stats, metricsServer,
                           instance, times, kafka});
      events.start();
      return EXIT_SUCCESS;
    }

    HttpClientConfig config = {elastic_addr, sslEnabled, caPath, username,
                               password};
    Notifier *notifer = new Notifier(connection_string.c_str(),
                                     database_name.c_str(),
                                     meta_database_name.c_str(),
                                     mutations_tu,
                                     poll_maxTimeToWait, config,
                                     hopsworks, elastic_index,
                                     elastic_batch_size, elastic_issue_time,
                                     lru_cap,
                                     stats, barrier,
                                     reindex, metricsServer, elastic_concurrency,
                                     max_pending_events, eventbuffer_max_mb, instance);
    notifer->start();
    return EXIT_SUCCESS;
  }catch(const po::error &ex){
    LOG_ERROR(ex.what());
    return EXIT_FAILURE;
  }
}