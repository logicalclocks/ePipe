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

#ifndef EPIPE_HTTPCLIENT_H
#define EPIPE_HTTPCLIENT_H

#include "common.h"
#include "Utils.h"
#include "Lease.h"
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include <boost/beast/version.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/asio/ssl/error.hpp>
#include <boost/asio/ssl/host_name_verification.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/archive/iterators/binary_from_base64.hpp>
#include <boost/archive/iterators/base64_from_binary.hpp>
#include <boost/archive/iterators/transform_width.hpp>
#include <boost/algorithm/string.hpp>
#include <random>
#include <chrono>

namespace beast = boost::beast;
namespace http = beast::http;
namespace net = boost::asio;
using tcp = net::ip::tcp;
namespace ssl = net::ssl;

struct HttpResponse{
  bool mSuccess;
  unsigned int mCode;
  std::string mResponse;
};

// A host name is resolved on every connection: Consul names point at pod IPs, which change.
struct HttpAddress{
  std::string mHost;
  std::string mPort;
};

struct HttpClientConfig{
  std::string mAddresses;
  bool mSSLEnabled;
  std::string mCAPath;
  std::string mUserName;
  std::string mPassword;

  bool isValidUserAndPass(){
    return mUserName != "" && mPassword != "";
  }

  std::string getAuthorization(){
    std::string userNP = mUserName + ":" + mPassword;
    std::string authorization = "Basic " + encode64(userNP);
    return authorization;
  }

  std::vector<HttpAddress> getElasticEndpoints() const {
    std::vector<HttpAddress> _endpoints;
    std::vector<std::string> _addresVsc;
    boost::split(_addresVsc, mAddresses, boost::is_any_of(","));
    auto now = std::chrono::high_resolution_clock::now();
    std::mt19937 _rgen(std::chrono::duration_cast<std::chrono::nanoseconds>(now.time_since_epoch()).count());
    std::shuffle(_addresVsc.begin(), _addresVsc.end(), _rgen);

    if(_addresVsc.empty()){
      LOG_FATAL("No elastic nodes were supplied : " << mAddresses);
    }

    for(auto& addr : _addresVsc){
      _endpoints.push_back(getEndpointIfValid(addr));
    }

    LOG_INFO("Elasitcsearch nodes [" << boost::algorithm::join(_addresVsc, ",") << "] added");
    return _endpoints;
  }

private:
  HttpAddress getEndpointIfValid(const std::string addr) const{
    auto const i = addr.rfind(":");
    if (i == std::string::npos || i == 0 || std::atoi(addr.substr(i + 1).c_str()) <= 0) {
      LOG_FATAL("error in http address format [" << addr << "], expected host:port");
    }
    return {addr.substr(0, i), addr.substr(i + 1)};
  }

  std::string encode64(const std::string &val) {
    using namespace boost::archive::iterators;
    using It = base64_from_binary<transform_width<std::string::const_iterator, 6, 8>>;
    auto tmp = std::string(It(std::begin(val)), It(std::end(val)));
    return tmp.append((3 - val.size() % 3) % 3, '=');
  }

  std::string decode64(const std::string &val) {
    using namespace boost::archive::iterators;
    using It = transform_width<binary_from_base64<std::string::const_iterator>, 8, 6>;
    return boost::algorithm::trim_right_copy_if(std::string(It(std::begin(val)), It(std::end(val))), [](char c) {
      return c == '\0';
    });
  }
};

class HttpClient{
public:
  HttpClient(const HttpClientConfig config){
    mEndpoints = config.getElasticEndpoints();
    mConfig = config;
    mRoundRobinIndex = 0;
  }

  HttpResponse get(std::string target){
    return request(http::verb::get, target);
  }

  HttpResponse post(std::string target, std::string data){
    return request(http::verb::post, target, data);
  }

  HttpResponse delete_(std::string target){
    return request(http::verb::delete_, target);
  }

  HttpResponse send(http::verb verb, std::string target, std::string data){
    return request(verb, target, data);
  }
private:
  std::vector<HttpAddress> mEndpoints;
  HttpClientConfig mConfig;
  unsigned long mRoundRobinIndex;
  boost::optional<std::chrono::steady_clock::time_point> mUnauthorizedSince;

  HttpAddress& getEndpoint(){
    return mEndpoints[mRoundRobinIndex];
  }

  HttpAddress& getAnotherEndpoint(){
    if(mRoundRobinIndex == (mEndpoints.size() - 1)){
      mRoundRobinIndex = 0;
    } else{
      mRoundRobinIndex++;
    }
    return mEndpoints[mRoundRobinIndex];
  }

  HttpResponse request(http::verb verb, std::string
  target){
    return request(verb, target, "");
  }

  HttpResponse request(http::verb verb, std::string
  target, std::string data){
    HttpAddress endpoint = getEndpoint();
    unsigned long count = 1;
    HttpResponse response;
    do{
      response = request(endpoint, verb, target, data);
      if(!response.mSuccess){
        endpoint = getAnotherEndpoint();
        if(count++ == mEndpoints.size()){
          break;
        }
      }
    }while(!response.mSuccess);
    if (response.mCode == 404 || response.mCode == 429 || response.mCode >= 500) {
      // The caller's next attempt goes to another server. A 404 may come from something else at this address.
      getAnotherEndpoint();
    }
    checkAuthorized(response);
    return response;
  }

  // OpenSearch answers 401 to everyone until it has loaded its accounts, so ePipe waits. After that the password has
  // changed, and ePipe reads the new one when it starts again.
  void checkAuthorized(const HttpResponse& response){
    const auto now = std::chrono::steady_clock::now();
    if (!response.mSuccess || response.mCode >= 500) {
      return; // says nothing about the password
    }
    if (response.mCode != 401) {
      mUnauthorizedSince = boost::none;
    } else if (!mUnauthorizedSince) {
      mUnauthorizedSince = now;
    } else if (now - *mUnauthorizedSince > UNAUTHORIZED_LIMIT) {
      LOG_FATAL("OpenSearch has refused the password of user " << mConfig.mUserName << " for "
                << UNAUTHORIZED_LIMIT.count() << " seconds; ePipe exits to start with the current one");
    }
  }

  // OpenSearch answers a bulk request within its own one minute timeout, or not at all.
  static constexpr std::chrono::seconds CONNECT_LIMIT{30};
  static constexpr std::chrono::seconds EXCHANGE_LIMIT{120};
  static constexpr std::chrono::seconds SHUTDOWN_LIMIT{5};
  static constexpr std::chrono::seconds UNAUTHORIZED_LIMIT{600};

  HttpResponse request(HttpAddress& endpoint, http::verb verb, const std::string& target, const std::string& data){
    LOG_INFO(verb << " "<< endpoint.mHost << target);
    HttpResponse response{false, 0, ""};
    try {
      net::io_context ioc;
      tcp::resolver resolver(ioc);
      auto const addresses = resolver.resolve(endpoint.mHost, endpoint.mPort);
      if (mConfig.mSSLEnabled) {
        ssl::context ctx(ssl::context::tlsv12_client);
        load_ca_certificates(ctx);
        ctx.set_verify_mode(ssl::verify_peer);
        beast::ssl_stream<beast::tcp_stream> stream(ioc, ctx);
        stream.set_verify_callback(ssl::host_name_verification(endpoint.mHost));
        // Set SNI Hostname (many hosts need this to handshake successfully)
        if (!SSL_set_tlsext_host_name(stream.native_handle(), endpoint.mHost.c_str())) {
          beast::error_code ec{static_cast<int>(::ERR_get_error()), net::error::get_ssl_category()};
          throw beast::system_error{ec};
        }
        connect(ioc, stream, addresses);
        within(ioc, stream, CONNECT_LIMIT, [&](auto done) { stream.async_handshake(ssl::stream_base::client, done); });
        response = exchange(ioc, stream, endpoint, verb, target, data);
        // The answer is complete: a peer that closes without a TLS goodbye takes nothing away from it.
        try {
          within(ioc, stream, SHUTDOWN_LIMIT, [&](auto done) { stream.async_shutdown(done); });
        } catch (const std::exception& e) {
          LOG_DEBUG("Closing the connection to " << endpoint.mHost << ": " << e.what());
        }
      } else {
        beast::tcp_stream stream(ioc);
        connect(ioc, stream, addresses);
        response = exchange(ioc, stream, endpoint, verb, target, data);
        beast::error_code ec;
        stream.socket().shutdown(tcp::socket::shutdown_both, ec);
      }
    } catch (const std::exception& e) {
      LOG_ERROR("Error in http connection : " << e.what());
    }
    return response;
  }

  // Runs one asynchronous operation to its end. Only asynchronous operations observe a stream's deadline; a
  // blocking one waits forever for a peer that vanished.
  template<class Stream, class Start>
  static void within(net::io_context& ioc, Stream& stream, std::chrono::seconds limit, Start start){
    beast::error_code result;
    beast::get_lowest_layer(stream).expires_after(limit);
    start([&result](beast::error_code ec, auto&&...) { result = ec; });
    ioc.restart();
    ioc.run();
    if (result) {
      throw beast::system_error{result};
    }
  }

  template<class Stream>
  static void connect(net::io_context& ioc, Stream& stream, const tcp::resolver::results_type& addresses){
    within(ioc, stream, CONNECT_LIMIT, [&](auto done) { beast::get_lowest_layer(stream).async_connect(addresses, done); });
  }

  template<class Stream>
  HttpResponse exchange(net::io_context& ioc, Stream& stream, const HttpAddress& endpoint, http::verb verb,
      const std::string& target, const std::string& data){
    http::request<http::string_body> req{verb, target, 11};
    req.set(http::field::host, endpoint.mHost);
    req.set(http::field::user_agent, BOOST_BEAST_VERSION_STRING);
    req.set(http::field::content_type, "application/json");
    if (mConfig.isValidUserAndPass()) {
      req.set(http::field::authorization, mConfig.getAuthorization());
    }
    if (!data.empty()) {
      req.body() = data;
      req.prepare_payload();
    }
    // Connecting may have taken a minute, in which another instance can have taken over.
    Lease::Sending sending;
    if (!sending) {
      throw std::runtime_error("not sent, as the lease of this instance is not confirmed");
    }
    within(ioc, stream, EXCHANGE_LIMIT, [&](auto done) { http::async_write(stream, req, done); });

    // A bulk response lists every item of its request, so a large request outgrows Beast's
    // default 8 MB response body limit.
    http::response_parser<http::string_body> parser;
    parser.body_limit(boost::none);
    beast::flat_buffer buffer;
    within(ioc, stream, EXCHANGE_LIMIT, [&](auto done) { http::async_read(stream, buffer, parser, done); });
    return {true, parser.get().result_int(), std::move(parser.get().body())};
  }

  void load_ca_certificates(ssl::context& ctx){
    std::ifstream ifs(mConfig.mCAPath.c_str());
    std::string const cacert = std::string(std::istreambuf_iterator<char>(ifs),
        std::istreambuf_iterator<char>());

    boost::system::error_code ec;

    ctx.add_certificate_authority(
        boost::asio::buffer(cacert.data(), cacert.size()), ec);
    if(ec)
      LOG_ERROR("Error while loading the ca certificates : " << ec);
  }
};
#endif //EPIPE_HTTPCLIENT_H
