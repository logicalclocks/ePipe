cmake_minimum_required(VERSION 3.16)

project(ePipe CXX)

set(EPIPE_VERSION_MAJOR 0)
set(EPIPE_VERSION_MINOR 23)
set(EPIPE_VERSION_BUILD 0)
configure_file(Version.h.in ${CMAKE_SOURCE_DIR}/include/Version.h)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

set(Boost_USE_STATIC_LIBS ON)

find_package(Boost 1.70 REQUIRED COMPONENTS system date_time program_options thread log)
find_package(RapidJSON 1.1.0 REQUIRED)
find_package(OpenSSL REQUIRED)

if(NOT NDB_DIR)
  set(NDB_DIR "/usr/local/rondb")
  message(STATUS "NDB_DIR was not defined. Default: ${NDB_DIR} ")
endif()

include_directories(${Boost_INCLUDE_DIRS})
include_directories(${RAPIDJSON_INCLUDE_DIRS})
include_directories(${CMAKE_SOURCE_DIR}/include)
include_directories(${OPENSSL_INCLUDE_DIR})
include_directories(${NDB_DIR}/include ${NDB_DIR}/include/storage/ndb ${NDB_DIR}/include/storage/ndb/ndbapi ${NDB_DIR}/include/storage/ndb/mgmapi)

find_library(NDBCLIENT_LIB rondbclient PATHS ${NDB_DIR}/lib NO_DEFAULT_PATH REQUIRED)

find_library(RDKAFKA_LIB rdkafka REQUIRED)

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -Werror -Wformat-security -Woverloaded-virtual -Wno-unused-variable -Wno-unused-parameter -Wno-unused-but-set-variable -Wno-strict-aliasing -Wno-switch -O3 -DDBUG_OFF")

file(GLOB SOURCE ${CMAKE_SOURCE_DIR}/src/*.cpp)

add_executable(ePipe ${SOURCE})

# The release tarball ships librondbclient in lib/, next to bin/.
set_target_properties(ePipe PROPERTIES BUILD_RPATH "$ORIGIN/../lib")

target_link_libraries(ePipe ${Boost_LIBRARIES} ${NDBCLIENT_LIB} ${RDKAFKA_LIB} pthread OpenSSL::SSL)
