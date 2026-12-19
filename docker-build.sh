#!/bin/bash

set -e

if [ "$1" == "-h" ] || [ "$1" == "--help" ]; then
    echo "Usage."
    echo "./docker-build.sh [image_prefix]"
    echo "  image_prefix - the prefix to be used with the docker image name."
    exit 0
fi

PREFIX=$1

USERID=`id -u`
GROUPID=`id -g`

RONDB_VERSION="26.02.18"
GLIBC_VERSION="2.28"
UBUNTU_IMAGE="24.04"

ARCH="x86_64"
if [ `uname -m` = "arm64" ] || [ `uname -m` = "aarch64" ]; then
    echo "Running on ARM"
    ARCH="arm64_v8"
fi

command -v "docker"
if [[ "${?}" -ne 0 ]]; then
  echo "Make sure that you have docker installed to be able to build ePipe."
  exit 1
fi

V_MAJOR=`grep EPIPE_VERSION_MAJOR CMakeLists.txt | awk '{gsub(/\)/,""); print $2}'`
V_MINOR=`grep EPIPE_VERSION_MINOR CMakeLists.txt | awk '{gsub(/\)/,""); print $2}'`
V_BUILD=`grep EPIPE_VERSION_BUILD CMakeLists.txt | awk '{gsub(/\)/,""); print $2}'`
EPIPE_VERSION="$V_MAJOR.$V_MINOR.$V_BUILD"

rm -rf builds
mkdir builds
echo "$EPIPE_VERSION" > builds/version

DOCKER_IMAGE="epipe_build_ubuntu_${UBUNTU_IMAGE}:${EPIPE_VERSION}"
if [ "$PREFIX" != "" ]; then
  DOCKER_IMAGE="${PREFIX}_${DOCKER_IMAGE}"
fi

DOCKER_BUILD_ARGS="--build-arg userid=${USERID} --build-arg groupid=${GROUPID} --build-arg arch=${ARCH} --build-arg rondb_version=${RONDB_VERSION} --build-arg glibc_version=${GLIBC_VERSION} --build-arg ubuntu_image=${UBUNTU_IMAGE}"

echo "Creating docker image ${DOCKER_IMAGE} with args ${DOCKER_BUILD_ARGS}"
docker build ${DOCKER_BUILD_ARGS} ./docker/ubuntu -t $DOCKER_IMAGE

echo "Building using $DOCKER_IMAGE"
docker run --rm -v "$PWD":/usr/epipe:z -w /usr/epipe "$DOCKER_IMAGE" ./build.sh

mv epipe-${EPIPE_VERSION}.tar.gz builds/
