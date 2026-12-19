ARG UBUNTU_IMAGE=24.04

# Toolchain plus the NDB API headers and libndbclient. docker-build.sh stops at
# this stage and builds the mounted checkout in it.
FROM ubuntu:${UBUNTU_IMAGE} AS build-env

ARG RONDB_VERSION=26.02.18
# SHA-256 of that version's tarballs. repo.hops.works publishes none: compute them when the version moves.
ARG RONDB_SHA256_X86_64=1889168c019f65fe98e7477e23f602371cc0e8ca60a3a3ee92488bb215a2b895
ARG RONDB_SHA256_ARM64_V8=b7d87c45371cef0311f50a0fc8716d426b6949af24e4a7594d2f94bbde855b14
ARG TARGETARCH
ARG userid=1000
ARG groupid=1000
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update -y \
 && apt-get install -y --no-install-recommends build-essential cmake ca-certificates curl \
      libboost-system-dev libboost-date-time-dev libboost-program-options-dev \
      libboost-thread-dev libboost-log-dev rapidjson-dev libssl-dev \
 && rm -rf /var/lib/apt/lists/*

# Only the headers and libndbclient, not the OpenSSL the tarball bundles in lib/private:
# libndbclient's RUNPATH is $ORIGIN/private, and with nothing there it loads Ubuntu's libssl3.
RUN if [ "${TARGETARCH}" = "arm64" ]; then \
        ARCHITECTURE="arm64_v8"; SHA256="${RONDB_SHA256_ARM64_V8}"; \
    else \
        ARCHITECTURE="x86_64"; SHA256="${RONDB_SHA256_X86_64}"; \
    fi \
 && RONDB="rondb-${RONDB_VERSION}-linux-glibc2.28-${ARCHITECTURE}" \
 && curl -fsS -o /tmp/rondb.tar.gz "https://repo.hops.works/master/${RONDB}.tar.gz" \
 && echo "${SHA256}  /tmp/rondb.tar.gz" | sha256sum -c - \
 && mkdir -p /usr/local/rondb \
 && tar xzf /tmp/rondb.tar.gz -C /usr/local/rondb --strip-components=1 --wildcards \
        "${RONDB}/include/*" "${RONDB}/lib/libndbclient.so*" \
 && rm /tmp/rondb.tar.gz

# ubuntu:24.04 ships a user "ubuntu" that holds uid and gid 1000.
RUN userdel -r ubuntu 2>/dev/null; groupadd epipe --gid ${groupid} \
 && useradd -ms /bin/bash epipe --uid ${userid} --gid ${groupid}

USER epipe

FROM build-env AS build
COPY --chown=epipe:epipe . /home/epipe/src
WORKDIR /home/epipe/src
RUN ./build.sh \
 && mkdir /home/epipe/dist \
 && tar xzf epipe-*.tar.gz -C /home/epipe/dist --strip-components=1

FROM ubuntu:${UBUNTU_IMAGE}
RUN apt-get update \
 && apt-get upgrade -y \
 && apt-get install -y --no-install-recommends libssl3t64 \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*

COPY --from=build /home/epipe/dist /epipe

# The uid and gid the Hopsworks chart runs ePipe with
USER 1000:1000

ENTRYPOINT ["/epipe/bin/epipe", "-c", "/epipe/conf/config.ini"]
