ARG ubuntu_image=24.04

FROM ubuntu:${ubuntu_image}

ARG rondb_version=26.02.18
ARG glibc_version=2.28
ARG arch=x86_64
ARG userid=1000
ARG groupid=1000
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update -y \
 && apt-get install -y --no-install-recommends build-essential cmake ca-certificates wget \
      libboost-system-dev libboost-date-time-dev libboost-program-options-dev \
      libboost-thread-dev libboost-log-dev rapidjson-dev libssl-dev \
 && rm -rf /var/lib/apt/lists/*

# Only the NDB API headers and libndbclient are needed to build; the rest of
# the 2 GB distribution is not. libndbclient runs on the system OpenSSL 3.
RUN cd /usr/local \
 && T=rondb-${rondb_version}-linux-glibc${glibc_version}-${arch} \
 && wget --progress=dot:giga https://repo.hops.works/master/${T}.tar.gz \
 && tar xzf ${T}.tar.gz --wildcards "${T}/include/*" "${T}/lib/libndbclient.so*" \
 && mv ${T} rondb \
 && rm ${T}.tar.gz

# ubuntu:24.04 ships a user "ubuntu" that holds uid and gid 1000.
RUN userdel -r ubuntu 2>/dev/null; groupadd epipe --gid ${groupid} \
 && useradd -ms /bin/bash epipe --uid ${userid} --gid ${groupid}

USER epipe
