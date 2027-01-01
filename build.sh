#!/bin/bash -i
set -e
NDB_DIR=${NDB_DIR:-/usr/local/rondb}
rm -rf build
mkdir build
cd build
cmake .. -DNDB_DIR=${NDB_DIR}
make -j$(nproc)
cd ..

if [ ! -f ./build/ePipe ]; then
  echo "./build/ePipe not found, try to build first"
  exit 1
fi

P=`./build/ePipe --version | awk '{print tolower($1)"-"$2}'`
PK=${P}.tar.gz

rm -rf $P $PK

mkdir $P
mkdir $P/bin
mkdir $P/conf
mkdir $P/lib
cp build/ePipe $P/bin/epipe
cp ${NDB_DIR}/lib/librondbclient.so.[0-9]* $P/lib/
cp config.ini.template $P/conf/
tar -zcvf $PK $P
echo "Done building ${P}"
