# Mini DFS

A small distributed file system written in C++.

This repo is a learning project to implement a mini version of systems such as HDFS and GFS. It separates metadata management from block storage and supports basic file upload, download, listing, and deletion.

## Architecture

```text
Client: metadata requests

NameNode / Metadata Server
  - stores file metadata in SQLite
  - tracks files, chunks, replicas, and DataNodes
  - decides chunk placement

DataNodes / Storage Nodes
  - store raw chunk files on local disk
  - serve PUT, GET, DELETE, LIST requests
```

The key design rule is:

```text
NameNode stores metadata.
DataNodes store bytes.
Client talks to both.
```

## Project Layout

```text
mini-dfs/
├── client/
│   └── dfs_client.cpp
├── common/
│   ├── chunk.cpp
│   ├── chunk.h
│   ├── config.cpp
│   └── config.h
├── datanode/
│   └── storage_node.cpp
├── namenode/
│   ├── metadata_server.cpp
│   ├── metadata_store.cpp
│   └── metadata_store.h
└── README.md
```

## Features

- Chunk-based file upload
- Chunk-based file download
- Multiple DataNodes
- Replica placement
- SQLite-backed metadata
- Local disk chunk storage
- File listing
- File deletion
- Checksum verification

## Requirements

```text
C++20
SQLite3
```

## Build (clang)

Create a build directory:

```bash
mkdir -p build
```

Build the NameNode:

```bash
clang++ -std=c++20 \
  namenode/metadata_server.cpp \
  namenode/metadata_store.cpp \
  common/config.cpp \
  common/chunk.cpp \
  -lsqlite3 \
  -pthread \
  -o build/namenode_server
```

Build the DataNode:

```bash
clang++ -std=c++20 \
  datanode/storage_node.cpp \
  common/config.cpp \
  common/chunk.cpp \
  -pthread \
  -o build/storage_node
```

Build the client:

```bash
clang++ -std=c++20 \
  client/dfs_client.cpp \
  common/config.cpp \
  common/chunk.cpp \
  -o build/dfs
```

## Run

Start the NameNode:

```bash
./build/namenode_server \
  --port 8000 \
  --db metadata.db \
  --replication 2 \
  --chunk-size 1048576
```

Start three DataNodes in separate terminals:

```bash
./build/storage_node \
  --id node1 \
  --port 9001 \
  --storage ./data/node1
```

```bash
./build/storage_node \
  --id node2 \
  --port 9002 \
  --storage ./data/node2
```

```bash
./build/storage_node \
  --id node3 \
  --port 9003 \
  --storage ./data/node3
```

Register the DataNodes with the NameNode:

```bash
printf "REGISTER node1 127.0.0.1 9001\n" | nc localhost 8000
printf "REGISTER node2 127.0.0.1 9002\n" | nc localhost 8000
printf "REGISTER node3 127.0.0.1 9003\n" | nc localhost 8000
```

## Usage

Create a test file:

```bash
echo "hello distributed filesystem" > test.txt
```

Upload:

```bash
./build/dfs \
  --namenode 127.0.0.1:8000 \
  put test.txt /data/test.txt
```

List files:

```bash
./build/dfs \
  --namenode 127.0.0.1:8000 \
  ls /data
```

Download:

```bash
./build/dfs \
  --namenode 127.0.0.1:8000 \
  get /data/test.txt recovered.txt
```

Verify:

```bash
diff test.txt recovered.txt
```

Delete:

```bash
./build/dfs \
  --namenode 127.0.0.1:8000 \
  rm /data/test.txt
```

## Metadata Schema

The NameNode stores metadata in SQLite.

Tables:

```text
files
chunks
datanodes
replicas
```

The DataNodes do not use SQL. They only store raw chunk files on local disk. To check the tables:

```text
sqlite3 metadata.db

sqlite> .tables
sqlite> SELECT * FROM datanodes;
sqlite> SELECT * FROM files;
sqlite> SELECT * FROM chunks;
sqlite> SELECT * FROM replicas;

```


## Next Steps

1. Add DataNode auto-registration.
2. Add heartbeat thread.
3. Add dead-node detection.
4. Add re-replication after node failure.
5. Add Docker Compose deployment.
6. Add CMake build system.
7. Simulate interuptions.

## License

MIT License.
