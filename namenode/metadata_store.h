#pragma once

#include <sqlite3.h>

#include <cstdint>
#include <string>
#include <vector>

struct DataNodeInfo {
    std::string node_id;
    std::string address;
    int port = 0;
    std::int64_t last_heartbeat = 0;
    bool alive = true;
};

struct ReplicaInfo {
    std::string chunk_id;
    std::string node_id;
    std::string address;
    int port = 0;
};

struct ChunkMeta {
    std::string chunk_id;
    int chunk_index = 0;
    std::uint64_t size = 0;
    std::uint32_t checksum = 0;
    std::vector<ReplicaInfo> replicas;
};

struct FileMeta {
    std::string path;
    std::uint64_t size = 0;
    std::vector<ChunkMeta> chunks;
};

class MetadataStore {
public:
    explicit MetadataStore(const std::string& db_path);
    ~MetadataStore();

    void init_schema();

    void upsert_datanode(
        const std::string& node_id,
        const std::string& address,
        int port
    );

    std::vector<DataNodeInfo> list_alive_datanodes();

    void create_file(
        const std::string& path,
        std::uint64_t size,
        const std::vector<ChunkMeta>& chunks
    );

    FileMeta get_file(const std::string& path);

    std::vector<std::string> list_files(const std::string& prefix);

    void delete_file(const std::string& path);

private:
    sqlite3* db_ = nullptr;

    void exec(const std::string& sql);
};