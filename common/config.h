#pragma once

#include <cstddef>
#include <string>
#include <unordered_map>

struct Config {
    std::string node_id;
    std::string host = "127.0.0.1";
    int port = 0;

    std::string namenode_addr = "127.0.0.1:8000";
    std::string storage_dir = "./data";

    std::size_t chunk_size = 64 * 1024 * 1024;
    int replication_factor = 2;
};

Config parse_config(int argc, char** argv);
std::string get_required_arg(
    const std::unordered_map<std::string, std::string>& args,
    const std::string& key
);