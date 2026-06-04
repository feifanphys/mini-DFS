#include "config.h"

#include <cstdlib>
#include <stdexcept>
#include <string>
#include <unordered_map>

static std::unordered_map<std::string, std::string> parse_args(int argc, char** argv) {
    std::unordered_map<std::string, std::string> args;

    for (int i = 1; i < argc; ++i) {
        std::string key = argv[i];

        if (key.rfind("--", 0) != 0) {
            throw std::runtime_error("Invalid argument: " + key);
        }

        key = key.substr(2);

        if (i + 1 >= argc) {
            throw std::runtime_error("Missing value for argument: --" + key);
        }

        std::string value = argv[++i];
        args[key] = value;
    }

    return args;
}

std::string get_required_arg(
    const std::unordered_map<std::string, std::string>& args,
    const std::string& key
) {
    auto it = args.find(key);

    if (it == args.end()) {
        throw std::runtime_error("Missing required argument: --" + key);
    }

    return it->second;
}

Config parse_config(int argc, char** argv) {
    auto args = parse_args(argc, argv);

    Config config;

    if (args.contains("id")) {
        config.node_id = args["id"];
    }

    if (args.contains("host")) {
        config.host = args["host"];
    }

    if (args.contains("port")) {
        config.port = std::stoi(args["port"]);
    }

    if (args.contains("namenode")) {
        config.namenode_addr = args["namenode"];
    }

    if (args.contains("storage")) {
        config.storage_dir = args["storage"];
    }

    if (args.contains("chunk-size")) {
        config.chunk_size = static_cast<std::size_t>(std::stoull(args["chunk-size"]));
    }

    if (args.contains("replication")) {
        config.replication_factor = std::stoi(args["replication"]);
    }

    return config;
}