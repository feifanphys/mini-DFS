#include "../common/config.h"
#include "../common/chunk.h"

#include <arpa/inet.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <netdb.h>
#include <netinet/in.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;

struct NodeTarget {
    std::string node_id;
    std::string address;
    int port = 0;
};

struct AllocatedChunk {
    int index = 0;
    std::string chunk_id;
    std::vector<NodeTarget> replicas;
};

struct RemoteChunk {
    int index = 0;
    std::string chunk_id;
    uint64_t size = 0;
    uint32_t checksum = 0;
    std::vector<NodeTarget> replicas;
};

static bool write_all(int fd, const char* data, size_t size) {
    size_t sent = 0;
    while (sent < size) {
        ssize_t n = send(fd, data + sent, size - sent, 0);
        if (n <= 0) return false;
        sent += static_cast<size_t>(n);
    }
    return true;
}

static bool read_exact(int fd, char* data, size_t size) {
    size_t total = 0;
    while (total < size) {
        ssize_t n = recv(fd, data + total, size - total, 0);
        if (n <= 0) return false;
        total += static_cast<size_t>(n);
    }
    return true;
}

static bool read_line(int fd, std::string& line) {
    line.clear();
    char c;

    while (true) {
        ssize_t n = recv(fd, &c, 1, 0);
        if (n <= 0) return false;
        if (c == '\n') break;
        line.push_back(c);
    }

    return true;
}

static void send_line(int fd, const std::string& line) {
    std::string msg = line + "\n";
    if (!write_all(fd, msg.data(), msg.size())) {
        throw std::runtime_error("Failed to send line");
    }
}

static int connect_to(const std::string& host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0) {
        throw std::runtime_error("Failed to create socket");
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);

    if (inet_pton(AF_INET, host.c_str(), &addr.sin_addr) <= 0) {
        hostent* he = gethostbyname(host.c_str());

        if (!he) {
            close(fd);
            throw std::runtime_error("Failed to resolve host: " + host);
        }

        addr.sin_addr = *reinterpret_cast<in_addr*>(he->h_addr);
    }

    if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        close(fd);
        throw std::runtime_error("Failed to connect to " + host + ":" + std::to_string(port));
    }

    return fd;
}

static std::pair<std::string, int> parse_addr(const std::string& addr) {
    auto pos = addr.find(':');

    if (pos == std::string::npos) {
        throw std::runtime_error("Invalid address: " + addr);
    }

    return {addr.substr(0, pos), std::stoi(addr.substr(pos + 1))};
}

class DfsClient {
private:
    Config config_;

public:
    explicit DfsClient(Config config) : config_(std::move(config)) {}

    void put(const std::string& local_path, const std::string& remote_path) {
        uint64_t file_size = fs::file_size(local_path);

        auto allocations = allocate(remote_path, file_size);
        auto chunks = split_file_into_chunks(local_path, config_.chunk_size);

        if (allocations.size() != chunks.size()) {
            throw std::runtime_error("Allocation chunk count does not match local chunk count");
        }

        for (size_t i = 0; i < chunks.size(); ++i) {
            chunks[i].chunk_id = allocations[i].chunk_id;
            chunks[i].index = allocations[i].index;
            chunks[i].checksum = checksum_crc32(chunks[i].data);

            for (const auto& replica : allocations[i].replicas) {
                put_chunk(replica, chunks[i]);
            }

            std::cout << "Uploaded chunk " << chunks[i].index << std::endl;
        }

        commit(remote_path, file_size, chunks, allocations);

        std::cout << "PUT complete: " << local_path << " -> " << remote_path << std::endl;
    }

    void get(const std::string& remote_path, const std::string& local_path) {
        auto chunks = get_meta(remote_path);

        std::ofstream output(local_path, std::ios::binary);

        if (!output) {
            throw std::runtime_error("Failed to open output file: " + local_path);
        }

        for (const auto& chunk : chunks) {
            bool success = false;

            for (const auto& replica : chunk.replicas) {
                try {
                    auto data = get_chunk(replica, chunk.chunk_id);

                    uint32_t actual_checksum = checksum_crc32(data);

                    if (actual_checksum != chunk.checksum) {
                        std::cerr << "Checksum mismatch from "
                                  << replica.node_id << ", trying next replica\n";
                        continue;
                    }

                    output.write(data.data(), static_cast<std::streamsize>(data.size()));
                    success = true;
                    break;

                } catch (const std::exception& e) {
                    std::cerr << "Failed to read chunk " << chunk.chunk_id
                              << " from " << replica.node_id
                              << ": " << e.what() << std::endl;
                }
            }

            if (!success) {
                throw std::runtime_error("Failed to download chunk: " + chunk.chunk_id);
            }
        }

        std::cout << "GET complete: " << remote_path << " -> " << local_path << std::endl;
    }

    void list(const std::string& remote_prefix) {
        auto [host, port] = parse_addr(config_.namenode_addr);
        int fd = connect_to(host, port);

        send_line(fd, "LIST " + remote_prefix);

        std::string line;
        if (!read_line(fd, line)) {
            close(fd);
            throw std::runtime_error("No response from NameNode");
        }

        std::istringstream iss(line);
        std::string status;
        int count = 0;

        iss >> status >> count;

        if (status != "OK") {
            close(fd);
            throw std::runtime_error("LIST failed: " + line);
        }

        for (int i = 0; i < count; ++i) {
            read_line(fd, line);
            std::cout << line << std::endl;
        }

        close(fd);
    }

    void remove(const std::string& remote_path) {
        auto chunks = get_meta(remote_path);

        for (const auto& chunk : chunks) {
            for (const auto& replica : chunk.replicas) {
                try {
                    delete_chunk(replica, chunk.chunk_id);
                } catch (...) {
                    // Best effort delete from DataNodes.
                }
            }
        }

        auto [host, port] = parse_addr(config_.namenode_addr);
        int fd = connect_to(host, port);

        send_line(fd, "DELETE " + remote_path);

        std::string line;
        read_line(fd, line);
        close(fd);

        if (line.rfind("OK", 0) != 0) {
            throw std::runtime_error("DELETE failed: " + line);
        }

        std::cout << "Deleted " << remote_path << std::endl;
    }

private:
    std::vector<AllocatedChunk> allocate(const std::string& remote_path, uint64_t file_size) {
        auto [host, port] = parse_addr(config_.namenode_addr);
        int fd = connect_to(host, port);

        send_line(fd, "ALLOCATE " + remote_path + " " + std::to_string(file_size));

        std::string line;
        read_line(fd, line);

        std::istringstream header(line);
        std::string status;
        int num_chunks = 0;

        header >> status >> num_chunks;

        if (status != "OK") {
            close(fd);
            throw std::runtime_error("ALLOCATE failed: " + line);
        }

        std::vector<AllocatedChunk> chunks;

        for (int i = 0; i < num_chunks; ++i) {
            read_line(fd, line);

            std::istringstream iss(line);
            std::string tag;
            AllocatedChunk chunk;
            int replica_count = 0;

            iss >> tag >> chunk.index >> chunk.chunk_id >> replica_count;

            for (int r = 0; r < replica_count; ++r) {
                NodeTarget node;
                iss >> node.node_id >> node.address >> node.port;
                chunk.replicas.push_back(node);
            }

            chunks.push_back(chunk);
        }

        close(fd);
        return chunks;
    }

    void commit(
        const std::string& remote_path,
        uint64_t file_size,
        const std::vector<Chunk>& chunks,
        const std::vector<AllocatedChunk>& allocations
    ) {
        auto [host, port] = parse_addr(config_.namenode_addr);
        int fd = connect_to(host, port);

        send_line(
            fd,
            "COMMIT " + remote_path + " " +
            std::to_string(file_size) + " " +
            std::to_string(chunks.size())
        );

        for (size_t i = 0; i < chunks.size(); ++i) {
            std::ostringstream out;

            out << "CHUNK "
                << chunks[i].index << " "
                << chunks[i].chunk_id << " "
                << chunks[i].data.size() << " "
                << chunks[i].checksum << " "
                << allocations[i].replicas.size();

            for (const auto& replica : allocations[i].replicas) {
                out << " "
                    << replica.node_id << " "
                    << replica.address << " "
                    << replica.port;
            }

            send_line(fd, out.str());
        }

        std::string line;
        read_line(fd, line);
        close(fd);

        if (line.rfind("OK", 0) != 0) {
            throw std::runtime_error("COMMIT failed: " + line);
        }
    }

    std::vector<RemoteChunk> get_meta(const std::string& remote_path) {
        auto [host, port] = parse_addr(config_.namenode_addr);
        int fd = connect_to(host, port);

        send_line(fd, "GETMETA " + remote_path);

        std::string line;
        read_line(fd, line);

        std::istringstream header(line);
        std::string status;
        uint64_t file_size = 0;
        int num_chunks = 0;

        header >> status >> file_size >> num_chunks;

        if (status != "OK") {
            close(fd);
            throw std::runtime_error("GETMETA failed: " + line);
        }

        std::vector<RemoteChunk> chunks;

        for (int i = 0; i < num_chunks; ++i) {
            read_line(fd, line);

            std::istringstream iss(line);
            std::string tag;
            RemoteChunk chunk;
            int replica_count = 0;

            iss >> tag
                >> chunk.index
                >> chunk.chunk_id
                >> chunk.size
                >> chunk.checksum
                >> replica_count;

            for (int r = 0; r < replica_count; ++r) {
                NodeTarget node;
                iss >> node.node_id >> node.address >> node.port;
                chunk.replicas.push_back(node);
            }

            chunks.push_back(chunk);
        }

        close(fd);
        return chunks;
    }

    void put_chunk(const NodeTarget& node, const Chunk& chunk) {
        int fd = connect_to(node.address, node.port);

        std::ostringstream header;
        header << "PUT "
               << chunk.chunk_id << " "
               << chunk.data.size() << " "
               << chunk.checksum;

        send_line(fd, header.str());

        if (!write_all(fd, chunk.data.data(), chunk.data.size())) {
            close(fd);
            throw std::runtime_error("Failed to send chunk bytes");
        }

        std::string line;
        read_line(fd, line);
        close(fd);

        if (line.rfind("OK", 0) != 0) {
            throw std::runtime_error("PUT chunk failed: " + line);
        }
    }

    std::vector<char> get_chunk(const NodeTarget& node, const std::string& chunk_id) {
        int fd = connect_to(node.address, node.port);

        send_line(fd, "GET " + chunk_id);

        std::string line;
        read_line(fd, line);

        std::istringstream iss(line);
        std::string status;
        std::string returned_chunk_id;
        uint64_t size = 0;
        uint32_t checksum = 0;

        iss >> status >> returned_chunk_id >> size >> checksum;

        if (status != "OK") {
            close(fd);
            throw std::runtime_error("GET chunk failed: " + line);
        }

        std::vector<char> data(size);

        if (!read_exact(fd, data.data(), size)) {
            close(fd);
            throw std::runtime_error("Failed to read chunk bytes");
        }

        close(fd);

        if (checksum_crc32(data) != checksum) {
            throw std::runtime_error("DataNode checksum mismatch");
        }

        return data;
    }

    void delete_chunk(const NodeTarget& node, const std::string& chunk_id) {
        int fd = connect_to(node.address, node.port);

        send_line(fd, "DELETE " + chunk_id);

        std::string line;
        read_line(fd, line);
        close(fd);

        if (line.rfind("OK", 0) != 0) {
            throw std::runtime_error("DELETE chunk failed: " + line);
        }
    }
};

static void print_usage() {
    std::cerr << R"(Usage:
  dfs --namenode 127.0.0.1:8000 put <local_path> <remote_path>
  dfs --namenode 127.0.0.1:8000 get <remote_path> <local_path>
  dfs --namenode 127.0.0.1:8000 ls <remote_prefix>
  dfs --namenode 127.0.0.1:8000 rm <remote_path>
)";
}

int main(int argc, char** argv) {
    try {
        if (argc < 3) {
            print_usage();
            return 1;
        }

        Config config;
        int argi = 1;

        while (argi < argc && std::string(argv[argi]).rfind("--", 0) == 0) {
            std::string key = argv[argi++];

            if (argi >= argc) {
                throw std::runtime_error("Missing value for " + key);
            }

            std::string value = argv[argi++];

            if (key == "--namenode") {
                config.namenode_addr = value;
            } else if (key == "--chunk-size") {
                config.chunk_size = static_cast<size_t>(std::stoull(value));
            } else {
                throw std::runtime_error("Unknown option: " + key);
            }
        }

        if (argi >= argc) {
            print_usage();
            return 1;
        }

        std::string command = argv[argi++];
        DfsClient client(config);

        if (command == "put") {
            if (argi + 2 != argc) {
                print_usage();
                return 1;
            }

            client.put(argv[argi], argv[argi + 1]);

        } else if (command == "get") {
            if (argi + 2 != argc) {
                print_usage();
                return 1;
            }

            client.get(argv[argi], argv[argi + 1]);

        } else if (command == "ls") {
            if (argi + 1 != argc) {
                print_usage();
                return 1;
            }

            client.list(argv[argi]);

        } else if (command == "rm") {
            if (argi + 1 != argc) {
                print_usage();
                return 1;
            }

            client.remove(argv[argi]);

        } else {
            print_usage();
            return 1;
        }

    } catch (const std::exception& e) {
        std::cerr << "Client error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}