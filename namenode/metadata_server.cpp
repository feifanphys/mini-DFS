#include "metadata_store.h"
#include "../common/config.h"
#include "../common/chunk.h"

#include <arpa/inet.h>
#include <filesystem>
#include <iostream>
#include <netinet/in.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

class MetadataServer {
private:
    Config config_;
    MetadataStore store_;

public:
    MetadataServer(Config config, const std::string& db_path)
        : config_(std::move(config)), store_(db_path) {}

    void start() {
        int server_fd = socket(AF_INET, SOCK_STREAM, 0);

        if (server_fd < 0) {
            throw std::runtime_error("Failed to create socket");
        }

        int opt = 1;
        setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port = htons(config_.port);

        if (bind(server_fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
            throw std::runtime_error("Failed to bind port " + std::to_string(config_.port));
        }

        if (listen(server_fd, 64) < 0) {
            throw std::runtime_error("Failed to listen");
        }

        std::cout << "NameNode listening on port " << config_.port << std::endl;

        while (true) {
            int client_fd = accept(server_fd, nullptr, nullptr);

            if (client_fd < 0) {
                continue;
            }

            std::thread(&MetadataServer::handle_client, this, client_fd).detach();
        }
    }

private:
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

    static bool write_all(int fd, const char* data, std::size_t size) {
        std::size_t sent = 0;

        while (sent < size) {
            ssize_t n = send(fd, data + sent, size - sent, 0);
            if (n <= 0) return false;
            sent += static_cast<std::size_t>(n);
        }

        return true;
    }

    static void send_line(int fd, const std::string& line) {
        std::string msg = line + "\n";
        write_all(fd, msg.data(), msg.size());
    }

    void handle_client(int fd) {
        try {
            std::string line;

            if (!read_line(fd, line)) {
                close(fd);
                return;
            }

            std::istringstream iss(line);
            std::string command;
            iss >> command;

            if (command == "REGISTER") {
                handle_register(fd, iss);
            } else if (command == "HEARTBEAT") {
                handle_heartbeat(fd, iss);
            } else if (command == "ALLOCATE") {
                handle_allocate(fd, iss);
            } else if (command == "COMMIT") {
                handle_commit(fd, iss);
            } else if (command == "GETMETA") {
                handle_getmeta(fd, iss);
            } else if (command == "LIST") {
                handle_list(fd, iss);
            } else if (command == "DELETE") {
                handle_delete(fd, iss);
            } else {
                send_line(fd, "ERROR Unknown command");
            }

        } catch (const std::exception& e) {
            send_line(fd, std::string("ERROR ") + e.what());
        }

        close(fd);
    }

    void handle_register(int fd, std::istringstream& iss) {
        std::string node_id;
        std::string address;
        int port = 0;

        iss >> node_id >> address >> port;

        if (node_id.empty() || address.empty() || port == 0) {
            send_line(fd, "ERROR Invalid REGISTER");
            return;
        }

        store_.upsert_datanode(node_id, address, port);
        send_line(fd, "OK REGISTER");
    }

    void handle_heartbeat(int fd, std::istringstream& iss) {
        std::string node_id;
        std::string address;
        int port = 0;

        iss >> node_id >> address >> port;

        if (node_id.empty() || address.empty() || port == 0) {
            send_line(fd, "ERROR Invalid HEARTBEAT");
            return;
        }

        store_.upsert_datanode(node_id, address, port);
        send_line(fd, "OK HEARTBEAT");
    }

    void handle_allocate(int fd, std::istringstream& iss) {
        std::string path;
        std::uint64_t file_size = 0;
        std::uint64_t chunk_size = config_.chunk_size;

        iss >> path >> file_size;

        if (path.empty()) {
            send_line(fd, "ERROR Invalid ALLOCATE");
            return;
        }

        auto nodes = store_.list_alive_datanodes();

        if (nodes.empty()) {
            send_line(fd, "ERROR No alive datanodes");
            return;
        }

        int replication = std::min<int>(
            config_.replication_factor,
            static_cast<int>(nodes.size())
        );

        int num_chunks = static_cast<int>(
            (file_size + chunk_size - 1) / chunk_size
        );

        send_line(fd, "OK " + std::to_string(num_chunks));

        for (int i = 0; i < num_chunks; ++i) {
            std::string chunk_id = generate_chunk_id(path, i);

            std::ostringstream out;
            out << "CHUNK "
                << i << " "
                << chunk_id << " "
                << replication;

            for (int r = 0; r < replication; ++r) {
                const auto& node = nodes[(i + r) % nodes.size()];
                out << " " << node.node_id
                    << " " << node.address
                    << " " << node.port;
            }

            send_line(fd, out.str());
        }
    }

    void handle_commit(int fd, std::istringstream& iss) {
        std::string path;
        std::uint64_t file_size = 0;
        int num_chunks = 0;

        iss >> path >> file_size >> num_chunks;

        if (path.empty() || num_chunks < 0) {
            send_line(fd, "ERROR Invalid COMMIT");
            return;
        }

        std::vector<ChunkMeta> chunks;

        for (int i = 0; i < num_chunks; ++i) {
            std::string line;

            if (!read_line(fd, line)) {
                send_line(fd, "ERROR Missing chunk metadata");
                return;
            }

            std::istringstream cs(line);

            std::string tag;
            ChunkMeta chunk;
            int replica_count = 0;

            cs >> tag
               >> chunk.chunk_index
               >> chunk.chunk_id
               >> chunk.size
               >> chunk.checksum
               >> replica_count;

            if (tag != "CHUNK") {
                send_line(fd, "ERROR Invalid chunk line");
                return;
            }

            for (int r = 0; r < replica_count; ++r) {
                ReplicaInfo replica;
                cs >> replica.node_id >> replica.address >> replica.port;
                replica.chunk_id = chunk.chunk_id;
                chunk.replicas.push_back(replica);
            }

            chunks.push_back(chunk);
        }

        store_.create_file(path, file_size, chunks);
        send_line(fd, "OK COMMIT");
    }

    void handle_getmeta(int fd, std::istringstream& iss) {
        std::string path;
        iss >> path;

        if (path.empty()) {
            send_line(fd, "ERROR Missing path");
            return;
        }

        FileMeta file = store_.get_file(path);

        send_line(
            fd,
            "OK " + std::to_string(file.size) + " " +
            std::to_string(file.chunks.size())
        );

        for (const auto& chunk : file.chunks) {
            std::ostringstream out;

            out << "CHUNK "
                << chunk.chunk_index << " "
                << chunk.chunk_id << " "
                << chunk.size << " "
                << chunk.checksum << " "
                << chunk.replicas.size();

            for (const auto& replica : chunk.replicas) {
                out << " "
                    << replica.node_id << " "
                    << replica.address << " "
                    << replica.port;
            }

            send_line(fd, out.str());
        }
    }

    void handle_list(int fd, std::istringstream& iss) {
        std::string prefix;
        iss >> prefix;

        if (prefix.empty()) {
            prefix = "/";
        }

        auto files = store_.list_files(prefix);

        send_line(fd, "OK " + std::to_string(files.size()));

        for (const auto& file : files) {
            send_line(fd, file);
        }
    }

    void handle_delete(int fd, std::istringstream& iss) {
        std::string path;
        iss >> path;

        if (path.empty()) {
            send_line(fd, "ERROR Missing path");
            return;
        }

        store_.delete_file(path);
        send_line(fd, "OK DELETE");
    }
};

int main(int argc, char** argv) {
    try {
        Config config = parse_config(argc, argv);

        if (config.port == 0) {
            config.port = 8000;
        }

        std::string db_path = "metadata.db";

        for (int i = 1; i < argc - 1; ++i) {
            if (std::string(argv[i]) == "--db") {
                db_path = argv[i + 1];
            }
        }

        MetadataServer server(config, db_path);
        server.start();

    } catch (const std::exception& e) {
        std::cerr << "NameNode error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}