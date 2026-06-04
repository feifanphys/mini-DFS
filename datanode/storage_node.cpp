#include "../common/config.h"
#include "../common/chunk.h"

#include <arpa/inet.h>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <netinet/in.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace fs = std::filesystem;

static constexpr int BUFFER_SIZE = 8192;

class StorageNode {
private:
    Config config_;

public:
    explicit StorageNode(Config config) : config_(std::move(config)) {
        fs::create_directories(config_.storage_dir);
    }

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

        std::cout << "StorageNode " << config_.node_id
                  << " listening on port " << config_.port
                  << ", storage=" << config_.storage_dir << std::endl;

        while (true) {
            int client_fd = accept(server_fd, nullptr, nullptr);
            if (client_fd < 0) {
                continue;
            }

            std::thread(&StorageNode::handle_client, this, client_fd).detach();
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

    static bool read_exact(int fd, char* buffer, size_t size) {
        size_t total = 0;

        while (total < size) {
            ssize_t n = recv(fd, buffer + total, size - total, 0);
            if (n <= 0) return false;
            total += static_cast<size_t>(n);
        }

        return true;
    }

    static bool write_all(int fd, const char* buffer, size_t size) {
        size_t total = 0;

        while (total < size) {
            ssize_t n = send(fd, buffer + total, size - total, 0);
            if (n <= 0) return false;
            total += static_cast<size_t>(n);
        }

        return true;
    }

    static void send_line(int fd, const std::string& line) {
        std::string msg = line + "\n";
        write_all(fd, msg.data(), msg.size());
    }

    void handle_client(int client_fd) {
        try {
            std::string header;

            if (!read_line(client_fd, header)) {
                close(client_fd);
                return;
            }

            std::istringstream iss(header);
            std::string command;
            iss >> command;

            if (command == "PUT") {
                handle_put(client_fd, iss);
            } else if (command == "GET") {
                handle_get(client_fd, iss);
            } else if (command == "DELETE") {
                handle_delete(client_fd, iss);
            } else if (command == "LIST") {
                handle_list(client_fd);
            } else if (command == "PING") {
                send_line(client_fd, "OK PONG");
            } else {
                send_line(client_fd, "ERROR Unknown command");
            }
        } catch (const std::exception& e) {
            send_line(client_fd, std::string("ERROR ") + e.what());
        }

        close(client_fd);
    }

    void handle_put(int fd, std::istringstream& iss) {
        std::string chunk_id;
        size_t size;
        uint32_t expected_checksum;

        iss >> chunk_id >> size >> expected_checksum;

        if (chunk_id.empty() || size == 0) {
            send_line(fd, "ERROR Invalid PUT header");
            return;
        }

        std::vector<char> data(size);

        if (!read_exact(fd, data.data(), size)) {
            send_line(fd, "ERROR Failed to read chunk bytes");
            return;
        }

        uint32_t actual_checksum = checksum_crc32(data);

        if (actual_checksum != expected_checksum) {
            send_line(fd, "ERROR Checksum mismatch");
            return;
        }

        Chunk chunk;
        chunk.chunk_id = chunk_id;
        chunk.data = std::move(data);
        chunk.checksum = actual_checksum;

        write_chunk_to_disk(config_.storage_dir, chunk);

        send_line(fd, "OK PUT");
    }

    void handle_get(int fd, std::istringstream& iss) {
        std::string chunk_id;
        iss >> chunk_id;

        if (chunk_id.empty()) {
            send_line(fd, "ERROR Missing chunk_id");
            return;
        }

        Chunk chunk = read_chunk_from_disk(config_.storage_dir, chunk_id);

        std::ostringstream header;
        header << "OK "
               << chunk.chunk_id << " "
               << chunk.data.size() << " "
               << chunk.checksum;

        send_line(fd, header.str());
        write_all(fd, chunk.data.data(), chunk.data.size());
    }

    void handle_delete(int fd, std::istringstream& iss) {
        std::string chunk_id;
        iss >> chunk_id;

        if (chunk_id.empty()) {
            send_line(fd, "ERROR Missing chunk_id");
            return;
        }

        fs::path path = fs::path(config_.storage_dir) / chunk_id;

        if (fs::exists(path)) {
            fs::remove(path);
        }

        send_line(fd, "OK DELETE");
    }

    void handle_list(int fd) {
        std::vector<std::string> chunks;

        for (const auto& entry : fs::directory_iterator(config_.storage_dir)) {
            if (!entry.is_regular_file()) continue;

            std::string name = entry.path().filename().string();

            if (name.ends_with(".tmp")) continue;

            chunks.push_back(name);
        }

        send_line(fd, "OK " + std::to_string(chunks.size()));

        for (const auto& chunk_id : chunks) {
            fs::path path = fs::path(config_.storage_dir) / chunk_id;
            send_line(fd, chunk_id + " " + std::to_string(fs::file_size(path)));
        }
    }
};

int main(int argc, char** argv) {
    try {
        Config config = parse_config(argc, argv);

        if (config.node_id.empty()) {
            throw std::runtime_error("Missing --id");
        }

        if (config.port == 0) {
            throw std::runtime_error("Missing --port");
        }

        StorageNode node(config);
        node.start();

    } catch (const std::exception& e) {
        std::cerr << "StorageNode error: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}