#include "chunk.h"

#include <chrono>
#include <fstream>
#include <random>
#include <sstream>
#include <stdexcept>
#include <utility>

std::string generate_chunk_id(const std::string& file_path, int chunk_index) {
    auto now = std::chrono::high_resolution_clock::now()
                   .time_since_epoch()
                   .count();

    std::random_device rd;

    std::ostringstream oss;
    oss << "chunk_"
        << std::hash<std::string>{}(file_path)
        << "_"
        << chunk_index
        << "_"
        << now
        << "_"
        << rd();

    return oss.str();
}

uint32_t checksum_crc32(const std::vector<char>& data) {
    uint32_t crc = 0xFFFFFFFF;

    for (unsigned char byte : data) {
        crc ^= byte;

        for (int i = 0; i < 8; ++i) {
            if (crc & 1) {
                crc = (crc >> 1) ^ 0xEDB88320;
            } else {
                crc >>= 1;
            }
        }
    }

    return crc ^ 0xFFFFFFFF;
}

std::vector<Chunk> split_file_into_chunks(
    const std::filesystem::path& file_path,
    std::size_t chunk_size
) {
    if (chunk_size == 0) {
        throw std::runtime_error("chunk_size cannot be zero");
    }

    std::ifstream input(file_path, std::ios::binary);

    if (!input) {
        throw std::runtime_error("Failed to open file: " + file_path.string());
    }

    std::vector<Chunk> chunks;
    int index = 0;

    while (input) {
        std::vector<char> buffer(chunk_size);
        input.read(buffer.data(), static_cast<std::streamsize>(chunk_size));

        std::streamsize bytes_read = input.gcount();

        if (bytes_read <= 0) {
            break;
        }

        buffer.resize(static_cast<std::size_t>(bytes_read));

        Chunk chunk;
        chunk.index = index;
        chunk.chunk_id = generate_chunk_id(file_path.string(), index);
        chunk.data = std::move(buffer);
        chunk.checksum = checksum_crc32(chunk.data);

        chunks.push_back(std::move(chunk));
        ++index;
    }

    return chunks;
}

void write_chunk_to_disk(
    const std::filesystem::path& storage_dir,
    const Chunk& chunk
) {
    std::filesystem::create_directories(storage_dir);

    auto final_path = storage_dir / chunk.chunk_id;
    auto temp_path = storage_dir / (chunk.chunk_id + ".tmp");

    std::ofstream output(temp_path, std::ios::binary);

    if (!output) {
        throw std::runtime_error("Failed to write chunk: " + temp_path.string());
    }

    output.write(chunk.data.data(), static_cast<std::streamsize>(chunk.data.size()));
    output.close();

    if (!output) {
        throw std::runtime_error("Failed while writing chunk: " + temp_path.string());
    }

    std::filesystem::rename(temp_path, final_path);
}

Chunk read_chunk_from_disk(
    const std::filesystem::path& storage_dir,
    const std::string& chunk_id,
    int index
) {
    auto path = storage_dir / chunk_id;

    std::ifstream input(path, std::ios::binary);

    if (!input) {
        throw std::runtime_error("Failed to read chunk: " + path.string());
    }

    std::vector<char> data{
        std::istreambuf_iterator<char>(input),
        std::istreambuf_iterator<char>()
    };

    Chunk chunk;
    chunk.chunk_id = chunk_id;
    chunk.index = index;
    chunk.data = std::move(data);
    chunk.checksum = checksum_crc32(chunk.data);

    return chunk;
}