#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

struct Chunk {
    std::string chunk_id;
    int index = 0;
    std::vector<char> data;
    uint32_t checksum = 0;
};

std::string generate_chunk_id(const std::string& file_path, int chunk_index);

uint32_t checksum_crc32(const std::vector<char>& data);

std::vector<Chunk> split_file_into_chunks(
    const std::filesystem::path& file_path,
    std::size_t chunk_size
);

void write_chunk_to_disk(
    const std::filesystem::path& storage_dir,
    const Chunk& chunk
);

Chunk read_chunk_from_disk(
    const std::filesystem::path& storage_dir,
    const std::string& chunk_id,
    int index = 0
);