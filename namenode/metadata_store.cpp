#include "metadata_store.h"

#include <chrono>
#include <stdexcept>

static std::int64_t now_seconds() {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

MetadataStore::MetadataStore(const std::string& db_path) {
    if (sqlite3_open(db_path.c_str(), &db_) != SQLITE_OK) {
        throw std::runtime_error("Failed to open SQLite database");
    }

    init_schema();
}

MetadataStore::~MetadataStore() {
    if (db_) {
        sqlite3_close(db_);
    }
}

void MetadataStore::exec(const std::string& sql) {
    char* err = nullptr;

    if (sqlite3_exec(db_, sql.c_str(), nullptr, nullptr, &err) != SQLITE_OK) {
        std::string msg = err ? err : "SQLite error";
        sqlite3_free(err);
        throw std::runtime_error(msg);
    }
}

void MetadataStore::init_schema() {
    exec(R"(
        PRAGMA foreign_keys = ON;

        CREATE TABLE IF NOT EXISTS files (
            path TEXT PRIMARY KEY,
            size INTEGER NOT NULL,
            created_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS chunks (
            chunk_id TEXT PRIMARY KEY,
            file_path TEXT NOT NULL,
            chunk_index INTEGER NOT NULL,
            size INTEGER NOT NULL,
            checksum INTEGER NOT NULL,
            FOREIGN KEY(file_path) REFERENCES files(path) ON DELETE CASCADE
        );

        CREATE TABLE IF NOT EXISTS datanodes (
            node_id TEXT PRIMARY KEY,
            address TEXT NOT NULL,
            port INTEGER NOT NULL,
            last_heartbeat INTEGER NOT NULL,
            alive INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS replicas (
            chunk_id TEXT NOT NULL,
            node_id TEXT NOT NULL,
            PRIMARY KEY(chunk_id, node_id),
            FOREIGN KEY(chunk_id) REFERENCES chunks(chunk_id) ON DELETE CASCADE,
            FOREIGN KEY(node_id) REFERENCES datanodes(node_id) ON DELETE CASCADE
        );
    )");
}

void MetadataStore::upsert_datanode(
    const std::string& node_id,
    const std::string& address,
    int port
) {
    const char* sql = R"(
        INSERT INTO datanodes(node_id, address, port, last_heartbeat, alive)
        VALUES (?, ?, ?, ?, 1)
        ON CONFLICT(node_id)
        DO UPDATE SET
            address = excluded.address,
            port = excluded.port,
            last_heartbeat = excluded.last_heartbeat,
            alive = 1;
    )";

    sqlite3_stmt* stmt = nullptr;
    sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr);

    sqlite3_bind_text(stmt, 1, node_id.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_text(stmt, 2, address.c_str(), -1, SQLITE_TRANSIENT);
    sqlite3_bind_int(stmt, 3, port);
    sqlite3_bind_int64(stmt, 4, now_seconds());

    if (sqlite3_step(stmt) != SQLITE_DONE) {
        sqlite3_finalize(stmt);
        throw std::runtime_error("Failed to upsert datanode");
    }

    sqlite3_finalize(stmt);
}

std::vector<DataNodeInfo> MetadataStore::list_alive_datanodes() {
    const char* sql = R"(
        SELECT node_id, address, port, last_heartbeat, alive
        FROM datanodes
        WHERE alive = 1
        ORDER BY node_id;
    )";

    sqlite3_stmt* stmt = nullptr;
    sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr);

    std::vector<DataNodeInfo> nodes;

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        DataNodeInfo node;
        node.node_id = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
        node.address = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
        node.port = sqlite3_column_int(stmt, 2);
        node.last_heartbeat = sqlite3_column_int64(stmt, 3);
        node.alive = sqlite3_column_int(stmt, 4) == 1;
        nodes.push_back(node);
    }

    sqlite3_finalize(stmt);
    return nodes;
}

void MetadataStore::create_file(
    const std::string& path,
    std::uint64_t size,
    const std::vector<ChunkMeta>& chunks
) {
    exec("BEGIN TRANSACTION;");

    try {
        sqlite3_stmt* stmt = nullptr;

        sqlite3_prepare_v2(
            db_,
            "INSERT INTO files(path, size, created_at) VALUES (?, ?, ?);",
            -1,
            &stmt,
            nullptr
        );

        sqlite3_bind_text(stmt, 1, path.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_int64(stmt, 2, static_cast<sqlite3_int64>(size));
        sqlite3_bind_int64(stmt, 3, now_seconds());

        if (sqlite3_step(stmt) != SQLITE_DONE) {
            sqlite3_finalize(stmt);
            throw std::runtime_error("Failed to insert file");
        }

        sqlite3_finalize(stmt);

        for (const auto& chunk : chunks) {
            sqlite3_prepare_v2(
                db_,
                R"(
                    INSERT INTO chunks(chunk_id, file_path, chunk_index, size, checksum)
                    VALUES (?, ?, ?, ?, ?);
                )",
                -1,
                &stmt,
                nullptr
            );

            sqlite3_bind_text(stmt, 1, chunk.chunk_id.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_text(stmt, 2, path.c_str(), -1, SQLITE_TRANSIENT);
            sqlite3_bind_int(stmt, 3, chunk.chunk_index);
            sqlite3_bind_int64(stmt, 4, static_cast<sqlite3_int64>(chunk.size));
            sqlite3_bind_int64(stmt, 5, chunk.checksum);

            if (sqlite3_step(stmt) != SQLITE_DONE) {
                sqlite3_finalize(stmt);
                throw std::runtime_error("Failed to insert chunk");
            }

            sqlite3_finalize(stmt);

            for (const auto& replica : chunk.replicas) {
                sqlite3_prepare_v2(
                    db_,
                    "INSERT INTO replicas(chunk_id, node_id) VALUES (?, ?);",
                    -1,
                    &stmt,
                    nullptr
                );

                sqlite3_bind_text(stmt, 1, chunk.chunk_id.c_str(), -1, SQLITE_TRANSIENT);
                sqlite3_bind_text(stmt, 2, replica.node_id.c_str(), -1, SQLITE_TRANSIENT);

                if (sqlite3_step(stmt) != SQLITE_DONE) {
                    sqlite3_finalize(stmt);
                    throw std::runtime_error("Failed to insert replica");
                }

                sqlite3_finalize(stmt);
            }
        }

        exec("COMMIT;");
    } catch (...) {
        exec("ROLLBACK;");
        throw;
    }
}

FileMeta MetadataStore::get_file(const std::string& path) {
    FileMeta file;
    file.path = path;

    sqlite3_stmt* stmt = nullptr;

    sqlite3_prepare_v2(
        db_,
        "SELECT size FROM files WHERE path = ?;",
        -1,
        &stmt,
        nullptr
    );

    sqlite3_bind_text(stmt, 1, path.c_str(), -1, SQLITE_TRANSIENT);

    if (sqlite3_step(stmt) != SQLITE_ROW) {
        sqlite3_finalize(stmt);
        throw std::runtime_error("File not found");
    }

    file.size = sqlite3_column_int64(stmt, 0);
    sqlite3_finalize(stmt);

    sqlite3_prepare_v2(
        db_,
        R"(
            SELECT chunk_id, chunk_index, size, checksum
            FROM chunks
            WHERE file_path = ?
            ORDER BY chunk_index;
        )",
        -1,
        &stmt,
        nullptr
    );

    sqlite3_bind_text(stmt, 1, path.c_str(), -1, SQLITE_TRANSIENT);

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        ChunkMeta chunk;
        chunk.chunk_id = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
        chunk.chunk_index = sqlite3_column_int(stmt, 1);
        chunk.size = sqlite3_column_int64(stmt, 2);
        chunk.checksum = static_cast<std::uint32_t>(sqlite3_column_int64(stmt, 3));
        file.chunks.push_back(chunk);
    }

    sqlite3_finalize(stmt);

    for (auto& chunk : file.chunks) {
        sqlite3_prepare_v2(
            db_,
            R"(
                SELECT r.chunk_id, d.node_id, d.address, d.port
                FROM replicas r
                JOIN datanodes d ON r.node_id = d.node_id
                WHERE r.chunk_id = ? AND d.alive = 1;
            )",
            -1,
            &stmt,
            nullptr
        );

        sqlite3_bind_text(stmt, 1, chunk.chunk_id.c_str(), -1, SQLITE_TRANSIENT);

        while (sqlite3_step(stmt) == SQLITE_ROW) {
            ReplicaInfo replica;
            replica.chunk_id = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0));
            replica.node_id = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1));
            replica.address = reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2));
            replica.port = sqlite3_column_int(stmt, 3);
            chunk.replicas.push_back(replica);
        }

        sqlite3_finalize(stmt);
    }

    return file;
}

std::vector<std::string> MetadataStore::list_files(const std::string& prefix) {
    const char* sql = R"(
        SELECT path
        FROM files
        WHERE path LIKE ?
        ORDER BY path;
    )";

    sqlite3_stmt* stmt = nullptr;
    sqlite3_prepare_v2(db_, sql, -1, &stmt, nullptr);

    std::string pattern = prefix + "%";
    sqlite3_bind_text(stmt, 1, pattern.c_str(), -1, SQLITE_TRANSIENT);

    std::vector<std::string> files;

    while (sqlite3_step(stmt) == SQLITE_ROW) {
        files.emplace_back(reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0)));
    }

    sqlite3_finalize(stmt);
    return files;
}

void MetadataStore::delete_file(const std::string& path) {
    sqlite3_stmt* stmt = nullptr;

    sqlite3_prepare_v2(
        db_,
        "DELETE FROM files WHERE path = ?;",
        -1,
        &stmt,
        nullptr
    );

    sqlite3_bind_text(stmt, 1, path.c_str(), -1, SQLITE_TRANSIENT);

    if (sqlite3_step(stmt) != SQLITE_DONE) {
        sqlite3_finalize(stmt);
        throw std::runtime_error("Failed to delete file");
    }

    sqlite3_finalize(stmt);
}