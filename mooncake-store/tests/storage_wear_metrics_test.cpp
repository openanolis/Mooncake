#include <glog/logging.h>
#include <gtest/gtest.h>

#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "client_metric.h"
#include "master_metric_manager.h"
#include "storage_backend.h"
#include "storage_wear_metric_test_utils.h"
#include "storage_wear_metric.h"

namespace mooncake::test {

namespace {

bool HasSeries(const std::string& text, const std::string& series) {
    return text.find("\n" + series + "\n") != std::string::npos ||
           text.rfind(series + "\n", 0) == 0;
}

}  // namespace

// The singleton has no reset API, so every test records under unique backend
// labels to keep assertions independent of test order.
TEST(StorageWearMetricTest, RecordsBytesOpsAndSyncsByBackendAndKind) {
    auto& wear = StorageWearMetric::instance();
    wear.record_bytes("unit_wear_a", "payload", 4096);
    wear.record_bytes("unit_wear_a", "record", 12288);
    wear.record_bytes("unit_wear_a", "meta", 256);
    wear.record_bytes("unit_wear_a", "tombstone", 64);
    wear.record_ops("unit_wear_a", "put", 2);
    wear.record_ops("unit_wear_a", "unlink", 1);
    wear.record_ops("unit_wear_a", "chunk", 2);
    wear.record_syncs("unit_wear_a", "data", 3);

    std::string serialized;
    wear.serialize(serialized);

    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_bytes_total{backend=\"unit_wear_a\",kind=\"payload\"} 4096"));
    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_bytes_total{backend=\"unit_wear_a\",kind=\"record\"} 12288"));
    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_bytes_total{backend=\"unit_wear_a\",kind=\"meta\"} 256"));
    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_bytes_total{backend=\"unit_wear_a\",kind=\"tombstone\"} 64"));
    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_ops_total{backend=\"unit_wear_a\",kind=\"put\"} 2"));
    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_ops_total{backend=\"unit_wear_a\",kind=\"unlink\"} 1"));
    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_ops_total{backend=\"unit_wear_a\",kind=\"chunk\"} 2"));
    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_syncs_total{backend=\"unit_wear_a\",kind=\"data\"} 3"));
}

TEST(StorageWearMetricTest, HelpersIgnoreNonPositiveValues) {
    RecordStorageWearBytes("unit_wear_b", "record", 0);
    RecordStorageWearOps("unit_wear_b", "delete", 0);
    RecordStorageWearSyncs("unit_wear_b", "meta", 0);

    std::string serialized;
    StorageWearMetric::instance().serialize(serialized);
    EXPECT_EQ(serialized.find("backend=\"unit_wear_b\""), std::string::npos);
}

TEST(StorageWearMetricTest, ClientMetricSerializesWearCounters) {
    auto& wear = StorageWearMetric::instance();
    wear.record_bytes("unit_wear_client", "payload", 1024);
    wear.record_bytes("unit_wear_client", "record", 8192);

    ClientMetric client_metrics;
    std::string serialized;
    client_metrics.serialize(serialized);

    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_bytes_total{backend=\"unit_wear_client\",kind=\"payload\"} 1024"));
    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_bytes_total{backend=\"unit_wear_client\",kind=\"record\"} 8192"));
}

TEST(StorageWearMetricTest, MasterMetricManagerSerializesWearCounters) {
    auto& wear = StorageWearMetric::instance();
    wear.record_ops("unit_wear_master", "delete", 4);

    const std::string serialized =
        MasterMetricManager::instance().serialize_metrics();

    EXPECT_TRUE(HasSeries(
        serialized,
        "mooncake_store_wear_ops_total{backend=\"unit_wear_master\",kind=\"delete\"} 4"));
}

TEST(StorageWearMetricTest, FileEvictionRecordsUnlink) {
    namespace fs = std::filesystem;
    const fs::path root =
        fs::current_path() / "mooncake_wear_file_eviction";
    fs::remove_all(root);
    fs::create_directories(root);

    StorageBackend backend(root.string(), "", true);
    ASSERT_TRUE(backend.Init(2048).has_value());
    const std::string data(1024, 'X');
    ASSERT_TRUE(
        backend.StoreObject((root / "f1").string(), data, "key_a").has_value());
    ASSERT_TRUE(
        backend.StoreObject((root / "f2").string(), data, "key_b").has_value());

    const int64_t before = ReadStorageWearCounter(
        "mooncake_store_wear_ops_total", "file", "unlink");
    ASSERT_TRUE(
        backend.StoreObject((root / "f3").string(), data, "key_c").has_value());
    EXPECT_EQ(ReadStorageWearCounter("mooncake_store_wear_ops_total", "file",
                                     "unlink") -
                  before,
              1);
    fs::remove_all(root);
}

TEST(StorageWearMetricTest, OffsetRelaxedDestructorRecordsCheckpointSync) {
    namespace fs = std::filesystem;
    const fs::path root =
        fs::current_path() / "mooncake_wear_offset_checkpoint";
    fs::remove_all(root);
    fs::create_directories(root);

    FileStorageConfig config;
    config.storage_filepath = root.string();
    config.storage_backend_type = StorageBackendType::kOffsetAllocator;
    config.total_size_limit = 64 * 1024;
    config.total_keys_limit = 100;
    OffsetAllocatorBackendConfig backend_cfg;
    backend_cfg.persist_mode = OffsetPersistMode::kRelaxed;
    backend_cfg.persist_interval_seconds = 3600;

    const int64_t before = ReadStorageWearCounter(
        "mooncake_store_wear_syncs_total", "offset", "data");
    {
        OffsetAllocatorStorageBackend backend(config, backend_cfg);
        ASSERT_TRUE(backend.Init().has_value());
        std::vector<std::unique_ptr<char[]>> buffers;
        for (const auto& key : {"key_a", "key_b"}) {
            const std::string value(1000, 'a');
            auto buffer = std::make_unique<char[]>(value.size());
            std::memcpy(buffer.get(), value.data(), value.size());
            std::unordered_map<std::string, std::vector<Slice>> batch;
            batch.emplace(key, std::vector<Slice>{
                                   Slice{buffer.get(), value.size()}});
            buffers.push_back(std::move(buffer));
            ASSERT_TRUE(backend
                            .BatchOffload(
                                batch,
                                [](const std::vector<std::string>&,
                                   std::vector<StorageObjectMetadata>&) {
                                    return ErrorCode::OK;
                                },
                                nullptr)
                            .has_value());
        }
    }
    EXPECT_EQ(ReadStorageWearCounter("mooncake_store_wear_syncs_total",
                                     "offset", "data") -
                  before,
              1);
    fs::remove_all(root);
}

}  // namespace mooncake::test
