#pragma once

#include <cstdint>
#include <string>

#include "hybrid_metric.h"

namespace mooncake {

// Process-wide accounting of the bytes, operations and durable syncs that
// storage backends submit to disk, labelled by backend and kind.
//
// Reading the numbers:
//   write amplification = bytes{kind="record"} / bytes{kind="payload"}
//   delete/meta wear    = bytes{kind="meta"|"tombstone"} plus
//                         ops{kind="delete"|"unlink"|"chunk"}
//   capacity reservation = ops{kind="prealloc"}
//   durability cost     = syncs_total
//
// Backends: bucket and offset (local SSD), file (local file-per-key),
// dfs_bucket and dfs_shard (distributed filesystem), s3/oss/kvcs-lowlevel
// (object storage adapters), nvme_kv, cold_journal and spool. The client and
// the master each serialize this process-local singleton so every process
// reports the I/O it performs itself. Counters cover successful host-visible
// submissions and do not include adapter-level retries, provider-internal
// retries, compaction or device GC. For nvme_kv, put counts logical objects
// while delete counts physical keys (root and chunks).
class StorageWearMetric {
   public:
    static StorageWearMetric& instance();

    StorageWearMetric(const StorageWearMetric&) = delete;
    StorageWearMetric& operator=(const StorageWearMetric&) = delete;

    void record_bytes(const std::string& backend, const std::string& kind,
                      int64_t bytes);
    void record_ops(const std::string& backend, const std::string& kind,
                    int64_t count = 1);
    void record_syncs(const std::string& backend, const std::string& kind,
                      int64_t count = 1);

    void serialize(std::string& str);

   private:
    StorageWearMetric();

    ylt::metric::hybrid_counter_2t bytes_;
    ylt::metric::hybrid_counter_2t ops_;
    ylt::metric::hybrid_counter_2t syncs_;
};

inline void RecordStorageWearBytes(const char* backend, const char* kind,
                                   int64_t bytes) {
    if (bytes > 0) {
        StorageWearMetric::instance().record_bytes(backend, kind, bytes);
    }
}

inline void RecordStorageWearOps(const char* backend, const char* kind,
                                 int64_t count = 1) {
    if (count > 0) {
        StorageWearMetric::instance().record_ops(backend, kind, count);
    }
}

inline void RecordStorageWearSyncs(const char* backend, const char* kind,
                                   int64_t count = 1) {
    if (count > 0) {
        StorageWearMetric::instance().record_syncs(backend, kind, count);
    }
}

}  // namespace mooncake
