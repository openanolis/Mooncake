#include "storage_wear_metric.h"

namespace mooncake {

StorageWearMetric& StorageWearMetric::instance() {
    static StorageWearMetric metric;
    return metric;
}

StorageWearMetric::StorageWearMetric()
    : bytes_("mooncake_store_wear_bytes_total",
             "Bytes submitted to storage by backend and kind. payload is "
             "logical value bytes; record is bytes submitted for payload "
             "records; meta and tombstone are additional writes.",
             {}, {"backend", "kind"}),
      ops_("mooncake_store_wear_ops_total",
           "Storage put, delete, unlink, prealloc and spool chunk operations "
           "by backend and kind.",
           {}, {"backend", "kind"}),
      syncs_("mooncake_store_wear_syncs_total",
             "Durable sync/flush operations by backend and kind.",
             {}, {"backend", "kind"}) {}

void StorageWearMetric::record_bytes(const std::string& backend,
                                     const std::string& kind, int64_t bytes) {
    bytes_.inc({backend, kind}, bytes);
}

void StorageWearMetric::record_ops(const std::string& backend,
                                   const std::string& kind, int64_t count) {
    ops_.inc({backend, kind}, count);
}

void StorageWearMetric::record_syncs(const std::string& backend,
                                     const std::string& kind, int64_t count) {
    syncs_.inc({backend, kind}, count);
}

void StorageWearMetric::serialize(std::string& str) {
    bytes_.serialize(str);
    ops_.serialize(str);
    syncs_.serialize(str);
}

}  // namespace mooncake
