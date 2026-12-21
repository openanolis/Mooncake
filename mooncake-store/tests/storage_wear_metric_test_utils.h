#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "storage_wear_metric.h"

namespace mooncake {

inline int64_t ReadStorageWearCounter(std::string_view metric,
                                      std::string_view backend,
                                      std::string_view kind) {
    std::string serialized;
    StorageWearMetric::instance().serialize(serialized);
    const std::string prefix = std::string(metric) + "{backend=\"" +
                               std::string(backend) + "\",kind=\"" +
                               std::string(kind) + "\"} ";
    const size_t pos = serialized.find(prefix);
    if (pos == std::string::npos) return 0;
    const size_t value_start = pos + prefix.size();
    const size_t value_end = serialized.find('\n', value_start);
    return std::stoll(
        serialized.substr(value_start, value_end - value_start));
}

}  // namespace mooncake
