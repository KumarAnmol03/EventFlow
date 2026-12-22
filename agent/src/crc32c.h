#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace eventflow {

// CRC-32C (Castagnoli), the checksum used by iSCSI, ext4 and LevelDB. Chosen over plain CRC-32 because it detects
// more error patterns, and modern CPUs (SSE4.2, ARMv8) can compute it in hardware if we ever need the speed.
//
// Pass the previous result as `crc` to checksum data that arrives in pieces:
//   crc32c_extend(crc32c_extend(0, a), b) == crc32c(a + b)
uint32_t crc32c_extend(uint32_t crc, const void* data, size_t n);

inline uint32_t crc32c(std::string_view data) { return crc32c_extend(0, data.data(), data.size()); }

}  // namespace eventflow
