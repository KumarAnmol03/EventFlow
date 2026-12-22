#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace eventflow {

// One spool record on disk, little-endian (docs/contracts.md §4):
//
//   | magic u32 | len u32 | crc32c u32 | seq u64 | payload (len bytes) |
//
// crc32c covers seq ‖ payload. Fields are written byte by byte, never by copying a struct, so the layout doesn't
// depend on the compiler's padding or the CPU's byte order.
inline constexpr uint32_t kRecordMagic = 0x31524645;  // the bytes "EFR1" on disk
inline constexpr size_t kRecordHeaderBytes = 20;
inline constexpr uint32_t kMaxPayloadBytes = 1u << 20;  // 1 MiB; a larger len can only mean corruption

struct Record {
  uint64_t seq;
  std::string payload;

  bool operator==(const Record& other) const { return seq == other.seq && payload == other.payload; }
};

// Appends the encoded record to `out`. Throws std::length_error if the payload is over kMaxPayloadBytes.
void encode_record(uint64_t seq, std::string_view payload, std::string& out);

// Why a scan stopped. Anything but kEnd means the bytes from `valid_bytes` onwards are a torn or corrupt tail.
enum class ScanStop { kEnd, kTruncatedHeader, kBadMagic, kBadLength, kTruncatedPayload, kBadChecksum };

const char* to_string(ScanStop stop);

struct ScanResult {
  std::vector<Record> records;  // every whole, valid record before the stop point
  size_t valid_bytes = 0;       // total size of those records
  ScanStop stop = ScanStop::kEnd;
};

// Parses records from the start of `data`, stopping at the first incomplete or corrupt one.
// Never returns a record whose checksum doesn't match.
ScanResult scan_records(std::string_view data);

}  // namespace eventflow
