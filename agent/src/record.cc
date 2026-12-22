#include "record.h"

#include <cstring>
#include <stdexcept>

#include "crc32c.h"

namespace eventflow {
namespace {

constexpr size_t kLenOffset = 4;
constexpr size_t kCrcOffset = 8;
constexpr size_t kSeqOffset = 12;  // the checksum covers everything from here to the end of the payload

void store_u32(char* p, uint32_t v) {
  for (unsigned i = 0; i < 4; ++i) p[i] = static_cast<char>((v >> (8 * i)) & 0xFFu);
}

void store_u64(char* p, uint64_t v) {
  for (unsigned i = 0; i < 8; ++i) p[i] = static_cast<char>((v >> (8 * i)) & 0xFFu);
}

uint32_t load_u32(const char* p) {
  uint32_t v = 0;
  for (unsigned i = 0; i < 4; ++i) v |= uint32_t{static_cast<unsigned char>(p[i])} << (8 * i);
  return v;
}

uint64_t load_u64(const char* p) {
  uint64_t v = 0;
  for (unsigned i = 0; i < 8; ++i) v |= uint64_t{static_cast<unsigned char>(p[i])} << (8 * i);
  return v;
}

}  // namespace

void encode_record(uint64_t seq, std::string_view payload, std::string& out) {
  if (payload.size() > kMaxPayloadBytes) throw std::length_error("record payload exceeds kMaxPayloadBytes");
  const size_t start = out.size();
  out.resize(start + kRecordHeaderBytes + payload.size());
  char* p = out.data() + start;
  store_u32(p, kRecordMagic);
  store_u32(p + kLenOffset, static_cast<uint32_t>(payload.size()));
  store_u64(p + kSeqOffset, seq);
  if (!payload.empty()) std::memcpy(p + kRecordHeaderBytes, payload.data(), payload.size());
  store_u32(p + kCrcOffset, crc32c_extend(0, p + kSeqOffset, 8 + payload.size()));
}

ScanResult scan_records(std::string_view data) {
  ScanResult result;
  size_t pos = 0;
  for (;;) {
    const size_t remaining = data.size() - pos;
    const char* p = data.data() + pos;
    if (remaining == 0) {
      result.stop = ScanStop::kEnd;
      break;
    }
    if (remaining < kRecordHeaderBytes) {
      result.stop = ScanStop::kTruncatedHeader;
      break;
    }
    if (load_u32(p) != kRecordMagic) {  // also catches zero-filled tails, which ext4 can leave after power loss
      result.stop = ScanStop::kBadMagic;
      break;
    }
    // Check len before trusting it: a corrupt len must not make us read past the data or allocate gigabytes.
    const uint32_t len = load_u32(p + kLenOffset);
    if (len > kMaxPayloadBytes) {
      result.stop = ScanStop::kBadLength;
      break;
    }
    if (len > remaining - kRecordHeaderBytes) {
      result.stop = ScanStop::kTruncatedPayload;
      break;
    }
    if (crc32c_extend(0, p + kSeqOffset, 8 + size_t{len}) != load_u32(p + kCrcOffset)) {
      result.stop = ScanStop::kBadChecksum;
      break;
    }
    result.records.push_back({load_u64(p + kSeqOffset), std::string(p + kRecordHeaderBytes, len)});
    pos += kRecordHeaderBytes + len;
    result.valid_bytes = pos;
  }
  return result;
}

const char* to_string(ScanStop stop) {
  switch (stop) {
    case ScanStop::kEnd: return "end";
    case ScanStop::kTruncatedHeader: return "truncated_header";
    case ScanStop::kBadMagic: return "bad_magic";
    case ScanStop::kBadLength: return "bad_length";
    case ScanStop::kTruncatedPayload: return "truncated_payload";
    case ScanStop::kBadChecksum: return "bad_checksum";
  }
  return "unknown";
}

}  // namespace eventflow
