#include "event.h"

#include <stdexcept>

#include "bytes.h"
#include "record.h"

namespace eventflow {
namespace {

constexpr size_t kAdmittedOffset = 1;
constexpr size_t kEventTimeOffset = 9;
constexpr size_t kSchemaOffset = 17;
constexpr size_t kTypeLenOffset = 21;

}  // namespace

std::string encode_event(const Event& event) {
  const auto bad = [](const char* why) { return std::invalid_argument(std::string("invalid event: ") + why); };
  if (event.event_type.empty() || event.event_type.size() > kMaxEventTypeBytes) throw bad("event_type length");
  if (event.schema_version == 0) throw bad("schema_version must be >= 1");
  if (event.event_time_ns < 0) throw bad("event_time_ns must be >= 0");
  if (event.payload_json.empty()) throw bad("empty payload");
  const size_t size = kEventHeaderBytes + event.event_type.size() + event.payload_json.size();
  if (size > kMaxPayloadBytes) throw bad("larger than a spool record allows");

  std::string out(kEventHeaderBytes, '\0');
  out[0] = static_cast<char>(kEventFormatVersion);
  store_le(out.data() + kEventTimeOffset, static_cast<uint64_t>(event.event_time_ns));
  store_le(out.data() + kSchemaOffset, event.schema_version);
  out[kTypeLenOffset] = static_cast<char>(event.event_type.size());
  out.reserve(size);
  out += event.event_type;
  out += event.payload_json;
  return out;
}

void stamp_admitted_time(std::string& encoded, int64_t admitted_time_ns) {
  if (encoded.size() < kEventHeaderBytes) throw std::invalid_argument("not an encoded event");
  store_le(encoded.data() + kAdmittedOffset, static_cast<uint64_t>(admitted_time_ns));
}

SpoolEvent decode_event(std::string_view bytes) {
  const auto bad = [](const char* why) { return std::runtime_error(std::string("malformed spool event: ") + why); };
  if (bytes.size() < kEventHeaderBytes) throw bad("too short");
  if (static_cast<uint8_t>(bytes[0]) != kEventFormatVersion) throw bad("unknown format version");
  const size_t type_len = static_cast<uint8_t>(bytes[kTypeLenOffset]);
  if (type_len == 0 || bytes.size() < kEventHeaderBytes + type_len) throw bad("bad event_type length");

  SpoolEvent out;
  out.admitted_time_ns = static_cast<int64_t>(load_le<uint64_t>(bytes.data() + kAdmittedOffset));
  out.event.event_time_ns = static_cast<int64_t>(load_le<uint64_t>(bytes.data() + kEventTimeOffset));
  out.event.schema_version = load_le<uint32_t>(bytes.data() + kSchemaOffset);
  out.event.event_type = std::string(bytes.substr(kEventHeaderBytes, type_len));
  out.event.payload_json = std::string(bytes.substr(kEventHeaderBytes + type_len));
  return out;
}

}  // namespace eventflow
