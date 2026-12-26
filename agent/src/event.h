#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace eventflow {

// One event as a producer hands it to the agent: the envelope minus the fields the agent assigns
// (source_id from config, spool_epoch from `meta`, seq at admission, admitted_time_ns at admission).
struct Event {
  std::string event_type;     // 1–64 chars; the server checks the full pattern (contracts.md §1)
  uint32_t schema_version = 1;
  int64_t event_time_ns = 0;  // when it happened, source clock, Unix epoch ns, >= 0
  // One JSON object, already serialized. The sender copies it into the request byte for byte, so it must be valid
  // JSON: a malformed one would make the whole batch a 400.
  std::string payload_json;

  bool operator==(const Event& o) const {
    return event_type == o.event_type && schema_version == o.schema_version && event_time_ns == o.event_time_ns &&
           payload_json == o.payload_json;
  }
};

struct SpoolEvent {
  int64_t admitted_time_ns = 0;
  Event event;
};

// The payload of one spool record, format v1, little-endian (docs/contracts.md §4):
//
//   | version u8 = 1 | admitted_time_ns i64 | event_time_ns i64 | schema_version u32 | type_len u8 | event_type |
//   | payload_json (the rest) |
//
// Everything a resend needs is on disk, so every resend of a seq carries exactly the same event.
inline constexpr uint8_t kEventFormatVersion = 1;
inline constexpr size_t kEventHeaderBytes = 22;
inline constexpr size_t kMaxEventTypeBytes = 64;

// Encodes `event` with admitted_time_ns = 0; the writer thread stamps the real time just before the write.
// Throws std::invalid_argument for an event that could never be sent (empty or too long type, schema_version 0,
// negative event time, empty payload, or larger than a spool record allows).
std::string encode_event(const Event& event);

// Overwrites the admitted_time_ns field of an encoded event.
void stamp_admitted_time(std::string& encoded, int64_t admitted_time_ns);

// Throws std::runtime_error if `bytes` isn't a well-formed v1 event.
SpoolEvent decode_event(std::string_view bytes);

}  // namespace eventflow
