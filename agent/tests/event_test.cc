#include "event.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>
#include <string>

#include "record.h"

namespace eventflow {
namespace {

Event detection() {
  return {"detection", 1, 1793520000123456789, R"({"track_id":42,"class":"person"})"};
}

TEST(Event, RoundTripsWithTheStampedAdmissionTime) {
  std::string bytes = encode_event(detection());
  EXPECT_EQ(decode_event(bytes).admitted_time_ns, 0);  // not stamped yet
  stamp_admitted_time(bytes, 1793520000130000000);

  const SpoolEvent decoded = decode_event(bytes);
  EXPECT_EQ(decoded.admitted_time_ns, 1793520000130000000);
  EXPECT_EQ(decoded.event, detection());
}

TEST(Event, LayoutIsFixedByteForByte) {
  // Pins the on-disk format: changing it needs a new format version (contracts.md, Versioning).
  std::string bytes = encode_event({"ab", 0x01020304, 0x0102030405060708, "{}"});
  stamp_admitted_time(bytes, 0x1112131415161718);
  const std::string expected = std::string("\x01", 1) +                   // version
                               "\x18\x17\x16\x15\x14\x13\x12\x11" +      // admitted_time_ns
                               "\x08\x07\x06\x05\x04\x03\x02\x01" +      // event_time_ns
                               "\x04\x03\x02\x01" +                      // schema_version
                               "\x02" + "ab" + "{}";                     // type_len, event_type, payload
  EXPECT_EQ(bytes, expected);
}

TEST(Event, RefusesEventsThatCouldNeverBeSent) {
  Event e = detection();
  e.event_type = "";
  EXPECT_THROW(encode_event(e), std::invalid_argument);
  e.event_type = std::string(kMaxEventTypeBytes + 1, 'a');
  EXPECT_THROW(encode_event(e), std::invalid_argument);
  e.event_type = std::string(kMaxEventTypeBytes, 'a');
  EXPECT_NO_THROW(encode_event(e));

  e = detection();
  e.schema_version = 0;
  EXPECT_THROW(encode_event(e), std::invalid_argument);
  e = detection();
  e.event_time_ns = -1;
  EXPECT_THROW(encode_event(e), std::invalid_argument);
  e = detection();
  e.payload_json = "";
  EXPECT_THROW(encode_event(e), std::invalid_argument);

  // Exactly the largest record payload fits; one more byte doesn't.
  e = detection();
  e.payload_json = std::string(kMaxPayloadBytes - kEventHeaderBytes - e.event_type.size(), 'x');
  EXPECT_EQ(encode_event(e).size(), kMaxPayloadBytes);
  e.payload_json += 'x';
  EXPECT_THROW(encode_event(e), std::invalid_argument);
}

TEST(Event, RejectsMalformedBytes) {
  const std::string good = encode_event(detection());
  EXPECT_THROW(decode_event(good.substr(0, kEventHeaderBytes - 1)), std::runtime_error);  // too short

  std::string wrong_version = good;
  wrong_version[0] = 2;
  EXPECT_THROW(decode_event(wrong_version), std::runtime_error);

  std::string long_type = good;
  long_type[21] = static_cast<char>(200);  // type_len points past the end
  EXPECT_THROW(decode_event(long_type.substr(0, kEventHeaderBytes + 10)), std::runtime_error);
}

}  // namespace
}  // namespace eventflow
