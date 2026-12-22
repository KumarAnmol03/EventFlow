#include "record.h"

#include <gtest/gtest.h>

#include <stdexcept>
#include <string>
#include <vector>

#include "crc32c.h"
#include "test_util.h"

namespace eventflow {
namespace {

const std::vector<Record> kRecords = {
    {1, R"({"track_id":42,"class":"person"})"},
    {2, ""},  // empty payloads are legal
    {3, std::string(300, 'x')},
    {4, std::string("bin\0ary", 7)},
};

std::string encode_all(const std::vector<Record>& records, std::vector<size_t>* ends = nullptr) {
  std::string out;
  for (const auto& r : records) {
    encode_record(r.seq, r.payload, out);
    if (ends) ends->push_back(out.size());
  }
  return out;
}

TEST(Record, RoundTrips) {
  const std::string bytes = encode_all(kRecords);
  const ScanResult scan = scan_records(bytes);
  EXPECT_EQ(scan.records, kRecords);
  EXPECT_EQ(scan.valid_bytes, bytes.size());
  EXPECT_EQ(scan.stop, ScanStop::kEnd);
}

// Pins the on-disk layout from docs/contracts.md §4, byte by byte.
TEST(Record, LayoutMatchesContract) {
  std::string bytes;
  encode_record(0x0102030405060708, "hi", bytes);
  ASSERT_EQ(bytes.size(), kRecordHeaderBytes + 2);
  EXPECT_EQ(bytes.substr(0, 4), "EFR1");                          // magic
  EXPECT_EQ(bytes.substr(4, 4), std::string("\x02\0\0\0", 4));   // len, little-endian
  EXPECT_EQ(bytes.substr(12, 8), "\x08\x07\x06\x05\x04\x03\x02\x01");  // seq, little-endian
  EXPECT_EQ(bytes.substr(20), "hi");                              // payload
  std::string crc;
  for (int i = 0; i < 4; ++i) crc.push_back(static_cast<char>((crc32c(bytes.substr(12)) >> (8 * i)) & 0xFF));
  EXPECT_EQ(bytes.substr(8, 4), crc);  // crc32c over seq ‖ payload
}

TEST(Record, EmptyInputIsACleanEnd) {
  const ScanResult scan = scan_records("");
  EXPECT_TRUE(scan.records.empty());
  EXPECT_EQ(scan.stop, ScanStop::kEnd);
}

TEST(Record, EncodeRefusesOversizedPayload) {
  std::string out;
  EXPECT_THROW(encode_record(1, std::string(kMaxPayloadBytes + 1, 'x'), out), std::length_error);
  EXPECT_TRUE(out.empty());
}

// A corrupt len of ~4 GiB must be reported, not trusted (no huge allocation, no read past the end).
TEST(Record, ImpossibleLengthIsCorruption) {
  std::string bytes = encode_all({{1, "ok"}});
  const size_t second = bytes.size();
  encode_record(2, "next", bytes);
  for (size_t i = 4; i < 8; ++i) bytes[second + i] = '\xFF';
  const ScanResult scan = scan_records(bytes);
  EXPECT_EQ(scan.records.size(), 1u);
  EXPECT_EQ(scan.valid_bytes, second);
  EXPECT_EQ(scan.stop, ScanStop::kBadLength);
}

// After a power cut, ext4 can leave the file longer than the data that reached the disk, padded with zeros.
TEST(Record, ZeroFilledTailIsCut) {
  const std::string valid = encode_all(kRecords);
  const ScanResult scan = scan_records(valid + std::string(4096, '\0'));
  EXPECT_EQ(scan.records, kRecords);
  EXPECT_EQ(scan.valid_bytes, valid.size());
  EXPECT_EQ(scan.stop, ScanStop::kBadMagic);
}

// Flip each bit of the file, one at a time. Every record before the damaged one must come back intact, and
// the damaged record and everything after it must not come back at all.
TEST(Record, FlippedBitAnywhereIsNeverReturned) {
  std::vector<size_t> ends;
  const std::string bytes = encode_all(kRecords, &ends);
  for (size_t i = 0; i < bytes.size(); ++i) {
    size_t damaged = 0;  // index of the record that contains byte i
    while (ends[damaged] <= i) ++damaged;
    const std::vector<Record> expected(kRecords.begin(), kRecords.begin() + static_cast<long>(damaged));
    for (int bit = 0; bit < 8; ++bit) {
      std::string corrupt = bytes;
      corrupt[i] = static_cast<char>(corrupt[i] ^ (1 << bit));
      const ScanResult scan = scan_records(corrupt);
      ASSERT_EQ(scan.records, expected) << "byte " << i << " bit " << bit;
      ASSERT_NE(scan.stop, ScanStop::kEnd) << "byte " << i << " bit " << bit;
    }
  }
}

}  // namespace
}  // namespace eventflow
