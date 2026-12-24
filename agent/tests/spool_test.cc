#include "spool.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "test_util.h"

namespace eventflow {
namespace {

namespace fs = std::filesystem;

std::vector<std::string> events(size_t n, size_t start = 1) {
  std::vector<std::string> out;
  for (size_t i = 0; i < n; ++i) out.push_back("event-" + std::to_string(start + i));
  return out;
}

std::vector<uint64_t> seqs_of(const std::vector<Record>& records) {
  std::vector<uint64_t> out;
  for (const auto& r : records) out.push_back(r.seq);
  return out;
}

std::vector<uint64_t> range(uint64_t first, uint64_t last) {
  std::vector<uint64_t> out;
  for (uint64_t s = first; s <= last; ++s) out.push_back(s);
  return out;
}

std::vector<std::string> files_in(const std::string& dir) {
  std::vector<std::string> names;
  for (const auto& e : fs::directory_iterator(dir)) names.push_back(e.path().filename().string());
  std::sort(names.begin(), names.end());
  return names;
}

void append_raw(const std::string& path, const std::string& bytes) {
  std::ofstream(path, std::ios::binary | std::ios::app) << bytes;
}

// Each "event-N" record is 27 bytes (20 header + 7 payload), so a 64-byte limit puts 2 records in each segment.
SpoolOptions small_segments() {
  SpoolOptions o;
  o.max_segment_bytes = 64;
  return o;
}

TEST(Spool, FreshDirectoryGetsARandomEpochThatSurvivesRestart) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  uint64_t epoch = 0;
  {
    Spool spool(dir);
    EXPECT_TRUE(spool.recovery().created);
    epoch = spool.epoch();
    EXPECT_GE(epoch, 1u);
    EXPECT_LE(epoch, uint64_t{INT64_MAX});
    EXPECT_EQ(spool.next_seq(), 1u);
    EXPECT_EQ(spool.committed_seq(), 0u);
  }
  Spool again(dir);
  EXPECT_FALSE(again.recovery().created);
  EXPECT_EQ(again.epoch(), epoch);
}

TEST(Spool, EachNewSpoolGetsItsOwnEpoch) {
  TempDir tmp;
  EXPECT_NE(Spool(tmp.file("a")).epoch(), Spool(tmp.file("b")).epoch());
}

TEST(Spool, SeqsAreConsecutiveAcrossBatchesAndRestarts) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir);
    EXPECT_EQ(spool.append(events(3)).first_seq, 1u);
    EXPECT_EQ(spool.append(events(2, 4)).first_seq, 4u);
  }
  Spool spool(dir);
  EXPECT_EQ(spool.next_seq(), 6u);
  const auto records = spool.read(1, 100);
  EXPECT_EQ(seqs_of(records), range(1, 5));
  EXPECT_EQ(records.at(4).payload, "event-5");
  EXPECT_EQ(spool.append(events(1, 6)).first_seq, 6u);
}

TEST(Spool, RotatesSegmentsAndReadsAcrossThem) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir, small_segments());
    for (size_t i = 1; i <= 10; ++i) spool.append(events(1, i));
  }
  EXPECT_EQ(files_in(dir), (std::vector<std::string>{"meta", "seg-1.log", "seg-3.log", "seg-5.log", "seg-7.log",
                                                     "seg-9.log"}));
  Spool spool(dir, small_segments());
  EXPECT_EQ(seqs_of(spool.read(1, 100)), range(1, 10));
  EXPECT_EQ(seqs_of(spool.read(4, 3)), range(4, 6));  // starts mid-segment, stops at max_records
}

TEST(Spool, CommitIsDurableAndDeletesConfirmedSegments) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir, small_segments());
    for (size_t i = 1; i <= 10; ++i) spool.append(events(1, i));
    spool.commit(4);  // seg-1 (1-2) and seg-3 (3-4) are now fully confirmed
  }
  EXPECT_EQ(files_in(dir),
            (std::vector<std::string>{"committed", "meta", "seg-5.log", "seg-7.log", "seg-9.log"}));
  Spool spool(dir, small_segments());
  EXPECT_EQ(spool.committed_seq(), 4u);
  EXPECT_EQ(seqs_of(spool.read(5, 100)), range(5, 10));
  EXPECT_EQ(spool.next_seq(), 11u);
}

TEST(Spool, KeepsTheActiveSegmentEvenWhenFullyConfirmed) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir);
    spool.append(events(3));
    spool.commit(3);
  }
  EXPECT_TRUE(fs::exists(dir + "/seg-1.log"));
  Spool spool(dir);
  EXPECT_EQ(spool.append(events(1, 4)).first_seq, 4u);
}

TEST(Spool, CommitNeverMovesBackwardOrPastWhatWasAdmitted) {
  TempDir tmp;
  Spool spool(tmp.file("spool"));
  spool.append(events(5));
  spool.commit(3);
  spool.commit(2);  // a late, stale confirmation
  EXPECT_EQ(spool.committed_seq(), 3u);
  EXPECT_THROW(spool.commit(6), std::invalid_argument);
  spool.commit(5);
  EXPECT_EQ(spool.committed_seq(), 5u);
}

// Crash in the middle of writing seq 4: half its bytes reached the file.
TEST(Spool, TornTailIsCutAndSeqsContinue) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  { Spool(dir).append(events(3)); }
  std::string half;
  encode_record(4, "half-written", half);
  half.resize(half.size() / 2);
  append_raw(dir + "/seg-1.log", half);

  Spool spool(dir);
  EXPECT_EQ(spool.recovery().truncated_bytes, half.size());
  EXPECT_TRUE(spool.recovery().lost_seq_ranges.empty());  // seq 4 was never admitted, so nothing was lost
  EXPECT_EQ(spool.next_seq(), 4u);
  EXPECT_EQ(spool.append(events(1, 4)).first_seq, 4u);
  EXPECT_EQ(seqs_of(spool.read(1, 100)), range(1, 4));
}

// Crash after creating the next segment file, before its first record was written.
TEST(Spool, EmptySegmentFromACrashedRotationIsRemoved) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  { Spool(dir).append(events(3)); }
  write_file(dir + "/seg-4.log", "");

  Spool spool(dir);
  EXPECT_EQ(spool.recovery().segments_deleted, 1u);
  EXPECT_EQ(spool.next_seq(), 4u);
  EXPECT_EQ(spool.append(events(1, 4)).first_seq, 4u);
}

// Crash after the commit marker was written but before the confirmed segments were deleted.
TEST(Spool, InterruptedSegmentDeletionIsFinishedAtStartup) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir, small_segments());
    for (size_t i = 1; i <= 6; ++i) spool.append(events(1, i));
  }
  // Write the marker the way commit(4) would, but leave seg-1 and seg-3 in place.
  {
    Spool other(tmp.file("donor"));
    other.append(events(4));
    other.commit(4);
  }
  fs::copy_file(tmp.file("donor") + "/committed", dir + "/committed");

  Spool spool(dir, small_segments());
  EXPECT_EQ(spool.committed_seq(), 4u);
  EXPECT_EQ(spool.recovery().segments_deleted, 2u);
  EXPECT_EQ(files_in(dir), (std::vector<std::string>{"committed", "meta", "seg-5.log"}));
  EXPECT_EQ(seqs_of(spool.read(5, 100)), range(5, 6));
}

// Crash while writing the new commit marker, before the rename: the old marker must still be the one in force.
TEST(Spool, CrashMidCommitKeepsTheOldMarker) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir);
    spool.append(events(5));
    spool.commit(2);
  }
  write_file(dir + "/committed.tmp", "seq=4\ncrc");  // half-written replacement

  Spool spool(dir);
  EXPECT_EQ(spool.committed_seq(), 2u);
  EXPECT_FALSE(fs::exists(dir + "/committed.tmp"));
}

// The marker says 5 was confirmed, but the records are gone (a disk that lost synced data). Reusing seqs 1-5
// would collide with rows the server already stored, so numbering must continue after the marker.
TEST(Spool, NeverReusesASeqTheServerConfirmed) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir);
    spool.append(events(5));
    spool.commit(5);
  }
  write_file(dir + "/seg-1.log", "");

  Spool spool(dir);
  EXPECT_EQ(spool.next_seq(), 6u);
  EXPECT_TRUE(spool.recovery().lost_seq_ranges.empty());  // all confirmed, so nothing undelivered was lost
  EXPECT_EQ(spool.append(events(1, 6)).first_seq, 6u);
}

// Bit rot in an older segment: its later records are unreadable, but the segments after it are intact and must
// not be thrown away. The destroyed range is reported.
TEST(Spool, CorruptionMidSpoolKeepsLaterSegmentsAndReportsTheGap) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir, small_segments());
    for (size_t i = 1; i <= 6; ++i) spool.append(events(1, i));  // seg-1: 1-2, seg-3: 3-4, seg-5: 5-6
  }
  std::string seg3 = read_file(dir + "/seg-3.log");
  seg3[kRecordHeaderBytes + 2] ^= 0x01;  // inside seq 3's payload
  write_file(dir + "/seg-3.log", seg3);

  Spool spool(dir, small_segments());
  EXPECT_EQ(spool.recovery().lost_seq_ranges, (std::vector<std::pair<uint64_t, uint64_t>>{{3, 4}}));
  EXPECT_EQ(seqs_of(spool.read(1, 100)), (std::vector<uint64_t>{1, 2, 5, 6}));
  EXPECT_EQ(spool.next_seq(), 7u);
}

// Same bit rot, but the server already confirmed seq 3: only the unconfirmed seq 4 counts as lost.
TEST(Spool, ConfirmedRecordsAreNeverReportedLost) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  {
    Spool spool(dir, small_segments());
    for (size_t i = 1; i <= 6; ++i) spool.append(events(1, i));
    spool.commit(3);  // deletes seg-1
  }
  std::string seg3 = read_file(dir + "/seg-3.log");
  seg3[kRecordHeaderBytes + 2] ^= 0x01;
  write_file(dir + "/seg-3.log", seg3);

  Spool spool(dir, small_segments());
  EXPECT_EQ(spool.recovery().lost_seq_ranges, (std::vector<std::pair<uint64_t, uint64_t>>{{4, 4}}));
  EXPECT_EQ(seqs_of(spool.read(4, 100)), range(5, 6));
}

TEST(Spool, DamagedMetaRefusesToStart) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  { Spool(dir).append(events(1)); }
  std::string meta = read_file(dir + "/meta");
  const size_t digit = meta.find("spool_epoch=") + 12;
  meta[digit] = meta[digit] == '9' ? '8' : '9';
  write_file(dir + "/meta", meta);
  EXPECT_THROW(Spool{dir}, std::runtime_error);
}

TEST(Spool, SegmentsWithoutMetaRefuseToStart) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  { Spool(dir).append(events(1)); }
  fs::remove(dir + "/meta");
  EXPECT_THROW(Spool{dir}, std::runtime_error);
}

TEST(Spool, FullSpoolRefusesAdmissionUntilACommitFreesSpace) {
  TempDir tmp;
  const std::string dir = tmp.file("spool");
  SpoolOptions options = small_segments();
  options.max_spool_bytes = 128;  // room for 4 records of 27 bytes
  Spool spool(dir, options);
  for (size_t i = 1; i <= 4; ++i) EXPECT_EQ(spool.append(events(1, i)).status, AppendStatus::kAdmitted);

  const uint64_t bytes_before = spool.total_bytes();
  EXPECT_EQ(spool.append(events(1, 5)).status, AppendStatus::kFull);
  EXPECT_EQ(spool.total_bytes(), bytes_before);  // nothing was written
  EXPECT_EQ(spool.next_seq(), 5u);               // and no seq was used up

  spool.commit(2);  // frees seg-1
  const AppendResult after = spool.append(events(1, 5));
  EXPECT_EQ(after.status, AppendStatus::kAdmitted);
  EXPECT_EQ(after.first_seq, 5u);
}

}  // namespace
}  // namespace eventflow
