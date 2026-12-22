#include "segment.h"

#include <gtest/gtest.h>
#include <signal.h>
#include <sys/resource.h>

#include <filesystem>
#include <string>
#include <system_error>
#include <vector>

#include "test_util.h"

namespace eventflow {
namespace {

const std::vector<Record> kRecords = {
    {1, "a"}, {2, ""}, {3, std::string(300, 'x')}, {4, R"({"k":1})"}, {5, std::string(17, 'z')},
};

std::string encode(uint64_t seq, const std::string& payload) {
  std::string out;
  encode_record(seq, payload, out);
  return out;
}

TEST(Segment, AppendSyncRecover) {
  TempDir dir;
  const std::string path = dir.file("seg-1.log");
  {
    SegmentWriter writer(path);
    for (const auto& r : kRecords) writer.append(encode(r.seq, r.payload));
    writer.sync();
  }
  const RecoveryResult got = recover_segment(path);
  EXPECT_EQ(got.records, kRecords);
  EXPECT_EQ(got.truncated_bytes, 0u);
  EXPECT_EQ(got.stop, ScanStop::kEnd);
}

TEST(Segment, ReopenedWriterAppendsAtTheEnd) {
  TempDir dir;
  const std::string path = dir.file("seg-1.log");
  { SegmentWriter(path).append(encode(1, "first")); }
  SegmentWriter writer(path);
  EXPECT_EQ(writer.size(), encode(1, "first").size());
  writer.append(encode(2, "second"));
  writer.sync();
  EXPECT_EQ(recover_segment(path).records, (std::vector<Record>{{1, "first"}, {2, "second"}}));
}

// The core crash test. A crash can stop a write after any number of bytes, so simulate every one: for each
// cut point, recovery must keep exactly the records that were fully written, remove the partial tail, and the
// writer must then continue cleanly after them.
TEST(Segment, CrashAtEveryByteKeepsExactlyTheWholeRecords) {
  std::string bytes;
  std::vector<size_t> ends;  // byte offset where each record ends
  for (const auto& r : kRecords) {
    encode_record(r.seq, r.payload, bytes);
    ends.push_back(bytes.size());
  }

  TempDir dir;
  const std::string path = dir.file("seg-1.log");
  for (size_t cut = 0; cut <= bytes.size(); ++cut) {
    SCOPED_TRACE("crash after " + std::to_string(cut) + " bytes");
    write_file(path, bytes.substr(0, cut));

    size_t whole = 0;
    while (whole < ends.size() && ends[whole] <= cut) ++whole;
    const size_t boundary = whole == 0 ? 0 : ends[whole - 1];

    const RecoveryResult got = recover_segment(path);
    ASSERT_EQ(got.records, std::vector<Record>(kRecords.begin(), kRecords.begin() + static_cast<long>(whole)));
    ASSERT_EQ(got.truncated_bytes, cut - boundary);
    ASSERT_EQ(std::filesystem::file_size(path), boundary);

    // Restart: next seq = last valid + 1, appended right after the last whole record.
    const uint64_t next_seq = whole + 1;
    {
      SegmentWriter writer(path);
      writer.append(encode(next_seq, "after-restart"));
      writer.sync();
    }
    const RecoveryResult after = recover_segment(path);
    ASSERT_EQ(after.records.size(), whole + 1);
    ASSERT_EQ(after.records.back(), (Record{next_seq, "after-restart"}));
    ASSERT_EQ(after.truncated_bytes, 0u);
  }
}

// Lowers the max file size for this process (RLIMIT_FSIZE) so the next write fails partway, like a full disk.
class FileSizeLimit {
 public:
  explicit FileSizeLimit(rlim_t bytes) {
    ::getrlimit(RLIMIT_FSIZE, &saved_);
    old_handler_ = ::signal(SIGXFSZ, SIG_IGN);  // otherwise exceeding the limit kills the process
    rlimit lowered = saved_;
    lowered.rlim_cur = bytes;
    ::setrlimit(RLIMIT_FSIZE, &lowered);
  }
  ~FileSizeLimit() {
    ::setrlimit(RLIMIT_FSIZE, &saved_);
    ::signal(SIGXFSZ, old_handler_);
  }

 private:
  rlimit saved_{};
  void (*old_handler_)(int) = nullptr;
};

TEST(Segment, FailedWriteLeavesNoPartialRecord) {
  TempDir dir;
  const std::string path = dir.file("seg-1.log");
  SegmentWriter writer(path);
  const std::string first = encode(1, "ok");
  writer.append(first);
  writer.sync();

  {
    const FileSizeLimit limit(first.size() + 100);  // the 4 KiB record below fits only partly
    EXPECT_THROW(writer.append(encode(2, std::string(4096, 'x'))), std::system_error);
  }
  EXPECT_EQ(writer.size(), first.size());
  EXPECT_EQ(std::filesystem::file_size(path), first.size());

  // Space is back: the writer carries on, and nothing in the file needs truncating.
  writer.append(encode(2, "retry"));
  writer.sync();
  const RecoveryResult got = recover_segment(path);
  EXPECT_EQ(got.records, (std::vector<Record>{{1, "ok"}, {2, "retry"}}));
  EXPECT_EQ(got.truncated_bytes, 0u);
}

TEST(Segment, RecoveringAMissingFileThrows) {
  TempDir dir;
  EXPECT_THROW(recover_segment(dir.file("nope.log")), std::system_error);
}

}  // namespace
}  // namespace eventflow
