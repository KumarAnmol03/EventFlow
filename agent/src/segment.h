#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "record.h"

namespace eventflow {

// Appends encoded records to one segment file. Not thread-safe: a single writer thread will own it.
//
// Fail-stop: after a failure it can't safely undo, the writer refuses all further calls. The agent then restarts
// and recovers from what is actually on disk, instead of guessing.
class SegmentWriter {
 public:
  // Opens `path` for appending, creating it if needed. A new file's directory entry is fsynced, otherwise the
  // file itself could vanish in a power cut even after its data was synced.
  explicit SegmentWriter(std::string path);
  ~SegmentWriter();
  SegmentWriter(const SegmentWriter&) = delete;
  SegmentWriter& operator=(const SegmentWriter&) = delete;

  // Writes all of `bytes` (whole encoded records). If the write fails partway, the file is cut back to its old
  // size so a half-written record never sits in front of later ones. Throws std::system_error.
  void append(std::string_view bytes);

  // Makes everything appended so far survive a crash or power loss (fdatasync on Linux). Throws on failure.
  void sync();

  uint64_t size() const { return size_; }

  // True after a failure the writer couldn't undo; every further call throws.
  bool broken() const { return broken_; }

 private:
  void check_usable() const;

  std::string path_;
  int fd_ = -1;
  uint64_t size_ = 0;
  bool broken_ = false;
};

struct RecoveryResult {
  std::vector<Record> records;  // valid records in file order
  uint64_t truncated_bytes = 0;  // torn or corrupt tail removed from the file
  ScanStop stop = ScanStop::kEnd;
};

// Startup recovery for one segment: keeps the longest valid prefix and truncates (then syncs) the file to it.
RecoveryResult recover_segment(const std::string& path);

}  // namespace eventflow
