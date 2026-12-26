#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "record.h"
#include "segment.h"

namespace eventflow {

struct SpoolOptions {
  uint64_t max_segment_bytes = uint64_t{64} << 20;  // start a new segment file past this size
  uint64_t max_spool_bytes = uint64_t{1} << 30;     // admission stops at this total size (contracts.md §4, Capacity)
};

// What startup recovery found and fixed. Every field is worth a log line and, later, a metric.
struct SpoolRecovery {
  bool created = false;           // the directory had no spool yet: a new epoch was generated
  uint64_t truncated_bytes = 0;   // torn or corrupt bytes cut from segment ends
  uint64_t segments_deleted = 0;  // fully confirmed or empty segments removed
  // Admitted but unconfirmed seqs whose records were destroyed by corruption in the middle of the spool.
  // Never expected in normal operation; the server's gap check will show the same ranges.
  std::vector<std::pair<uint64_t, uint64_t>> lost_seq_ranges;  // inclusive [first, last]
};

enum class AppendStatus { kAdmitted, kFull };

struct AppendResult {
  AppendStatus status;
  uint64_t first_seq = 0;  // when admitted: the first payload's seq; the others follow consecutively
};

// The agent's durable spool: one directory (docs/contracts.md §4)
//
//   meta                 format version + spool_epoch, written once
//   committed            highest seq the server has confirmed
//   seg-<first_seq>.log  append-only segments of consecutive records
//
// Not thread-safe. In the agent, the Admitter (admitter.h) owns all access to it.
class Spool {
 public:
  // Opens the spool in `dir`, creating it on first use, and runs crash recovery. Throws std::runtime_error when
  // the directory is inconsistent in a way recovery must not guess about (corrupt meta, segments without meta).
  explicit Spool(std::string dir, SpoolOptions options = {});
  ~Spool();
  Spool(const Spool&) = delete;
  Spool& operator=(const Spool&) = delete;

  // Gives the payloads consecutive seqs, writes them, and syncs once: when this returns kAdmitted, every one of
  // them survives a crash. kFull = nothing was written (spool at capacity, or the disk is full).
  AppendResult append(const std::vector<std::string>& payloads);

  // Up to `max_records` admitted records with seq >= from_seq, in seq order.
  std::vector<Record> read(uint64_t from_seq, size_t max_records) const;

  // Records that the server has a terminal answer for every seq <= `seq`. Durable when it returns. Then deletes
  // segments that are fully confirmed. Lower values are ignored: the marker never moves backward.
  void commit(uint64_t seq);

  uint64_t epoch() const { return epoch_; }
  uint64_t next_seq() const { return next_seq_; }
  uint64_t committed_seq() const { return committed_; }
  uint64_t total_bytes() const { return total_bytes_; }
  // Bytes that can still be admitted before max_spool_bytes (a record takes kRecordHeaderBytes + its payload).
  uint64_t free_bytes() const {
    return total_bytes_ >= options_.max_spool_bytes ? 0 : options_.max_spool_bytes - total_bytes_;
  }
  const SpoolRecovery& recovery() const { return recovery_; }

 private:
  struct Segment {
    uint64_t first_seq;
    uint64_t end_seq;  // one past the last record: the segment holds [first_seq, end_seq)
    uint64_t bytes;
  };

  std::string path_of(uint64_t first_seq) const;
  void create();
  void recover();

  std::string dir_;
  SpoolOptions options_;
  uint64_t epoch_ = 0;
  uint64_t next_seq_ = 1;
  uint64_t committed_ = 0;
  uint64_t total_bytes_ = 0;
  std::vector<Segment> segments_;          // in seq order; the last one is where appends go
  std::unique_ptr<SegmentWriter> writer_;  // opened on segments_.back() at the first append
  SpoolRecovery recovery_;
};

}  // namespace eventflow
