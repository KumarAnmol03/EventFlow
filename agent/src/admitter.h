#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "event.h"
#include "record.h"
#include "spool.h"

namespace eventflow {

struct AdmitterOptions {
  size_t max_group_events = 512;                       // N: most events per write + fdatasync
  std::chrono::microseconds max_group_delay{1000};     // T: longest the oldest waiting event waits for a fuller group
  size_t max_queued_events = 100'000;                  // waiting in memory; past this the oldest are dropped
  std::chrono::milliseconds full_retry_interval{100};  // spool full: retry this often (a commit also wakes it)
};

struct AdmitterStats {
  uint64_t offered = 0;
  uint64_t admitted = 0;
  uint64_t dropped_pre_admission = 0;  // never got a seq; contracts.md §4, Capacity
  uint64_t groups = 0;                 // write + fdatasync rounds that admitted something
  uint64_t full_waits = 0;             // times the writer found the spool (or the disk) full
};

// Admission with group commit (docs/contracts.md §4). Producers offer events into an in-memory queue. One writer
// thread takes up to N of them, or whatever is waiting once the oldest has waited T, gives them consecutive seqs,
// and makes them durable with a single write + fdatasync. One fsync costs about the same for 1 event or 500, so
// grouping is what makes durable admission fast.
//
// An event is admitted only when its group's fdatasync returns. Until then it is in memory and can be lost.
//
// All access to the spool goes through this class, so the sender (another thread) uses read() and commit() here.
class Admitter {
 public:
  // `spool` must outlive the Admitter, and nothing else may touch it while the Admitter exists.
  explicit Admitter(Spool& spool, AdmitterOptions options = {});
  ~Admitter();  // calls stop()
  Admitter(const Admitter&) = delete;
  Admitter& operator=(const Admitter&) = delete;

  // Queues one event. Never waits for the disk. If max_queued_events are already waiting, the oldest waiting event
  // is dropped and counted. Throws std::invalid_argument for an invalid event (see encode_event), and
  // std::runtime_error once the writer has failed or stop() was called.
  void offer(const Event& event);

  // Waits until every event offered before this call is admitted or dropped. Throws if the writer failed: the
  // agent must then exit and let startup recovery work from what is actually on disk (fail-stop).
  void flush();

  // Admits what is still queued (anything that doesn't fit a full spool is dropped and counted), then ends the
  // writer thread. Call it from one thread only.
  void stop();

  AdmitterStats stats() const;

  // For the sender. Safe from any thread.
  std::vector<Record> read(uint64_t from_seq, size_t max_records) const;
  void commit(uint64_t seq);  // also wakes a writer that is waiting for space
  uint64_t next_seq() const;

 private:
  struct Pending {
    uint64_t id;       // offer order, for flush()
    std::string body;  // encode_event() output; admitted_time_ns stamped by the writer
    std::chrono::steady_clock::time_point arrived;
  };

  void run();
  void drop_oldest_over_capacity();  // caller holds mu_
  uint64_t oldest_unresolved_id() const;  // caller holds mu_

  Spool& spool_;
  const AdmitterOptions options_;

  // Two locks, never held together: spool_mu_ is held across disk I/O; mu_ only for quick queue updates, so
  // producers never wait for an fsync.
  mutable std::mutex spool_mu_;  // guards spool_
  mutable std::mutex mu_;        // guards everything below
  std::condition_variable work_cv_;  // the writer waits here: for events, stop, or (when full) a commit
  std::condition_variable done_cv_;  // flush() waits here for groups to finish
  std::deque<Pending> queue_;
  uint64_t next_id_ = 1;
  uint64_t in_flight_first_id_ = 0;  // first id of the group being written; 0 = none
  uint64_t commits_ = 0;             // bumped by commit(), so a writer waiting for space can't miss one
  AdmitterStats stats_;
  bool stopping_ = false;
  bool writer_done_ = false;
  std::exception_ptr error_;  // the writer's failure, rethrown to producers
  std::thread thread_;        // declared last: it starts after every member above is ready
};

}  // namespace eventflow
