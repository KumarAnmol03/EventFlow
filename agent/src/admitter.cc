#include "admitter.h"

#include <algorithm>
#include <cstddef>
#include <iterator>
#include <stdexcept>
#include <utility>

namespace eventflow {
namespace {

int64_t wall_clock_ns() {
  const auto since_epoch = std::chrono::system_clock::now().time_since_epoch();
  return std::chrono::duration_cast<std::chrono::nanoseconds>(since_epoch).count();
}

std::ptrdiff_t signed_size(size_t n) { return static_cast<std::ptrdiff_t>(n); }

}  // namespace

Admitter::Admitter(Spool& spool, AdmitterOptions options) : spool_(spool), options_(options) {
  if (options_.max_group_events == 0 || options_.max_queued_events == 0) {
    throw std::invalid_argument("AdmitterOptions: max_group_events and max_queued_events must be >= 1");
  }
  thread_ = std::thread([this] { run(); });
}

Admitter::~Admitter() { stop(); }

void Admitter::offer(const Event& event) {
  std::string body = encode_event(event);  // validates; done outside the lock so producers don't serialize on it
  bool dropped = false;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (error_) std::rethrow_exception(error_);
    if (stopping_) throw std::runtime_error("admitter: offer after stop");
    queue_.push_back({next_id_++, std::move(body), std::chrono::steady_clock::now()});
    ++stats_.offered;
    const uint64_t before = stats_.dropped_pre_admission;
    drop_oldest_over_capacity();
    dropped = stats_.dropped_pre_admission != before;
  }
  work_cv_.notify_one();
  if (dropped) done_cv_.notify_all();  // a dropped event counts as resolved for flush()
}

void Admitter::flush() {
  std::unique_lock<std::mutex> lock(mu_);
  const uint64_t last = next_id_ - 1;
  done_cv_.wait(lock, [&] { return error_ || writer_done_ || oldest_unresolved_id() > last; });
  if (error_) std::rethrow_exception(error_);
}

void Admitter::stop() {
  {
    std::lock_guard<std::mutex> lock(mu_);
    stopping_ = true;
  }
  work_cv_.notify_all();
  if (thread_.joinable()) thread_.join();
}

AdmitterStats Admitter::stats() const {
  std::lock_guard<std::mutex> lock(mu_);
  return stats_;
}

std::vector<Record> Admitter::read(uint64_t from_seq, size_t max_records) const {
  std::lock_guard<std::mutex> lock(spool_mu_);
  return spool_.read(from_seq, max_records);
}

void Admitter::commit(uint64_t seq) {
  {
    std::lock_guard<std::mutex> lock(spool_mu_);
    spool_.commit(seq);
  }
  {
    std::lock_guard<std::mutex> lock(mu_);
    ++commits_;
  }
  work_cv_.notify_all();
}

uint64_t Admitter::next_seq() const {
  std::lock_guard<std::mutex> lock(spool_mu_);
  return spool_.next_seq();
}

void Admitter::drop_oldest_over_capacity() {
  while (queue_.size() > options_.max_queued_events) {
    queue_.pop_front();
    ++stats_.dropped_pre_admission;
  }
}

uint64_t Admitter::oldest_unresolved_id() const {
  if (in_flight_first_id_ != 0) return in_flight_first_id_;  // the group in flight is older than anything queued
  if (!queue_.empty()) return queue_.front().id;
  return next_id_;  // nothing pending
}

void Admitter::run() {
  std::unique_lock<std::mutex> lock(mu_);
  for (;;) {
    work_cv_.wait(lock, [&] { return stopping_ || !queue_.empty(); });
    if (queue_.empty()) break;  // stopping, and nothing left to admit

    // Group commit: wait for a full group, but no longer than T after the oldest waiting event arrived.
    if (!stopping_ && queue_.size() < options_.max_group_events) {
      const auto deadline = queue_.front().arrived + options_.max_group_delay;
      work_cv_.wait_until(lock, deadline,
                          [&] { return stopping_ || queue_.size() >= options_.max_group_events; });
    }

    const size_t n = std::min(queue_.size(), options_.max_group_events);
    std::vector<Pending> group(std::make_move_iterator(queue_.begin()),
                               std::make_move_iterator(queue_.begin() + signed_size(n)));
    queue_.erase(queue_.begin(), queue_.begin() + signed_size(n));
    in_flight_first_id_ = group.front().id;
    const uint64_t commits_seen = commits_;
    lock.unlock();  // producers keep offering while this group is written

    size_t admitted = 0;
    bool full = false;
    std::exception_ptr error;
    try {
      std::lock_guard<std::mutex> spool_lock(spool_mu_);
      // admitted_time_ns = the agent clock just before the write + fdatasync that admits the group.
      const int64_t now = wall_clock_ns();
      // The spool refuses an append that doesn't fit as a whole, so a group bigger than the space left would wait
      // forever. Admit the longest prefix that fits; the rest goes back to the queue.
      uint64_t room = spool_.free_bytes();
      std::vector<std::string> bodies;
      for (Pending& p : group) {
        const uint64_t need = kRecordHeaderBytes + p.body.size();
        if (need > room) break;
        room -= need;
        stamp_admitted_time(p.body, now);
        bodies.push_back(std::move(p.body));
      }
      if (bodies.empty()) {
        full = true;
      } else if (spool_.append(bodies).status == AppendStatus::kAdmitted) {
        admitted = bodies.size();
      } else {
        full = true;  // the disk itself is full (ENOSPC): nothing was written, so keep the bodies for a retry
        for (size_t i = 0; i < bodies.size(); ++i) group[i].body = std::move(bodies[i]);
      }
    } catch (...) {
      error = std::current_exception();
    }

    lock.lock();
    in_flight_first_id_ = 0;
    if (error) {
      // Fail-stop: the spool's state is uncertain, so admit nothing more. Producers see the error and the agent
      // restarts; recovery then works from what is actually on disk.
      error_ = error;
      writer_done_ = true;
      done_cv_.notify_all();
      return;
    }
    if (admitted > 0) {
      stats_.admitted += admitted;
      ++stats_.groups;
    }
    if (admitted < group.size()) {
      // Back to the front of the queue, oldest first, so offer order is kept; then the overflow policy applies.
      queue_.insert(queue_.begin(), std::make_move_iterator(group.begin() + signed_size(admitted)),
                    std::make_move_iterator(group.end()));
      drop_oldest_over_capacity();
    }
    done_cv_.notify_all();

    if (full) {
      ++stats_.full_waits;
      if (stopping_) {  // shutting down with a full spool: what is still in memory can't be admitted
        stats_.dropped_pre_admission += queue_.size();
        queue_.clear();
        break;
      }
      work_cv_.wait_for(lock, options_.full_retry_interval,
                        [&] { return stopping_ || commits_ != commits_seen; });
    }
  }
  writer_done_ = true;
  done_cv_.notify_all();
}

}  // namespace eventflow
