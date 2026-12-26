#include "admitter.h"

#include <gtest/gtest.h>

#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <limits>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "sys.h"
#include "test_util.h"

namespace eventflow {
namespace {

using std::chrono::milliseconds;

constexpr size_t kAll = std::numeric_limits<size_t>::max();

Event numbered(int producer, int i) {
  char json[64];
  std::snprintf(json, sizeof json, R"({"p":%d,"i":%d})", producer, i);
  return {"t", 1, 1, json};
}

// Reads back what was admitted: (producer, i) for each record, in seq order.
std::vector<std::pair<int, int>> admitted_events(const Admitter& admitter) {
  std::vector<std::pair<int, int>> out;
  for (const Record& r : admitter.read(1, kAll)) {
    int p = -1, i = -1;
    std::sscanf(decode_event(r.payload).event.payload_json.c_str(), R"({"p":%d,"i":%d})", &p, &i);
    out.emplace_back(p, i);
  }
  return out;
}

bool wait_until(const std::function<bool()>& done, milliseconds timeout = milliseconds(5000)) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (!done()) {
    if (std::chrono::steady_clock::now() > deadline) return false;
    std::this_thread::sleep_for(milliseconds(1));
  }
  return true;
}

int64_t now_ns() {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch())
      .count();
}

TEST(Admitter, AdmitsEveryEventOnceInOfferOrder) {
  TempDir tmp;
  Spool spool(tmp.file("spool"));
  Admitter admitter(spool);
  for (int i = 0; i < 1000; ++i) admitter.offer(numbered(0, i));
  admitter.flush();

  const auto got = admitted_events(admitter);
  ASSERT_EQ(got.size(), 1000u);
  for (int i = 0; i < 1000; ++i) EXPECT_EQ(got[static_cast<size_t>(i)], std::make_pair(0, i));
  EXPECT_EQ(admitter.next_seq(), 1001u);
  const AdmitterStats s = admitter.stats();
  EXPECT_EQ(s.offered, 1000u);
  EXPECT_EQ(s.admitted, 1000u);
  EXPECT_EQ(s.dropped_pre_admission, 0u);
}

TEST(Admitter, GroupsManyEventsIntoOneSync) {
  TempDir tmp;
  Spool spool(tmp.file("spool"));
  AdmitterOptions o;
  o.max_group_events = 100;
  o.max_group_delay = std::chrono::seconds(10);  // so only "the group is full" can trigger a write
  Admitter admitter(spool, o);
  for (int i = 0; i < 1000; ++i) admitter.offer(numbered(0, i));
  admitter.flush();
  EXPECT_EQ(admitter.stats().admitted, 1000u);
  EXPECT_EQ(admitter.stats().groups, 10u);  // 1000 events, 10 fdatasyncs
}

TEST(Admitter, ALoneEventWaitsAtMostTheGroupDelay) {
  TempDir tmp;
  Spool spool(tmp.file("spool"));
  AdmitterOptions o;
  o.max_group_delay = milliseconds(20);
  Admitter admitter(spool, o);
  const auto start = std::chrono::steady_clock::now();
  admitter.offer(numbered(0, 0));
  admitter.flush();  // returns although the group never filled
  EXPECT_GE(std::chrono::steady_clock::now() - start, milliseconds(20));  // it did wait for company first
  EXPECT_EQ(admitter.stats().groups, 1u);
}

TEST(Admitter, ConcurrentProducersGetConsecutiveSeqsAndKeepTheirOwnOrder) {
  TempDir tmp;
  Spool spool(tmp.file("spool"));
  AdmitterOptions o;
  o.max_group_events = 64;
  Admitter admitter(spool, o);
  constexpr int kProducers = 4, kEach = 2500;
  std::vector<std::thread> producers;
  for (int p = 0; p < kProducers; ++p) {
    producers.emplace_back([&admitter, p] {
      for (int i = 0; i < kEach; ++i) admitter.offer(numbered(p, i));
    });
  }
  for (auto& t : producers) t.join();
  admitter.flush();

  const std::vector<Record> records = admitter.read(1, kAll);
  ASSERT_EQ(records.size(), size_t{kProducers * kEach});
  for (size_t k = 0; k < records.size(); ++k) ASSERT_EQ(records[k].seq, k + 1);  // no gaps, no repeats

  std::vector<int> next(kProducers, 0);  // each producer's events appear exactly once, in its own order
  for (const auto& [p, i] : admitted_events(admitter)) {
    ASSERT_TRUE(p >= 0 && p < kProducers);
    EXPECT_EQ(i, next[static_cast<size_t>(p)]++);
  }
  EXPECT_LT(admitter.stats().groups, uint64_t{kProducers * kEach});  // some grouping happened
}

TEST(Admitter, StampsTheAdmissionTime) {
  TempDir tmp;
  Spool spool(tmp.file("spool"));
  Admitter admitter(spool);
  const Event event{"detection", 3, 1234, R"({"x":1})"};
  const int64_t before = now_ns();
  admitter.offer(event);
  admitter.flush();
  const int64_t after = now_ns();

  const SpoolEvent got = decode_event(admitter.read(1, 1).at(0).payload);
  EXPECT_EQ(got.event, event);
  EXPECT_GE(got.admitted_time_ns, before);
  EXPECT_LE(got.admitted_time_ns, after);
}

TEST(Admitter, StopAdmitsWhatIsStillQueued) {
  TempDir tmp;
  Spool spool(tmp.file("spool"));
  {
    AdmitterOptions o;
    o.max_group_delay = std::chrono::seconds(10);
    Admitter admitter(spool, o);
    for (int i = 0; i < 100; ++i) admitter.offer(numbered(0, i));
    admitter.stop();  // doesn't wait out the 10 s group delay
    EXPECT_EQ(admitter.stats().admitted, 100u);
    EXPECT_THROW(admitter.offer(numbered(0, 100)), std::runtime_error);
  }
  EXPECT_EQ(spool.next_seq(), 101u);
}

TEST(Admitter, FullSpoolDropsTheOldestWaitingAndResumesAfterACommit) {
  TempDir tmp;
  const uint64_t record = kRecordHeaderBytes + encode_event(numbered(0, 10)).size();  // every i below has 2 digits
  SpoolOptions so;
  so.max_spool_bytes = 4 * record;  // room for exactly 4 records
  so.max_segment_bytes = record;    // one record per segment, so a commit can free space
  Spool spool(tmp.file("spool"), so);
  AdmitterOptions o;
  o.max_queued_events = 3;
  o.full_retry_interval = std::chrono::seconds(60);  // only a commit can wake the writer in time
  Admitter admitter(spool, o);

  for (int i = 10; i < 14; ++i) {  // fill the spool: events 10-13 get seqs 1-4
    admitter.offer(numbered(0, i));
    admitter.flush();
  }
  for (int i = 14; i < 24; ++i) admitter.offer(numbered(0, i));  // 10 more, but only 3 may wait
  ASSERT_TRUE(wait_until([&] {  // drops happen at offer time; the writer finds the spool full a moment later
    const AdmitterStats s = admitter.stats();
    return s.dropped_pre_admission == 7 && s.full_waits >= 1;
  }));
  EXPECT_EQ(admitter.next_seq(), 5u);  // nothing more was admitted while full

  // A commit wakes the writer (the 60 s retry timer never fires in this test). Confirming seqs 1-2 deletes their
  // segments, which makes room for 2 of the 3 waiting events: those 2 go in now, the third waits for more room.
  admitter.commit(2);
  ASSERT_TRUE(wait_until([&] { return admitter.next_seq() == 7; }));
  admitter.commit(6);  // deletes the segments of seqs 3 and 4; the newest segment always stays
  admitter.flush();

  const std::vector<Record> after = admitter.read(5, kAll);
  ASSERT_EQ(after.size(), 3u);
  for (size_t k = 0; k < 3; ++k) {  // the 3 newest events survived; the 7 oldest waiting ones were dropped
    EXPECT_EQ(after[k].seq, 5 + k);
    EXPECT_EQ(decode_event(after[k].payload).event, numbered(0, 21 + static_cast<int>(k)));
  }
  const AdmitterStats s = admitter.stats();
  EXPECT_EQ(s.offered, 14u);
  EXPECT_EQ(s.admitted, 7u);
  EXPECT_EQ(s.dropped_pre_admission, 7u);
}

struct ClearFaultHook {
  ~ClearFaultHook() { sys::set_fault_hook(nullptr); }
};

TEST(Admitter, AWriterFailureStopsAdmissionAndReachesProducers) {
  TempDir tmp;
  Spool spool(tmp.file("spool"));
  const ClearFaultHook clear;
  sys::set_fault_hook([](sys::Op op, size_t) { return op == sys::Op::kSync ? sys::Fault{EIO} : sys::Fault{}; });
  Admitter admitter(spool);

  admitter.offer(numbered(0, 0));
  try {
    admitter.flush();
    FAIL() << "flush should rethrow the writer's error";
  } catch (const std::system_error& e) {
    EXPECT_EQ(e.code().value(), EIO);
  }
  EXPECT_THROW(admitter.offer(numbered(0, 1)), std::system_error);  // fail-stop: nothing more is accepted
  EXPECT_EQ(admitter.stats().admitted, 0u);
}

TEST(Admitter, SenderCanReadAndCommitWhileProducersOffer) {
  TempDir tmp;
  SpoolOptions so;
  so.max_segment_bytes = 4096;  // many segments, so commits delete files while the writer appends
  Spool spool(tmp.file("spool"), so);
  AdmitterOptions o;
  o.max_group_events = 32;
  o.max_group_delay = std::chrono::microseconds(200);
  Admitter admitter(spool, o);
  constexpr uint64_t kTotal = 4000;

  std::thread sender([&] {
    uint64_t next = 1;
    while (next <= kTotal) {
      const std::vector<Record> batch = admitter.read(next, 100);
      if (batch.empty()) {
        std::this_thread::sleep_for(std::chrono::microseconds(100));
        continue;
      }
      for (const Record& r : batch) ASSERT_EQ(r.seq, next++);
      admitter.commit(batch.back().seq);  // as if the server had answered
    }
  });
  std::vector<std::thread> producers;
  for (int p = 0; p < 2; ++p) {
    producers.emplace_back([&admitter, p] {
      for (int i = 0; i < int{kTotal / 2}; ++i) admitter.offer(numbered(p, i));
    });
  }
  for (auto& t : producers) t.join();
  sender.join();
  admitter.stop();

  EXPECT_EQ(spool.committed_seq(), kTotal);
  EXPECT_EQ(spool.next_seq(), kTotal + 1);
  EXPECT_LE(spool.total_bytes(), so.max_segment_bytes * 2);  // confirmed segments were deleted along the way
}

}  // namespace
}  // namespace eventflow
