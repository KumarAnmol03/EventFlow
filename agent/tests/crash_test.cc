// Crash and fail the spool at every disk-changing system call, one at a time, and check what recovery finds.
//
// For K = 1, 2, 3, ...: fork a child that runs a fixed workload (open, append, commit, rotate, delete, reopen) with
// a fault hook that fires at the K-th wrapped call (src/sys.h). The child reports every promise it was given
// (an epoch, an admitted seq, a durable commit) to the parent over a pipe as it happens. The parent then reopens the
// spool and checks that every promise held. K grows until the workload finishes without hitting the fault.
//
// A crash here is the process dying (like kill -9 or a segfault): the OS page cache survives it. So this test checks
// the order of steps and the recovery rules, but it can't notice a missing fsync. Power loss, which can also lose
// unsynced writes, needs a fault-injecting filesystem and is out of scope (failure-model.md).

#include <sys/wait.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

#include "file_util.h"
#include "record.h"
#include "spool.h"
#include "sys.h"
#include "test_util.h"

namespace eventflow {
namespace {

enum class Mode {
  kCrash,                // die just before the K-th call
  kTornWriteThenCrash,   // the K-th write writes half its bytes, then the process dies
  kFailEio,              // the K-th call fails with EIO
  kTornWriteThenEnospc,  // the K-th write writes half, the next one fails with ENOSPC (a disk filling up)
};

enum class Start { kEmptyDir, kMessySpool };

constexpr int kExitFinished = 0;
constexpr int kExitCrashed = 77;
constexpr int kExitFailStop = 78;  // the spool threw std::system_error; the agent would exit and restart
constexpr int kExitUnexpected = 79;

// The fault plan. Only ever set in the forked child, which has its own copy of this memory.
struct Plan {
  Mode mode = Mode::kCrash;
  uint64_t target = 0;
  int report_fd = -1;
  uint64_t calls = 0;
  bool crash_next = false;
  bool enospc_next = false;
};
Plan g_plan;

void report(int fd, char tag, uint64_t value);

sys::Fault fault_hook(sys::Op op, size_t bytes) {
  if (g_plan.crash_next) ::_exit(kExitCrashed);
  if (g_plan.enospc_next) {
    g_plan.enospc_next = false;
    return {ENOSPC};
  }
  const bool torn = g_plan.mode == Mode::kTornWriteThenCrash || g_plan.mode == Mode::kTornWriteThenEnospc;
  if (torn && op != sys::Op::kWrite) return {};  // torn modes count writes only
  if (++g_plan.calls != g_plan.target) return {};
  report(g_plan.report_fd, 'H', g_plan.calls);  // the fault fired (in ENOSPC mode the child may still finish)
  switch (g_plan.mode) {
    case Mode::kCrash: ::_exit(kExitCrashed);
    case Mode::kFailEio: return {EIO};
    case Mode::kTornWriteThenCrash: g_plan.crash_next = true; return {0, bytes / 2};
    case Mode::kTornWriteThenEnospc: g_plan.enospc_next = true; return {0, bytes / 2};
  }
  return {};
}

// Deterministic, varied-length payloads, so the parent can check every byte that comes back.
std::string payload_for(uint64_t seq) { return "event-" + std::to_string(seq) + std::string(seq % 5 * 7, '.'); }

SpoolOptions options() {
  SpoolOptions o;
  o.max_segment_bytes = 120;  // a new segment every batch or two, so rotation and deletion happen often
  return o;
}

// What the child was promised before it died. Everything here must survive.
struct Promises {
  uint64_t epoch = 0;          // the spool's epoch, once it was open
  uint64_t last_admitted = 0;  // highest seq that append() reported admitted
  uint64_t committed = 0;      // highest seq that commit() returned for
  uint64_t full = 0;           // appends that returned kFull (the ENOSPC path)
  bool fault_fired = false;
};

void report(int fd, char tag, uint64_t value) {
  const std::string line = std::string(1, tag) + " " + std::to_string(value) + "\n";
  if (::write(fd, line.data(), line.size()) != static_cast<ssize_t>(line.size())) ::_exit(kExitUnexpected);
}

// The child's workload: two lives of the agent, so the second one recovers what the first one left.
void workload(const std::string& dir, int fd) {
  for (int life = 0; life < 2; ++life) {
    Spool spool(dir, options());
    report(fd, 'E', spool.epoch());
    for (int i = 0; i < 6; ++i) {
      const uint64_t first = spool.next_seq();
      std::vector<std::string> batch;
      for (uint64_t k = 0; k < 1 + uint64_t(i % 3); ++k) batch.push_back(payload_for(first + k));
      int tries = 0;
      while (spool.append(batch).status == AppendStatus::kFull) {  // a full disk is backpressure: retry
        report(fd, 'F', first);
        if (++tries == 3) throw std::runtime_error("still full after 3 tries");
      }
      report(fd, 'A', first + batch.size() - 1);
      if (i % 2 == 1) {
        const uint64_t seq = spool.next_seq() - 2;  // confirm all but the newest record
        spool.commit(seq);
        report(fd, 'C', seq);
      }
    }
  }
}

// A spool as a crash leaves it: confirmed records, a torn half-record at the end, and a stray commit-marker temp.
void make_messy_spool(const std::string& dir) {
  uint64_t next = 0;
  {
    Spool spool(dir, options());
    for (int i = 0; i < 5; ++i) spool.append({payload_for(spool.next_seq())});
    spool.commit(2);
    next = spool.next_seq();
  }
  std::string record;
  encode_record(next, payload_for(next), record);
  std::string last_segment;
  for (const auto& e : std::filesystem::directory_iterator(dir)) {
    const std::string name = e.path().filename().string();
    if (name.rfind("seg-", 0) == 0 && name > last_segment) last_segment = name;  // fine for one-digit seqs
  }
  const std::string path = dir + "/" + last_segment;
  write_file(path, read_file(path) + record.substr(0, record.size() / 2));
  write_file(dir + "/committed.tmp", "seq=");
}

struct Outcome {
  int exit_code = -1;
  Promises promises;
};

Outcome run_child(const std::string& dir, Mode mode, uint64_t target) {
  int fds[2];
  if (::pipe(fds) != 0) throw std::system_error(errno, std::generic_category(), "pipe");
  const pid_t pid = ::fork();
  if (pid < 0) throw std::system_error(errno, std::generic_category(), "fork");
  if (pid == 0) {
    ::close(fds[0]);
    g_plan = Plan{mode, target, fds[1]};
    sys::set_fault_hook(&fault_hook);
    int code = kExitFinished;
    try {
      workload(dir, fds[1]);
    } catch (const std::system_error&) {
      code = kExitFailStop;
    } catch (const std::exception& e) {
      std::fprintf(stderr, "child: unexpected exception: %s\n", e.what());
      code = kExitUnexpected;
    }
    ::_exit(code);  // skip atexit handlers and stdio flushing: they belong to the parent
  }

  ::close(fds[1]);
  std::string text;
  char buf[4096];
  for (;;) {
    const ssize_t n = ::read(fds[0], buf, sizeof buf);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) break;
    text.append(buf, static_cast<size_t>(n));
  }
  ::close(fds[0]);
  int status = 0;
  while (::waitpid(pid, &status, 0) < 0 && errno == EINTR) {
  }

  Outcome out;
  out.exit_code = WIFEXITED(status) ? WEXITSTATUS(status) : -WTERMSIG(status);
  std::istringstream lines(text);
  char tag = 0;
  uint64_t value = 0;
  while (lines >> tag >> value) {
    if (tag == 'E') out.promises.epoch = value;
    if (tag == 'A') out.promises.last_admitted = value;
    if (tag == 'C') out.promises.committed = value;
    if (tag == 'F') ++out.promises.full;
    if (tag == 'H') out.promises.fault_fired = true;
  }
  return out;
}

// Reopens the spool the child left and checks every promise. Runs without a fault hook.
void check_recovery(const std::string& dir, const Promises& p) {
  Spool spool(dir, options());  // recovery must succeed, never refuse to start
  if (p.epoch != 0) {
    EXPECT_EQ(spool.epoch(), p.epoch) << "the epoch changed";
  }
  EXPECT_TRUE(spool.recovery().lost_seq_ranges.empty()) << "a process crash must not lose synced records";
  EXPECT_GE(spool.committed_seq(), p.committed) << "a durable commit went backward";
  EXPECT_GT(spool.next_seq(), p.last_admitted) << "an admitted seq would be reused";

  // Everything after the commit marker is on disk, in order, byte for byte. That includes records written just
  // before the crash but never reported admitted: they are allowed to survive (at-least-once).
  const uint64_t from = spool.committed_seq() + 1;
  const std::vector<Record> records = spool.read(from, std::numeric_limits<size_t>::max());
  ASSERT_EQ(records.size(), spool.next_seq() - from);
  for (size_t k = 0; k < records.size(); ++k) {
    ASSERT_EQ(records[k].seq, from + k);
    ASSERT_EQ(records[k].payload, payload_for(from + k));
  }

  // And the spool is still usable.
  const uint64_t next = spool.next_seq();
  const AppendResult r = spool.append({payload_for(next)});
  ASSERT_EQ(r.status, AppendStatus::kAdmitted);
  EXPECT_EQ(r.first_seq, next);
  spool.commit(next);
  EXPECT_EQ(spool.committed_seq(), next);
}

struct Case {
  Start start;
  Mode mode;
};

std::string name_of(const Case& c) {
  const char* start = c.start == Start::kEmptyDir ? "EmptyDir" : "MessySpool";
  const char* mode = "";
  switch (c.mode) {
    case Mode::kCrash: mode = "Crash"; break;
    case Mode::kTornWriteThenCrash: mode = "TornWriteThenCrash"; break;
    case Mode::kFailEio: mode = "FailEio"; break;
    case Mode::kTornWriteThenEnospc: mode = "TornWriteThenEnospc"; break;
  }
  return std::string(start) + "_" + mode;
}

class CrashAtEveryCall : public ::testing::TestWithParam<Case> {};

TEST_P(CrashAtEveryCall, RecoveryKeepsEveryPromise) {
  const Case c = GetParam();
  uint64_t faults_hit = 0, full_seen = 0;
  for (uint64_t target = 1;; ++target) {
    ASSERT_LT(target, 2000u) << "the workload never finished";
    SCOPED_TRACE("fault at call " + std::to_string(target));
    TempDir tmp;
    const std::string dir = tmp.file("spool");
    if (c.start == Start::kMessySpool) make_messy_spool(dir);

    const Outcome out = run_child(dir, c.mode, target);
    const bool crash_mode = c.mode == Mode::kCrash || c.mode == Mode::kTornWriteThenCrash;
    const int expected_fault_exit = crash_mode ? kExitCrashed : kExitFailStop;
    ASSERT_TRUE(out.exit_code == kExitFinished || out.exit_code == expected_fault_exit)
        << "child exit code " << out.exit_code;
    full_seen += out.promises.full;

    check_recovery(dir, out.promises);
    if (HasFailure()) return;  // one failing fault point is enough to read; don't repeat it for every later K
    if (!out.promises.fault_fired) {  // K is past the workload's last call
      ASSERT_EQ(out.exit_code, kExitFinished);
      break;
    }
    ++faults_hit;
  }
  std::printf("[ %s ] %llu fault points checked\n", name_of(c).c_str(), static_cast<unsigned long long>(faults_hit));
  EXPECT_GE(faults_hit, 15u);  // the workload has about 19 writes and over 100 calls in all
  if (c.mode == Mode::kTornWriteThenEnospc) {
    EXPECT_GT(full_seen, 0u) << "the ENOSPC -> kFull path never ran";
  }
}

INSTANTIATE_TEST_SUITE_P(
    Spool, CrashAtEveryCall,
    ::testing::Values(Case{Start::kEmptyDir, Mode::kCrash}, Case{Start::kEmptyDir, Mode::kTornWriteThenCrash},
                      Case{Start::kEmptyDir, Mode::kFailEio}, Case{Start::kEmptyDir, Mode::kTornWriteThenEnospc},
                      Case{Start::kMessySpool, Mode::kCrash}, Case{Start::kMessySpool, Mode::kTornWriteThenCrash},
                      Case{Start::kMessySpool, Mode::kFailEio},
                      Case{Start::kMessySpool, Mode::kTornWriteThenEnospc}),
    [](const ::testing::TestParamInfo<Case>& info) { return name_of(info.param); });

}  // namespace
}  // namespace eventflow
