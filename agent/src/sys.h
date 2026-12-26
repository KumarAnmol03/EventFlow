#pragma once

#include <sys/types.h>

#include <cstddef>
#include <cstdint>

namespace eventflow::sys {

// Every system call that changes what is on disk goes through these wrappers, so a test can crash the agent, or
// make the call fail, at each one in turn (tests/crash_test.cc). Reads don't: they can't change the disk.
enum class Op { kCreate, kWrite, kTruncate, kSync, kRename, kUnlink };

const char* to_string(Op op);

// What a fault hook wants to happen to one call.
struct Fault {
  int error = 0;                 // nonzero: the call does nothing and fails with this errno
  size_t max_bytes = SIZE_MAX;   // kWrite only: write at most this many bytes (a short write)
};

// Test-only; null in production. Called before every wrapped call with the operation and, for kWrite, the byte
// count. A hook may also end the process, which is how the crash test simulates `kill -9` at that exact point.
using FaultHook = Fault (*)(Op op, size_t bytes);
void set_fault_hook(FaultHook hook);

int open_file(const char* path, int flags, mode_t mode);  // a kCreate only when flags has O_CREAT
ssize_t write_some(int fd, const void* data, size_t n);  // may write less than n, like write()
int truncate_file(int fd, off_t size);
int sync_data(int fd);  // fdatasync on Linux; plain fsync elsewhere (macOS dev builds, see failure-model.md)
int sync_all(int fd);   // fsync: data and all metadata; used for directories and small files
int rename_file(const char* from, const char* to);
int unlink_file(const char* path);

}  // namespace eventflow::sys
