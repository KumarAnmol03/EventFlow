#include "sys.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdio>

namespace eventflow::sys {
namespace {

std::atomic<FaultHook> g_hook{nullptr};

// Returns the fault to apply, or a no-op fault when no hook is set (the production path: one atomic load).
Fault ask(Op op, size_t bytes = 0) {
  const FaultHook hook = g_hook.load(std::memory_order_acquire);
  return hook ? hook(op, bytes) : Fault{};
}

}  // namespace

const char* to_string(Op op) {
  switch (op) {
    case Op::kCreate: return "create";
    case Op::kWrite: return "write";
    case Op::kTruncate: return "truncate";
    case Op::kSync: return "sync";
    case Op::kRename: return "rename";
    case Op::kUnlink: return "unlink";
  }
  return "unknown";
}

void set_fault_hook(FaultHook hook) { g_hook.store(hook, std::memory_order_release); }

int open_file(const char* path, int flags, mode_t mode) {
  if ((flags & O_CREAT) != 0) {
    if (const Fault f = ask(Op::kCreate); f.error != 0) {
      errno = f.error;
      return -1;
    }
  }
  return ::open(path, flags, mode);
}

ssize_t write_some(int fd, const void* data, size_t n) {
  const Fault f = ask(Op::kWrite, n);
  if (f.error != 0) {
    errno = f.error;
    return -1;
  }
  return ::write(fd, data, std::min(n, f.max_bytes));
}

int truncate_file(int fd, off_t size) {
  if (const Fault f = ask(Op::kTruncate); f.error != 0) {
    errno = f.error;
    return -1;
  }
  return ::ftruncate(fd, size);
}

int sync_data(int fd) {
  if (const Fault f = ask(Op::kSync); f.error != 0) {
    errno = f.error;
    return -1;
  }
#if defined(__linux__)
  return ::fdatasync(fd);  // flushes data plus the metadata needed to read it back (size), skips e.g. mtime
#else
  return ::fsync(fd);  // macOS dev builds only; it doesn't flush the drive cache (see failure-model.md)
#endif
}

int sync_all(int fd) {
  if (const Fault f = ask(Op::kSync); f.error != 0) {
    errno = f.error;
    return -1;
  }
  return ::fsync(fd);
}

int rename_file(const char* from, const char* to) {
  if (const Fault f = ask(Op::kRename); f.error != 0) {
    errno = f.error;
    return -1;
  }
  return ::rename(from, to);
}

int unlink_file(const char* path) {
  if (const Fault f = ask(Op::kUnlink); f.error != 0) {
    errno = f.error;
    return -1;
  }
  return ::unlink(path);
}

}  // namespace eventflow::sys
