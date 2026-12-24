#pragma once

#include <string>
#include <string_view>

namespace eventflow {

// Throws std::system_error for `err` (an errno value); `what` is usually "<operation> <path>".
[[noreturn]] void fail(int err, const std::string& what);

// fdatasync on Linux; plain fsync elsewhere (macOS dev builds only, see failure-model.md). Returns 0, or -1 + errno.
int data_sync(int fd);

std::string parent_dir(const std::string& path);

// fsyncs a directory, making file creations, renames and deletions in it durable.
void fsync_dir(const std::string& dir);

// Replaces dir/name so that after a crash it holds either the old or the new contents, never a mix:
// write dir/name.tmp → fsync it → rename it over dir/name → fsync dir. rename() is atomic on POSIX filesystems.
void write_file_atomic(const std::string& dir, const std::string& name, std::string_view contents);

// Reads all of an open file. Throws std::system_error.
std::string read_fd(int fd, const std::string& path);

// Reads a whole file. Throws std::system_error (code ENOENT if it doesn't exist).
std::string read_whole_file(const std::string& path);

struct FdCloser {
  int fd;
  ~FdCloser();
};

}  // namespace eventflow
