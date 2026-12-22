#include "segment.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <system_error>
#include <utility>

namespace eventflow {
namespace {

[[noreturn]] void fail(int err, const std::string& what) {
  throw std::system_error(err, std::generic_category(), what);
}

int data_sync(int fd) {
#if defined(__linux__)
  return ::fdatasync(fd);  // flushes data plus the metadata needed to read it back (size), skips e.g. mtime
#else
  return ::fsync(fd);  // macOS dev builds only; it doesn't flush the drive cache (see failure-model.md)
#endif
}

std::string parent_dir(const std::string& path) {
  const auto slash = path.find_last_of('/');
  if (slash == std::string::npos) return ".";
  if (slash == 0) return "/";
  return path.substr(0, slash);
}

void fsync_dir(const std::string& dir) {
  const int fd = ::open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (fd < 0) fail(errno, "open " + dir);
  const int rc = ::fsync(fd);
  const int err = errno;
  ::close(fd);
  if (rc != 0) fail(err, "fsync " + dir);
}

struct FdCloser {
  int fd;
  ~FdCloser() { ::close(fd); }
};

}  // namespace

SegmentWriter::SegmentWriter(std::string path) : path_(std::move(path)) {
  struct stat st {};
  const bool existed = ::stat(path_.c_str(), &st) == 0;
  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd_ < 0) fail(errno, "open " + path_);
  try {
    if (::fstat(fd_, &st) != 0) fail(errno, "fstat " + path_);
    size_ = static_cast<uint64_t>(st.st_size);
    if (!existed) fsync_dir(parent_dir(path_));
  } catch (...) {
    ::close(fd_);
    throw;
  }
}

SegmentWriter::~SegmentWriter() {
  if (fd_ >= 0) ::close(fd_);
}

void SegmentWriter::check_usable() const {
  if (broken_) fail(EIO, "segment writer stopped after an earlier failure: " + path_);
}

void SegmentWriter::append(std::string_view bytes) {
  check_usable();
  size_t done = 0;
  while (done < bytes.size()) {  // write() may write less than asked, e.g. when the disk is nearly full
    const ssize_t n = ::write(fd_, bytes.data() + done, bytes.size() - done);
    if (n < 0) {
      if (errno == EINTR) continue;
      const int err = errno;
      // Cut off the partial record. If even that fails, later records would land behind garbage, and recovery
      // would truncate them away: stop accepting writes instead.
      if (::ftruncate(fd_, static_cast<off_t>(size_)) != 0) broken_ = true;
      fail(err, "write " + path_);
    }
    done += static_cast<size_t>(n);
  }
  size_ += bytes.size();
}

void SegmentWriter::sync() {
  check_usable();
  if (data_sync(fd_) != 0) {
    const int err = errno;
    // Never retry a failed fsync: Linux may already have dropped the unwritten pages and marked them clean, so a
    // second call can "succeed" without the data being on disk (the 2018 PostgreSQL "fsyncgate").
    broken_ = true;
    fail(err, "fdatasync " + path_);
  }
}

RecoveryResult recover_segment(const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  if (fd < 0) fail(errno, "open " + path);
  const FdCloser closer{fd};

  struct stat st {};
  if (::fstat(fd, &st) != 0) fail(errno, "fstat " + path);
  std::string data(static_cast<size_t>(st.st_size), '\0');
  size_t done = 0;
  while (done < data.size()) {
    const ssize_t n = ::pread(fd, data.data() + done, data.size() - done, static_cast<off_t>(done));
    if (n < 0) {
      if (errno == EINTR) continue;
      fail(errno, "read " + path);
    }
    if (n == 0) break;
    done += static_cast<size_t>(n);
  }
  data.resize(done);

  ScanResult scan = scan_records(data);
  RecoveryResult result{std::move(scan.records), data.size() - scan.valid_bytes, scan.stop};
  if (result.truncated_bytes > 0) {
    if (::ftruncate(fd, static_cast<off_t>(scan.valid_bytes)) != 0) fail(errno, "ftruncate " + path);
    if (data_sync(fd) != 0) fail(errno, "fdatasync " + path);
  }
  return result;
}

}  // namespace eventflow
