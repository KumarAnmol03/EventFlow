#include "file_util.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <system_error>

namespace eventflow {

void fail(int err, const std::string& what) { throw std::system_error(err, std::generic_category(), what); }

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

void write_file_atomic(const std::string& dir, const std::string& name, std::string_view contents) {
  const std::string tmp = dir + "/" + name + ".tmp";
  const std::string final_path = dir + "/" + name;
  const int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (fd < 0) fail(errno, "open " + tmp);
  {
    const FdCloser closer{fd};
    size_t done = 0;
    while (done < contents.size()) {
      const ssize_t n = ::write(fd, contents.data() + done, contents.size() - done);
      if (n < 0) {
        if (errno == EINTR) continue;
        fail(errno, "write " + tmp);
      }
      done += static_cast<size_t>(n);
    }
    if (::fsync(fd) != 0) fail(errno, "fsync " + tmp);
  }
  if (::rename(tmp.c_str(), final_path.c_str()) != 0) fail(errno, "rename " + tmp);
  fsync_dir(dir);
}

std::string read_fd(int fd, const std::string& path) {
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
  return data;
}

std::string read_whole_file(const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) fail(errno, "open " + path);
  const FdCloser closer{fd};
  return read_fd(fd, path);
}

FdCloser::~FdCloser() { ::close(fd); }

}  // namespace eventflow
