#include "spool.h"

#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstdio>
#include <filesystem>
#include <map>
#include <random>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "crc32c.h"
#include "file_util.h"
#include "sys.h"

namespace eventflow {
namespace {

namespace fs = std::filesystem;

constexpr int kFormatVersion = 1;
constexpr uint64_t kMaxEpoch = (uint64_t{1} << 63) - 1;  // must fit PostgreSQL BIGINT

// `meta` and `committed` are tiny key=value text files with a checksum line, so they are readable with `cat` and
// a damaged one is detected instead of misread:
//
//   format=1
//   spool_epoch=7212650312774612501
//   crc32c=1a2b3c4d
std::string with_checksum(const std::string& body) {
  char line[32];
  std::snprintf(line, sizeof line, "crc32c=%08x\n", crc32c(body));
  return body + line;
}

std::map<std::string, std::string> parse_checked(const std::string& text, const std::string& path) {
  const auto bad = [&](const std::string& why) { return std::runtime_error(path + ": " + why); };
  const size_t pos = text.rfind("crc32c=");
  if (pos == std::string::npos || (pos > 0 && text[pos - 1] != '\n')) throw bad("missing checksum line");
  const std::string body = text.substr(0, pos);
  if (with_checksum(body) != text) throw bad("checksum mismatch (file is damaged)");

  std::map<std::string, std::string> fields;
  size_t start = 0;
  while (start < body.size()) {
    const size_t end = body.find('\n', start);
    const std::string line = body.substr(start, end - start);
    const size_t eq = line.find('=');
    if (eq == std::string::npos) throw bad("malformed line: " + line);
    fields[line.substr(0, eq)] = line.substr(eq + 1);
    start = end + 1;
  }
  return fields;
}

uint64_t parse_u64(const std::map<std::string, std::string>& fields, const std::string& key,
                   const std::string& path) {
  const auto it = fields.find(key);
  uint64_t value = 0;
  if (it == fields.end()) throw std::runtime_error(path + ": missing " + key);
  const std::string& s = it->second;
  const auto [end, ec] = std::from_chars(s.data(), s.data() + s.size(), value);
  if (ec != std::errc() || end != s.data() + s.size() || s.empty()) {
    throw std::runtime_error(path + ": " + key + " is not a number: " + s);
  }
  return value;
}

uint64_t random_epoch() {
  std::random_device random;  // the OS's secure random source (getrandom / /dev/urandom on Linux)
  uint64_t epoch = 0;
  while (epoch == 0) epoch = ((uint64_t{random()} << 32) | uint64_t{random()}) & kMaxEpoch;
  return epoch;
}

// "seg-42.log" → 42. Anything else → false.
bool parse_segment_name(const std::string& name, uint64_t* first_seq) {
  const std::string prefix = "seg-", suffix = ".log";
  if (name.size() <= prefix.size() + suffix.size() || name.compare(0, prefix.size(), prefix) != 0 ||
      name.compare(name.size() - suffix.size(), suffix.size(), suffix) != 0) {
    return false;
  }
  const char* begin = name.data() + prefix.size();
  const char* end = name.data() + name.size() - suffix.size();
  const auto [stop, ec] = std::from_chars(begin, end, *first_seq);
  return ec == std::errc() && stop == end && *first_seq >= 1;
}

uint64_t encoded_size(const std::vector<Record>& records) {
  uint64_t bytes = 0;
  for (const auto& r : records) bytes += kRecordHeaderBytes + r.payload.size();
  return bytes;
}

void remove_file(const std::string& path) {
  if (sys::unlink_file(path.c_str()) != 0) fail(errno, "unlink " + path);
}

}  // namespace

Spool::Spool(std::string dir, SpoolOptions options) : dir_(std::move(dir)), options_(options) {
  if (!fs::exists(dir_)) {
    fs::create_directories(dir_);
    fsync_dir(parent_dir(dir_));
  }
  if (fs::exists(dir_ + "/meta")) {
    recover();
  } else {
    create();
  }
}

Spool::~Spool() = default;

std::string Spool::path_of(uint64_t first_seq) const { return dir_ + "/seg-" + std::to_string(first_seq) + ".log"; }

void Spool::create() {
  for (const auto& entry : fs::directory_iterator(dir_)) {
    uint64_t first = 0;
    if (parse_segment_name(entry.path().filename().string(), &first)) {
      // Without meta there is no epoch for these records: refuse rather than invent a new identity for them.
      throw std::runtime_error(dir_ + ": segment files exist but meta is missing");
    }
  }
  epoch_ = random_epoch();
  write_file_atomic(dir_, "meta",
                    with_checksum("format=" + std::to_string(kFormatVersion) + "\nspool_epoch=" +
                                  std::to_string(epoch_) + "\n"));
  recovery_.created = true;
}

void Spool::recover() {
  const std::string meta_path = dir_ + "/meta";
  const auto meta = parse_checked(read_whole_file(meta_path), meta_path);
  if (parse_u64(meta, "format", meta_path) != kFormatVersion) {
    throw std::runtime_error(meta_path + ": unsupported format version");
  }
  epoch_ = parse_u64(meta, "spool_epoch", meta_path);
  if (epoch_ == 0 || epoch_ > kMaxEpoch) throw std::runtime_error(meta_path + ": spool_epoch out of range");

  const std::string committed_path = dir_ + "/committed";
  if (fs::exists(committed_path)) {
    committed_ = parse_u64(parse_checked(read_whole_file(committed_path), committed_path), "seq", committed_path);
  }

  std::vector<uint64_t> firsts;
  bool changed = false;  // anything deleted, so the directory needs an fsync
  for (const auto& entry : fs::directory_iterator(dir_)) {
    const std::string name = entry.path().filename().string();
    uint64_t first = 0;
    if (parse_segment_name(name, &first)) {
      firsts.push_back(first);
    } else if (name.size() > 4 && name.compare(name.size() - 4, 4, ".tmp") == 0) {
      remove_file(entry.path().string());  // a commit-marker write that crashed before its rename
      changed = true;
    }
  }
  std::sort(firsts.begin(), firsts.end());

  uint64_t prev_end = 0;               // end of the previous segment; 0 = none yet
  // The next seq that must still be on disk. It starts after the commit marker, so confirmed records missing from
  // disk are never reported as lost.
  uint64_t expected = committed_ + 1;
  for (const uint64_t first : firsts) {
    const std::string path = path_of(first);
    if (first < prev_end) throw std::runtime_error(path + ": overlaps the previous segment");
    if (first > expected) recovery_.lost_seq_ranges.emplace_back(expected, first - 1);

    RecoveryResult r = recover_segment(path);
    recovery_.truncated_bytes += r.truncated_bytes;
    for (size_t k = 0; k < r.records.size(); ++k) {
      if (r.records[k].seq != first + k) {
        // A record with a valid checksum but the wrong seq means a bug, not a crash: don't guess, stop.
        throw std::runtime_error(path + ": holds seq " + std::to_string(r.records[k].seq) + " where " +
                                 std::to_string(first + k) + " was expected");
      }
    }
    const uint64_t end = first + r.records.size();
    prev_end = end;
    expected = std::max(expected, end);
    if (r.records.empty()) {  // e.g. a crash right after creating a new segment
      remove_file(path);
      ++recovery_.segments_deleted;
      changed = true;
      continue;
    }
    segments_.push_back({first, end, encoded_size(r.records)});
  }

  // Never reuse a seq the server may already hold: if the confirmed marker is ahead of the data (a disk that lost
  // synced writes), continue after the marker.
  next_seq_ = std::max(expected, committed_ + 1);

  // Finish deletions a crash interrupted. The last segment stays: it is where appends go.
  while (segments_.size() > 1 && segments_.front().end_seq - 1 <= committed_) {
    remove_file(path_of(segments_.front().first_seq));
    segments_.erase(segments_.begin());
    ++recovery_.segments_deleted;
    changed = true;
  }
  for (const auto& s : segments_) total_bytes_ += s.bytes;
  if (changed) fsync_dir(dir_);
}

AppendResult Spool::append(const std::vector<std::string>& payloads) {
  if (payloads.empty()) throw std::invalid_argument("append needs at least one payload");
  std::string bytes;
  for (size_t i = 0; i < payloads.size(); ++i) encode_record(next_seq_ + i, payloads[i], bytes);
  if (total_bytes_ + bytes.size() > options_.max_spool_bytes) return {AppendStatus::kFull};

  // A segment holds consecutive seqs, so start a new one when the current one is full, or doesn't end at
  // next_seq_ (after recovery skipped seqs). An empty segment takes any batch, so a big batch can't get stuck.
  const bool rotate = segments_.empty() || segments_.back().end_seq != next_seq_ ||
                      (segments_.back().bytes > 0 &&
                       segments_.back().bytes + bytes.size() > options_.max_segment_bytes);
  if (rotate) {
    writer_.reset();  // every earlier append was already synced
    writer_ = std::make_unique<SegmentWriter>(path_of(next_seq_));
    segments_.push_back({next_seq_, next_seq_, 0});
  } else if (!writer_) {
    writer_ = std::make_unique<SegmentWriter>(path_of(segments_.back().first_seq));
  }

  try {
    writer_->append(bytes);
  } catch (const std::system_error& e) {
    // A full disk is backpressure, not a crash, as long as the writer cut off its partial write.
    const bool disk_full = e.code() == std::errc::no_space_on_device || e.code().value() == EDQUOT;
    if (disk_full && !writer_->broken()) return {AppendStatus::kFull};
    throw;
  }
  writer_->sync();  // the admission point: from here on these records survive a crash

  Segment& active = segments_.back();
  const uint64_t first_seq = next_seq_;
  active.end_seq += payloads.size();
  active.bytes += bytes.size();
  total_bytes_ += bytes.size();
  next_seq_ += payloads.size();
  return {AppendStatus::kAdmitted, first_seq};
}

std::vector<Record> Spool::read(uint64_t from_seq, size_t max_records) const {
  std::vector<Record> out;
  for (const Segment& s : segments_) {
    if (out.size() >= max_records) break;
    if (s.end_seq <= from_seq) continue;
    // Reads the whole segment. Fine at today's sizes; the sender will want an index of record offsets.
    ScanResult scan = scan_records(read_whole_file(path_of(s.first_seq)));
    for (Record& r : scan.records) {
      if (r.seq >= s.end_seq || out.size() >= max_records) break;
      if (r.seq >= from_seq) out.push_back(std::move(r));
    }
  }
  return out;
}

void Spool::commit(uint64_t seq) {
  if (seq <= committed_) return;
  if (seq >= next_seq_) throw std::invalid_argument("commit past the last admitted seq");
  write_file_atomic(dir_, "committed", with_checksum("seq=" + std::to_string(seq) + "\n"));
  committed_ = seq;

  bool deleted = false;
  while (segments_.size() > 1 && segments_.front().end_seq - 1 <= committed_) {
    remove_file(path_of(segments_.front().first_seq));
    total_bytes_ -= segments_.front().bytes;
    segments_.erase(segments_.begin());
    deleted = true;
  }
  if (deleted) fsync_dir(dir_);
}

}  // namespace eventflow
