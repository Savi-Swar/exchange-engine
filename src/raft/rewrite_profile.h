// Where the time of one log rewrite (LogStore::replace_log after an image) goes,
// part by part, over many rewrites. Diagnostics only: nothing here decides
// anything. One thread adds (the Raft loop, which calls replace_log); any thread
// reads while it does.
//
// The parts, in order (FileLogStore::replace_log on its default path, the swap):
//   close   fclose of the open log (its writes were already flushed)
//   create  fopen of the new file, raft.log.tmp
//   write   the header and every entry after the image, into stdio's buffer
//           (which writes to the file each time it fills)
//   flush   fclose of the new file: the buffer's last write, then the close
//   aside   rename of raft.log to raft.log.old.<n>
//   rename  rename of raft.log.tmp to raft.log
//   open    fopen of raft.log for appending
// In the v2 store (raft::FileLogStore, --raft-files v2, the default) close is the hand-over of
// the old descriptor, starting with any wait for an extension in flight (also an
// extension stall), and open ends with the hand-off to the extender (the old file
// to close, a wake), so the parts cover the step.
// and, for the whole rewrite, the thread's own CPU time (cpu) and its context
// switches: voluntary (it waited, for the disk or a lock) and involuntary (it
// was runnable and another thread got the CPU). Wall time minus CPU time is
// time the thread did not run.
#pragma once

#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <optional>

#include "raft/stage_stats.h"

namespace raft {

enum class RewritePart : std::size_t {
  Close,
  Create,
  Write,
  Flush,
  Aside,
  Rename,
  Open,
  Cpu,
  kCount
};

inline const char* rewrite_part_name(RewritePart p) {
  switch (p) {
    case RewritePart::Close:
      return "rewrite_close";
    case RewritePart::Create:
      return "rewrite_create";
    case RewritePart::Write:
      return "rewrite_write";
    case RewritePart::Flush:
      return "rewrite_flush";
    case RewritePart::Aside:
      return "rewrite_aside";
    case RewritePart::Rename:
      return "rewrite_rename";
    case RewritePart::Open:
      return "rewrite_open";
    case RewritePart::Cpu:
      return "rewrite_cpu";
    case RewritePart::kCount:
      break;
  }
  return "?";
}

struct RewriteProfile {
  std::array<StageStat, static_cast<std::size_t>(RewritePart::kCount)> parts;
  // On the swap path: entries written (the image's header not counted), and the
  // bytes of the files written. The other paths time their whole write as
  // `write` and count neither.
  std::atomic<uint64_t> entries{0};
  std::atomic<uint64_t> bytes{0};
  std::atomic<uint64_t> voluntary_switches{0}, involuntary_switches{0};

  StageStat& part(RewritePart p) { return parts[static_cast<std::size_t>(p)]; }
  const StageStat& part(RewritePart p) const { return parts[static_cast<std::size_t>(p)]; }

  // The adding thread only.
  static void bump(std::atomic<uint64_t>& a, uint64_t by) {
    a.store(a.load(std::memory_order_relaxed) + by, std::memory_order_relaxed);
  }
};

// The calling thread's CPU time and context switches, read at the start and end
// of a rewrite. Switch counts are Linux's (RUSAGE_THREAD); elsewhere they stay 0.
struct ThreadUsage {
  std::chrono::nanoseconds cpu{0};
  uint64_t voluntary = 0, involuntary = 0;

  static ThreadUsage now() {
    ThreadUsage u;
    timespec ts{};
    if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts) == 0)
      u.cpu = std::chrono::seconds(ts.tv_sec) + std::chrono::nanoseconds(ts.tv_nsec);
#ifdef RUSAGE_THREAD
    rusage ru{};
    if (getrusage(RUSAGE_THREAD, &ru) == 0) {
      u.voluntary = static_cast<uint64_t>(ru.ru_nvcsw);
      u.involuntary = static_cast<uint64_t>(ru.ru_nivcsw);
    }
#endif
    return u;
  }
};

// The calling thread's run-queue wait so far: the nanoseconds it was runnable but
// not running (field 2 of /proc/thread-self/schedstat, Linux's run_delay). The
// kernel adds a preemption to it when the thread runs again, so a difference of
// two reads holds every preemption between them in full. Empty where it is not
// reported: other systems, the file cannot be read, or it reads all zeros (the
// kernel keeps no scheduler info then; a running thread has some time on the CPU).
inline std::optional<uint64_t> thread_run_delay_ns() {
#ifdef __linux__
  const int fd = ::open("/proc/thread-self/schedstat", O_RDONLY | O_CLOEXEC);
  if (fd < 0) return std::nullopt;
  char buf[128];
  const ssize_t n = ::read(fd, buf, sizeof buf - 1);
  ::close(fd);
  if (n <= 0) return std::nullopt;
  buf[n] = '\0';
  unsigned long long on_cpu = 0, delay = 0;
  if (std::sscanf(buf, "%llu %llu", &on_cpu, &delay) != 2) return std::nullopt;
  if (on_cpu == 0 && delay == 0) return std::nullopt;
  return static_cast<uint64_t>(delay);
#else
  return std::nullopt;
#endif
}

}  // namespace raft
