// How far raft.log is durable when another thread does the fsync
// (raft::Config::durable_acks, --raft-fsync-async).
//
// The loop appends and says how far it has written; a syncer thread takes a
// ticket, fsyncs with no lock held, and hands the ticket back. When the loop
// replaces the file (a conflict truncated the log, or a snapshot compacted it)
// it writes and syncs the new file itself, and nothing learned about the old
// one may count any more: not the mark of an earlier sync, and not a sync that
// is in flight. Two rules hold that, and both are easy to lose in a host full
// of threads, so they live here where a test can reach them without one:
//
//   - replaced() starts a new generation and forgets both marks;
//   - finish() counts a sync only for the generation its ticket was taken in.
//
// A failed fsync is different: it stops the caller whatever the generation. The
// ticket says which file the sync was asked for, not which file the caller had
// open. A syncer that opens the path after the loop renamed the new file into
// place fsyncs the new file under the old ticket, and after a failed fsync the
// kernel may drop the dirty pages and report the next one clean.
//
// No locking of its own: the caller holds one mutex around every call.
#pragma once

#include <algorithm>
#include <cstdint>

namespace raft {

class SyncLedger {
 public:
  struct Ticket {
    uint64_t gen = 0;   // which file
    uint64_t upto = 0;  // last index written to it when the sync started
  };
  enum class Result { Counted, Stale, Failed };

  // The loop appended to the current file: everything up to `last` is written.
  void wrote(uint64_t last) { want_ = last; }
  // The loop replaced the file and synced the new one itself.
  void replaced() {
    ++gen_;
    want_ = done_ = 0;
  }
  // Something is written that no returned sync covers.
  bool pending() const { return want_ > done_; }
  Ticket begin() const { return Ticket{gen_, want_}; }
  // The fsync begun at `t` returned. Failed: it failed, of whichever file; the
  // kernel may have dropped the dirty pages, and the caller must stop. Stale: it
  // succeeded, but the file was replaced meanwhile, so it counts for nothing.
  Result finish(Ticket t, bool ok) {
    if (!ok) return Result::Failed;
    if (t.gen != gen_) return Result::Stale;
    done_ = std::max(done_, t.upto);
    return Result::Counted;
  }
  // The last index a counted sync of the current file covers (0: none yet).
  uint64_t done() const { return done_; }
  uint64_t gen() const { return gen_; }

 private:
  uint64_t gen_ = 1;
  uint64_t want_ = 0;
  uint64_t done_ = 0;
};

}  // namespace raft
