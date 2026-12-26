// Where a replica keeps what Raft must not lose: the term and vote, the
// snapshot, the log.
//
// The host (server/replica.h) decides what changed since its last pass and
// calls one method per kind of change, from its Raft loop only, before anything
// leaves the node. A store returns from each call once the change is as durable
// as that store makes it; a change it cannot make ends the process, because a
// replica that answers after a lost write breaks Raft's promises (a vote given
// twice, an acknowledged entry gone).
//
// Two stores: raft::FileLogStore (raft/file_log_store.h; raft.log, raft.meta and
// raft.snap in a directory, the default) and, behind the same calls, a store
// that keeps the same state in an rkv cluster.
#pragma once

#include <cstddef>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "raft/raft.h"

namespace raft {

struct RewriteProfile;  // raft/rewrite_profile.h
struct StoreSyncStats;  // raft/stage_stats.h

// Thrown by a store method that gave up on a change after request_stop(): the
// change may or may not be in the store, as after a crash at that point. The host
// ends its loop there. A change the store makes durable on its own thread
// (trailing_durability()) may already have left the node: acknowledgements and
// the leader's own count wait for durable_index(), so nothing counted rests on it.
struct StoreStopped : std::runtime_error {
  using std::runtime_error::runtime_error;
};

class LogStore {
 public:
  virtual ~LogStore() = default;

  // Called once, before any other method. Everything the store holds, checked:
  // the log continues the snapshot and log[i].index == snapshot_index + i + 1.
  // What a crash explains is repaired (a torn last record is dropped). Damage a
  // crash does not explain ends the process with exit code 3: entries a quorum
  // counted may be among it.
  virtual PersistentState load() = 0;

  // The term and the vote. A vote that does not reach the store could be given
  // twice in one term.
  virtual void save_meta(Term term, const std::optional<NodeId>& voted_for) = 0;

  // A new snapshot (the host's own compaction, or one installed from the
  // leader). The host calls replace_log() right after it, in the same pass.
  virtual void save_snapshot(Index index, Term term, const std::string& image) = 0;

  // Optional, and the one method that may run on another thread than the rest
  // (the host's image thread, replica.h): store `image` as the snapshot now,
  // unless the store already holds one at or past `index` (one installed from
  // the leader in the meantime), in which case it is dropped. The image is of
  // applied entries, so the log may still start below it; load() accepts that.
  // A later save_snapshot() of the same index and term writes nothing. False:
  // not supported, and save_snapshot() writes the image itself.
  virtual bool publish_snapshot(Index index, Term term, const std::string& image) {
    (void)index;
    (void)term;
    (void)image;
    return false;
  }

  // The log is now exactly `log`, following (base, base_term): a conflict cut
  // it back, or a snapshot compacted it. Durable on return, whatever
  // trailing_durability() says.
  virtual void replace_log(Index base, Term base_term, const std::vector<Entry>& log) = 0;

  // Optional: a compaction and nothing else. The log is unchanged but for its
  // entries at or below `base`, which a snapshot the store already holds covers
  // (save_snapshot() or publish_snapshot() of `base` or later has returned). No
  // entry above `base` changes, so durable_index() does not move. The host calls
  // it in place of replace_log() for such a change, and then append() for what is
  // new. False: not supported (or no such snapshot is held yet), and the host
  // calls replace_log() as before.
  virtual bool compact(Index base, Term base_term) {
    (void)base;
    (void)base_term;
    return false;
  }

  // log[from..] are new behind what the store holds; `last` is the index of
  // log.back(). Durable on return unless trailing_durability().
  virtual void append(const std::vector<Entry>& log, std::size_t from, Index last) = 0;

  // Optional: remove whatever replace_log() left to remove (files it renamed
  // aside). The host calls it off its loop where it can, after a rewrite; any
  // thread, and cheap when there is nothing.
  virtual void drop_replaced() {}
  // For reports: whether the store syncs each published image and renames new
  // files over the old ones (FileLogStore with fsync or --raft-rename-over).
  virtual bool renames_over() const { return false; }
  // For reports: the time of each part of replace_log(), if the store times them
  // (FileLogStore does on its default path; raft/rewrite_profile.h).
  virtual const RewriteProfile* rewrite_profile() const { return nullptr; }
  // For reports: the cost of the store's syncs and log extensions, if it keeps
  // them (FileLogStore does). The host takes the extension stalls' time out of
  // an append's in its slow-pass line (PassPart::Extend).
  virtual const StoreSyncStats* sync_stats() const { return nullptr; }

  // Trailing durability (raft::Config::durable_acks): append() returns once the
  // entries are written, and the store makes them durable afterwards, off the
  // host's loop. durable_index() is how far that has got in the current log (0:
  // nothing since the last replace_log() or load()), and on_durable runs, on a
  // thread of the store's, each time it moves. The host turns durable_acks on
  // exactly when this is true.
  virtual bool trailing_durability() const { return false; }
  virtual Index durable_index() const { return 0; }
  virtual void start(std::function<void()> on_durable) { (void)on_durable; }
  // Waits for whatever start() set going.
  virtual void stop() {}
  // Trailing durability: the store's own thread gave up a write after
  // request_stop() (it threw StoreStopped there). The change may or may not be in
  // the store. Every later call throws StoreStopped, and the host's stop() reads
  // this, so the process ends as after a StoreStopped from one of the host's calls.
  virtual bool abandoned() const { return false; }
  // From another thread, before the host joins its loop: a method still retrying
  // an unavailable store may then give up (after the store's grace) and throw
  // StoreStopped. A store that never retries without bound ignores it.
  virtual void request_stop() {}
};

}  // namespace raft
