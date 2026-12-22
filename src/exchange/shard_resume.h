// Resuming an unreplicated shard from its own logs (exchange_server --resume).
//
// A competition day can be longer than one CI job, so it runs as consecutive jobs
// on different machines that hand the shard's log directory from one to the next.
// The next job's shard rebuilds its state by applying every message of input.bin
// from an empty state, through the same apply_state the server runs live, and
// compares each message's events with events.bin byte for byte. Only if every
// event matches, and neither file has anything left over, does it adopt the state
// and append to the same files; otherwise it refuses and changes nothing on disk.
// So the logs a resumed shard writes are one history that `replay input.bin`
// reproduces from the start, across every job that wrote it.
#pragma once

#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "exchange/market_data.h"
#include "exchange/risk.h"
#include "exchange/shard_state.h"
#include "exchange/types.h"

namespace exchange {

struct ResumeResult {
  bool ok = false;
  uint64_t messages = 0;  // messages applied (all of input.bin when ok)
  uint64_t events = 0;    // events produced and matched (all of events.bin when ok)
  std::string why;        // the first difference, when not ok
};

namespace resume_detail {

inline bool file_size(const std::string& p, uint64_t& out) {
  struct stat st{};
  if (::stat(p.c_str(), &st) != 0) return false;
  out = static_cast<uint64_t>(st.st_size);
  return true;
}

inline std::string event_text(const Event& e) {
  char b[200];
  std::snprintf(b, sizeof b,
                "type %u aux %u symbol %u seq %llu id1 %llu id2 %llu price %lld qty %lld",
                static_cast<unsigned>(e.type), static_cast<unsigned>(e.aux),
                static_cast<unsigned>(e.symbol), static_cast<unsigned long long>(e.seq),
                static_cast<unsigned long long>(e.id1), static_cast<unsigned long long>(e.id2),
                static_cast<long long>(e.price), static_cast<long long>(e.qty));
  return b;
}

}  // namespace resume_detail

// Applies `dir`/input.bin to the given (empty) state and checks every event
// against `dir`/events.bin. On success the state holds the end of the history and
// `sink` its last sequence number. On failure the state is partly applied and must
// be discarded; the files are only read.
template <class Eng>
ResumeResult resume_from_logs(const std::string& dir, const ShardLayout& layout,
                              RiskEngine<Eng>& engine, MarketDataBuilder& md, EventSink& sink,
                              std::vector<MdUpdate>& upd) {
  ResumeResult r;
  const std::string in = dir + "/input.bin", out = dir + "/events.bin", base = dir + "/logs.base";
  uint64_t in_bytes = 0, ev_bytes = 0, base_bytes = 0;
  if (resume_detail::file_size(base, base_bytes)) {
    // A replica's later segment: the history before it is not in these files.
    r.why = base + " exists: these logs start after a snapshot, not at the beginning";
    return r;
  }
  if (!resume_detail::file_size(in, in_bytes)) {
    r.why = in + ": " + std::strerror(errno) + " (nothing to resume)";
    return r;
  }
  if (!resume_detail::file_size(out, ev_bytes)) {
    r.why = out + ": " + std::strerror(errno);
    return r;
  }
  if (in_bytes % sizeof(Message) != 0) {
    r.why = in + " ends in a partial message (" + std::to_string(in_bytes) + " bytes)";
    return r;
  }
  if (ev_bytes % sizeof(Event) != 0) {
    r.why = out + " ends in a partial event (" + std::to_string(ev_bytes) + " bytes)";
    return r;
  }
  const uint64_t n_msgs = in_bytes / sizeof(Message), n_evs = ev_bytes / sizeof(Event);
  FILE* fi = std::fopen(in.c_str(), "rb");
  FILE* fe = std::fopen(out.c_str(), "rb");
  if (!fi || !fe) {
    r.why = std::string(!fi ? in : out) + ": " + std::strerror(errno);
    if (fi) std::fclose(fi);
    if (fe) std::fclose(fe);
    return r;
  }
  constexpr size_t kChunk = size_t{1} << 16;
  std::vector<Message> msgs(kChunk);
  std::vector<Event> logged(kChunk);
  size_t have = 0, at = 0;  // logged[at, have): read from events.bin, not yet matched
  bool failed = false;
  while (!failed && r.messages < n_msgs) {
    const size_t want = static_cast<size_t>(std::min<uint64_t>(kChunk, n_msgs - r.messages));
    if (std::fread(msgs.data(), sizeof(Message), want, fi) != want) {
      r.why = in + ": short read";
      failed = true;
      break;
    }
    for (size_t i = 0; i < want; ++i) {
      apply_state(layout, engine, md, sink, upd, msgs[i]);
      for (const Event& e : sink.events) {
        if (at == have) {
          const size_t left = static_cast<size_t>(std::min<uint64_t>(kChunk, n_evs - r.events));
          have = left ? std::fread(logged.data(), sizeof(Event), left, fe) : 0;
          at = 0;
          if (have == 0) {
            r.why = "message " + std::to_string(r.messages) + " produced event " +
                    std::to_string(r.events) + " but " + out + " ends after " +
                    std::to_string(n_evs) + " events";
            failed = true;
            break;
          }
        }
        if (std::memcmp(&e, &logged[at], sizeof(Event)) != 0) {
          r.why = "message " + std::to_string(r.messages) + ", event " + std::to_string(r.events) +
                  ": replay gives {" + resume_detail::event_text(e) + "}, " + out + " has {" +
                  resume_detail::event_text(logged[at]) + "}";
          failed = true;
          break;
        }
        ++at;
        ++r.events;
      }
      if (failed) break;
      ++r.messages;
    }
  }
  std::fclose(fi);
  std::fclose(fe);
  if (failed) return r;
  if (r.events != n_evs) {
    r.why = out + " has " + std::to_string(n_evs - r.events) + " events after the " +
            std::to_string(r.events) + " that the " + std::to_string(n_msgs) +
            " messages of input.bin produce";
    return r;
  }
  r.ok = true;
  return r;
}

}  // namespace exchange
