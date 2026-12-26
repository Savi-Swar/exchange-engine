#include "rkv/rkv_log_store.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <thread>

#include "raft/raft_log.h"

namespace rkv {

namespace {

void put_u64(Bytes& b, std::uint64_t v) {
  for (unsigned i = 0; i < 8; ++i) b.push_back(static_cast<std::uint8_t>(v >> (8 * i)));
}
void put_u32(Bytes& b, std::uint32_t v) {
  for (unsigned i = 0; i < 4; ++i) b.push_back(static_cast<std::uint8_t>(v >> (8 * i)));
}
std::uint64_t get_u64(const Bytes& b, std::size_t at) {
  std::uint64_t v = 0;
  for (unsigned i = 0; i < 8; ++i) v |= static_cast<std::uint64_t>(b[at + i]) << (8 * i);
  return v;
}
std::uint32_t get_u32(const Bytes& b, std::size_t at) {
  std::uint32_t v = 0;
  for (unsigned i = 0; i < 4; ++i) v |= static_cast<std::uint32_t>(b[at + i]) << (8 * i);
  return v;
}

std::string hex_fixed(std::uint64_t v, int digits) {
  static constexpr char kDigits[] = "0123456789abcdef";
  std::string s(static_cast<std::size_t>(digits), '0');
  for (int i = digits - 1; i >= 0 && v != 0; --i, v >>= 4) s[static_cast<std::size_t>(i)] = kDigits[v & 15];
  return s;
}

// Parses exactly `digits` lowercase hex digits.
bool parse_hex(const std::string& s, std::size_t at, std::size_t digits, std::uint64_t& out) {
  if (s.size() != at + digits) return false;
  out = 0;
  for (std::size_t i = at; i < s.size(); ++i) {
    const char c = s[i];
    std::uint64_t d = 0;
    if (c >= '0' && c <= '9') {
      d = static_cast<std::uint64_t>(c - '0');
    } else if (c >= 'a' && c <= 'f') {
      d = static_cast<std::uint64_t>(c - 'a' + 10);
    } else {
      return false;
    }
    out = out << 4 | d;
  }
  return true;
}

Bytes to_bytes(const std::string& s) { return Bytes(s.begin(), s.end()); }
std::string to_string(const Bytes& b) { return std::string(b.begin(), b.end()); }

constexpr std::size_t kManifestBytes = 8 + 8 + 8 + 4 + 4;
constexpr std::size_t kMetaBytes = 8 + 4;

}  // namespace

Result<StoreUrl> parse_store_url(const std::string& url) {
  using R = Result<StoreUrl>;
  const std::string scheme = "rkv://";
  if (url.compare(0, scheme.size(), scheme) != 0) return R::fail("store url must start with rkv://");
  const std::string rest = url.substr(scheme.size());
  const auto slash = rest.find('/');
  if (slash == std::string::npos) return R::fail("store url needs /<namespace>");
  StoreUrl u;
  const std::string hosts = rest.substr(0, slash);
  std::size_t pos = 0;
  while (pos <= hosts.size()) {
    auto comma = hosts.find(',', pos);
    if (comma == std::string::npos) comma = hosts.size();
    const std::string h = hosts.substr(pos, comma - pos);
    if (h.empty() || h.rfind(':') == std::string::npos) return R::fail("bad address '" + h + "'");
    u.addrs.push_back(h);
    pos = comma + 1;
  }
  std::string path = rest.substr(slash + 1);
  const auto q = path.find('?');
  if (q != std::string::npos) {
    const std::string query = path.substr(q + 1);
    path = path.substr(0, q);
    const std::string key = "cluster=";
    if (query.compare(0, key.size(), key) != 0 || query.size() == key.size()) {
      return R::fail("the only query parameter is cluster=N");
    }
    std::uint64_t n = 0;
    for (std::size_t i = key.size(); i < query.size(); ++i) {
      const char c = query[i];
      if (c < '0' || c > '9') return R::fail("cluster must be a decimal number");
      const auto d = static_cast<std::uint64_t>(c - '0');
      if (n > (UINT64_MAX - d) / 10) return R::fail("cluster out of range");
      n = n * 10 + d;
    }
    u.cluster = n;
  }
  if (path.empty()) return R::fail("store url needs a namespace");
  for (char c : path) {
    const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                    c == '.' || c == '_' || c == '-';
    if (!ok) return R::fail("namespace may hold only [A-Za-z0-9._-]");
  }
  u.ns = path;
  return R::ok(std::move(u));
}

RkvLogStore::RkvLogStore(Options o) : o_(std::move(o)) {
  if (o_.chunk_bytes == 0) o_.chunk_bytes = 1;
  if (o_.scan_page == 0) o_.scan_page = 1;
  client_ = std::make_unique<Client>(o_.client);
  prefix_ = "x/" + o_.ns + "/" + std::to_string(o_.shard) + "/r" + std::to_string(o_.replica) + "/";
}

RkvLogStore::~RkvLogStore() {
  stop();
  if (published_ || compactions_ || waited_[0] || waited_[1] || waited_[2]) {
    std::fprintf(stderr,
                 "replica %u: rkv store: %llu images published and %llu compactions off the loop; "
                 "the loop waited for %llu meta, %llu snapshot and %llu replace requests\n",
                 o_.replica, static_cast<unsigned long long>(published_.load()),
                 static_cast<unsigned long long>(compactions_.load()),
                 static_cast<unsigned long long>(waited_[0].load()),
                 static_cast<unsigned long long>(waited_[1].load()),
                 static_cast<unsigned long long>(waited_[2].load()));
  }
  if (put_count_ == 0) return;
  std::vector<std::uint32_t> v(put_micros_.begin(), put_micros_.end());
  std::sort(v.begin(), v.end());
  auto pct = [&](double p) {
    return v[std::min(v.size() - 1, static_cast<std::size_t>(p * static_cast<double>(v.size())))];
  };
  std::fprintf(stderr,
               "replica %u: rkv store put latency over the last %zu of %llu puts: p50 %u us, "
               "p90 %u us, p99 %u us, max %u us\n",
               o_.replica, v.size(), static_cast<unsigned long long>(put_count_), pct(0.5), pct(0.9),
               pct(0.99), put_max_);
}

std::string RkvLogStore::log_key(raft::Index i) const { return prefix_ + "log/" + hex_fixed(i, 16); }

std::string RkvLogStore::chunk_key(raft::Index snap_index, std::uint32_t part) const {
  return prefix_ + "snapc/" + hex_fixed(snap_index, 16) + "/" + hex_fixed(part, 8);
}

void RkvLogStore::damaged(const std::string& what) const {
  std::fprintf(stderr,
               "replica %u: rkv store %s: %s; refusing to start. Restore this replica from a "
               "healthy peer (delete its keys) once the cause is understood.\n",
               o_.replica, prefix_.c_str(), what.c_str());
  std::exit(3);
}

void RkvLogStore::request_stop() {
  std::int64_t none = 0;
  const std::int64_t now =
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
  stop_at_ns_.compare_exchange_strong(none, now == 0 ? 1 : now);
}

std::optional<Clock::time_point> RkvLogStore::stop_requested_at() const {
  const std::int64_t at = stop_at_ns_.load();
  if (at == 0) return std::nullopt;
  return Clock::time_point(
      std::chrono::duration_cast<Clock::duration>(std::chrono::nanoseconds(at)));
}

void RkvLogStore::start(std::function<void()> on_durable) {
  if (started_) return;
  on_durable_ = std::move(on_durable);
  started_ = true;
  writer_ = std::thread([this] { writer_loop(); });
}

void RkvLogStore::stop() {
  if (!started_) return;
  // What is queued on the high queue still goes to the store; one that is down
  // then gives up after the grace instead of holding this join. Queued low
  // requests are dropped: garbage that load() removes, and the host joined its
  // image thread (the one caller that waits on the low queue) before this.
  request_stop();
  {
    std::lock_guard<std::mutex> g(wmu_);
    writer_stop_ = true;
  }
  wcv_.notify_all();
  writer_.join();
  started_ = false;
}

void RkvLogStore::run(std::function<void()> fn, bool wait, int waited) {
  if (!started_) {
    fn();
    return;
  }
  std::unique_lock<std::mutex> lk(wmu_);
  if (abandoned_) throw raft::StoreStopped("rkv store: a write was abandoned at stop");
  const std::uint64_t seq = ++queued_;
  if (wait && waited > 0) {
    jobs_.emplace_back(seq, [this, waited, fn = std::move(fn)] {
      waiting_kind_ = waited;
      struct Reset {
        int& k;
        ~Reset() { k = 0; }
      } reset{waiting_kind_};
      fn();
    });
  } else {
    jobs_.emplace_back(seq, std::move(fn));
  }
  wcv_.notify_one();
  if (!wait) return;
  dcv_.wait(lk, [&] { return ran_ >= seq || abandoned_; });
  if (ran_ < seq) throw raft::StoreStopped("rkv store unavailable at stop");
}

void RkvLogStore::queue_low(std::function<void()> step) {
  if (!started_) {
    step();
    return;
  }
  {
    std::lock_guard<std::mutex> g(wmu_);
    if (abandoned_ || writer_done_) return;
    low_.push_back(std::move(step));
  }
  wcv_.notify_one();
}

void RkvLogStore::drain() {
  if (!started_) return;
  std::unique_lock<std::mutex> lk(wmu_);
  dcv_.wait(lk, [&] { return (jobs_.empty() && low_.empty() && !busy_) || writer_done_; });
}

void RkvLogStore::writer_loop() {
  std::unique_lock<std::mutex> lk(wmu_);
  while (true) {
    wcv_.wait(lk, [&] { return !jobs_.empty() || !low_.empty() || writer_stop_; });
    if (writer_stop_ && jobs_.empty()) {  // stopped, and every high job ran
      low_.clear();
      writer_done_ = true;
      dcv_.notify_all();
      return;
    }
    // One low request after each high job, and low freely while high is empty;
    // while stopping, high jobs only.
    const bool low = !writer_stop_ && !low_.empty() && (jobs_.empty() || low_due_);
    std::function<void()> fn;
    std::uint64_t seq = 0;
    if (low) {
      fn = std::move(low_.front());
      low_.pop_front();
      low_due_ = false;
    } else {
      seq = jobs_.front().first;
      fn = std::move(jobs_.front().second);
      jobs_.pop_front();
      low_due_ = true;
    }
    busy_ = true;
    lk.unlock();
    bool gave_up = false;
    try {
      fn();
    } catch (const raft::StoreStopped&) {
      gave_up = true;  // must() printed the abandon line
    }
    lk.lock();
    busy_ = false;
    if (gave_up) {
      // As after a crash at this write: nothing queued behind it runs.
      abandoned_ = true;
      jobs_.clear();
      low_.clear();
      writer_done_ = true;
      dcv_.notify_all();
      return;
    }
    if (!low) ran_ = seq;
    dcv_.notify_all();
  }
}

ResponseBody RkvLogStore::must(RequestKind kind) {
  auto last_report = Clock::now();
  const auto started = last_report;
  // Once stopping: when the first attempt that failed after request_stop() ended,
  // and when the retries end (that + the grace). Unset until such a failure, so a
  // store that answers never sees a shortened deadline or a throw, however late in
  // a stop the write comes.
  std::optional<Clock::time_point> first_failed, give_up;
  while (true) {
    auto deadline = Clock::now() + o_.attempt_timeout;
    if (give_up) deadline = std::min(deadline, *give_up);  // no retry runs past the grace
    auto r = client_->call(kind, deadline);
    if (r.ok()) return r.value();
    const ClientError& e = r.error();
    if (e.kind != ErrorKind::Unavailable) {
      std::fprintf(stderr, "replica %u: rkv store %s: %s: %s\n", o_.replica, prefix_.c_str(),
                   error_kind_name(e.kind), e.message.c_str());
      std::abort();  // a change that cannot be kept: nothing after it may be acknowledged
    }
    const auto now = Clock::now();
    if (!give_up && stop_requested_at()) {
      first_failed = now;
      give_up = now + o_.stop_grace;
    }
    if (give_up && now >= *give_up) {
      const auto ms = [&](Clock::time_point from) {
        return static_cast<long long>(
            std::chrono::duration_cast<std::chrono::milliseconds>(now - from).count());
      };
      // Measured on this steady clock: the time from the first failed attempt after the
      // stop request to here, which the grace bounds (tests read it).
      std::fprintf(stderr,
                   "replica %u: rkv store unavailable at stop: the pending write is abandoned "
                   "after %lld ms of failed attempts (grace %lld ms), %lld ms in all, %lld ms "
                   "after the stop request (as after a crash)\n",
                   o_.replica, ms(*first_failed), static_cast<long long>(o_.stop_grace.count()),
                   ms(started), ms(*stop_requested_at()));
      throw raft::StoreStopped("rkv store unavailable at stop");
    }
    if (now - last_report >= o_.report_every) {
      last_report = now;
      std::fprintf(stderr, "replica %u: rkv store unavailable for %lld ms, still retrying: %s\n",
                   o_.replica,
                   static_cast<long long>(
                       std::chrono::duration_cast<std::chrono::milliseconds>(now - started).count()),
                   e.message.c_str());
    }
  }
}

void RkvLogStore::put(const std::string& key, Bytes value) {
  if (waiting_kind_ > 0) ++waited_[waiting_kind_ - 1];
  const auto t0 = Clock::now();
  const ResponseBody b = must(Put{to_bytes(key), std::move(value)});
  if (!std::holds_alternative<Ok>(b)) {
    std::fprintf(stderr, "replica %u: rkv put %s answered %s\n", o_.replica, key.c_str(), body_name(b));
    std::abort();
  }
  const auto us = std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t0).count();
  const auto u = static_cast<std::uint32_t>(std::min<long long>(us, UINT32_MAX));
  put_micros_.push_back(u);
  if (put_micros_.size() > 65536) put_micros_.pop_front();
  put_max_ = std::max(put_max_, u);
  ++put_count_;
}

void RkvLogStore::del(const std::string& key) {
  if (waiting_kind_ > 0) ++waited_[waiting_kind_ - 1];
  const ResponseBody b = must(Delete{to_bytes(key)});
  if (!std::holds_alternative<Ok>(b)) {
    std::fprintf(stderr, "replica %u: rkv delete %s answered %s\n", o_.replica, key.c_str(), body_name(b));
    std::abort();
  }
}

std::optional<Bytes> RkvLogStore::get(const std::string& key) {
  const ResponseBody b = must(Get{to_bytes(key)});
  const auto* v = std::get_if<Value>(&b);
  if (v == nullptr) {
    std::fprintf(stderr, "replica %u: rkv get %s answered %s\n", o_.replica, key.c_str(), body_name(b));
    std::abort();
  }
  return v->value;
}

Kvs RkvLogStore::scan_page(const std::string& start, const std::string& end) {
  const ResponseBody b = must(Scan{to_bytes(start), to_bytes(end), o_.scan_page});
  const auto* k = std::get_if<Kvs>(&b);
  if (k == nullptr) {
    std::fprintf(stderr, "replica %u: rkv scan %s answered %s\n", o_.replica, start.c_str(), body_name(b));
    std::abort();
  }
  return *k;
}

raft::PersistentState RkvLogStore::load() {
  raft::PersistentState ps;
  if (auto m = get(meta_key())) {
    if (m->size() != kMetaBytes) damaged("meta has " + std::to_string(m->size()) + " bytes");
    ps.current_term = get_u64(*m, 0);
    const std::uint32_t voted = get_u32(*m, 8);
    if (voted != 0) ps.voted_for = voted - 1;
  }

  raft::Index si = 0;
  raft::Term st = 0;
  if (auto man = get(snap_key())) {
    if (man->size() != kManifestBytes) damaged("snapshot manifest has " + std::to_string(man->size()) + " bytes");
    si = get_u64(*man, 0);
    st = get_u64(*man, 8);
    const std::uint64_t len = get_u64(*man, 16);
    const std::uint32_t n = get_u32(*man, 24);
    const std::uint32_t crc = get_u32(*man, 28);
    std::string image;
    for (std::uint32_t p = 0; p < n; ++p) {
      auto c = get(chunk_key(si, p));
      if (!c) damaged("snapshot " + std::to_string(si) + " lacks chunk " + std::to_string(p));
      if (image.size() + c->size() > len) damaged("snapshot " + std::to_string(si) + " is longer than its manifest");
      image.append(c->begin(), c->end());
    }
    if (image.size() != len) damaged("snapshot " + std::to_string(si) + " is shorter than its manifest");
    if (raft::crc32c(image.data(), image.size()) != crc) damaged("snapshot " + std::to_string(si) + " fails its crc");
    ps.snapshot_index = si;
    ps.snapshot_term = st;
    ps.snapshot = std::move(image);
    snap_index_ = si;
    snap_term_ = st;
    snap_chunks_ = n;
    set_held(si, st);
  }

  // Chunks of no snapshot: written before a manifest that never came, or left by
  // a crash before the old ones were deleted.
  {
    const std::string lo = prefix_ + "snapc/", hi = prefix_ + "snapc0";
    std::string start = lo;
    std::deque<std::string> stale;
    while (true) {
      const Kvs page = scan_page(start, hi);
      for (const auto& [k, v] : page.kvs) {
        const std::string key = to_string(k);
        std::uint64_t idx = 0, part = 0;
        const bool parsed = key.size() == lo.size() + 16 + 1 + 8 && key[lo.size() + 16] == '/' &&
                            parse_hex(key.substr(0, lo.size() + 16), lo.size(), 16, idx) &&
                            parse_hex(key, lo.size() + 17, 8, part);
        if (!parsed || idx != snap_index_ || part >= snap_chunks_) stale.push_back(key);
      }
      if (page.kvs.size() < o_.scan_page) break;
      start = to_string(page.kvs.back().first);
      start.push_back('\x01');  // just above the last key; never forms 00 00
    }
    for (const auto& k : stale) del(k);
  }

  // The log, in pages. Entries at or below the snapshot are garbage, whatever
  // their shape: a compaction deletes them on the low queue, ascending, and a
  // replacement deletes the one at the snapshot index first when it has another
  // term, so they may have gaps. They are deleted here; only the entry at the
  // snapshot index is read (below). The entries above it must start at si + 1
  // and have no gap.
  const std::string lo = prefix_ + "log/", hi = prefix_ + "log0";
  std::vector<raft::Index> covered;
  std::optional<raft::Term> term_at_si;
  std::vector<raft::Entry> live;
  std::string start = lo;
  bool more = true;
  while (more) {
    const Kvs page = scan_page(start, hi);
    raft::Index last_idx = 0;
    for (const auto& [k, v] : page.kvs) {
      const std::string key = to_string(k);
      std::uint64_t idx = 0;
      if (!parse_hex(key, lo.size(), 16, idx)) damaged("malformed log key " + key);
      if (v.size() < 8) damaged("log entry " + std::to_string(idx) + " has no term");
      last_idx = idx;
      if (idx <= si) {
        covered.push_back(idx);
        if (idx == si) term_at_si = get_u64(v, 0);
        continue;
      }
      const raft::Index want = live.empty() ? si + 1 : live.back().index + 1;
      if (idx != want) {
        if (live.empty()) {
          damaged("the log starts at " + std::to_string(idx) + ", after snapshot " +
                  std::to_string(si) + " + 1");
        }
        damaged("the log jumps from " + std::to_string(live.back().index) + " to " +
                std::to_string(idx));
      }
      live.push_back({get_u64(v, 0), idx, std::string(v.begin() + 8, v.end())});
    }
    more = page.kvs.size() >= o_.scan_page && last_idx != UINT64_MAX;
    if (more) start = log_key(last_idx + 1);
  }

  // An installed snapshot saved, its conflicting log not yet replaced: Raft drops
  // that log (InstallSnapshot), and so does this repair, top down.
  const bool conflict = term_at_si && *term_at_si != st;
  if (conflict) {
    std::fprintf(stderr,
                 "replica %u: rkv store: the log at snapshot index %llu has another term; dropping the "
                 "log the snapshot replaced\n",
                 o_.replica, static_cast<unsigned long long>(si));
    for (auto it = live.rbegin(); it != live.rend(); ++it) del(log_key(it->index));
    live.clear();
  }
  // Entries the snapshot covers, ascending.
  for (const raft::Index i : covered) del(log_key(i));
  first_ = si + 1;
  for (const auto& e : live) stored_terms_.push_back(e.term);
  ps.log = std::move(live);
  return ps;
}

// The three methods below wait for the writer: the host's loop sends nothing
// that depends on them until they return.
void RkvLogStore::save_meta(raft::Term term, const std::optional<raft::NodeId>& voted_for) {
  run([&] { write_meta(term, voted_for); }, true, 1);
}

// A snapshot held already (published by the image thread, or older than the one
// held) sends nothing, as FileLogStore::save_snapshot skips it.
void RkvLogStore::save_snapshot(raft::Index index, raft::Term term, const std::string& image) {
  {
    std::lock_guard<std::mutex> g(held_mu_);
    if (index < held_index_ || (index == held_index_ && term == held_term_ && index != 0)) return;
  }
  run([&] { write_snapshot(index, term, image); }, true, 2);
}

void RkvLogStore::replace_log(raft::Index base, raft::Term base_term,
                              const std::vector<raft::Entry>& log) {
  run(
      [&] {
        write_replacement(base, base_term, log);
        durable_ = 0;  // nothing appended since; the host counts the replaced log durable itself
      },
      true, 3);
}

void RkvLogStore::set_held(raft::Index index, raft::Term term) {
  std::lock_guard<std::mutex> g(held_mu_);
  held_index_ = index;
  held_term_ = term;
}

bool RkvLogStore::publish_snapshot(raft::Index index, raft::Term term, const std::string& image) {
  struct Pub {
    std::uint32_t written = 0;  // chunks Put so far
    bool skip = false;          // one at or past `index` is held: dropped
    bool done = false;
  };
  auto pub = std::make_shared<Pub>();
  const std::size_t n = (image.size() + o_.chunk_bytes - 1) / o_.chunk_bytes;
  if (n > UINT32_MAX) {
    std::fprintf(stderr, "replica %u: rkv store: snapshot too large\n", o_.replica);
    std::abort();
  }
  const std::string* img = &image;  // this call waits until every step ran or was dropped
  for (std::size_t p = 0; p < n; ++p) {
    queue_low([this, pub, img, index, p] {
      if (pub->skip || index <= snap_index_) {  // an install at or past it landed meanwhile
        pub->skip = true;
        return;
      }
      const std::size_t at = p * o_.chunk_bytes;
      const std::size_t len = std::min(o_.chunk_bytes, img->size() - at);
      put(chunk_key(index, static_cast<std::uint32_t>(p)),
          Bytes(img->begin() + static_cast<std::ptrdiff_t>(at),
                img->begin() + static_cast<std::ptrdiff_t>(at + len)));
      pub->written = static_cast<std::uint32_t>(p + 1);
    });
  }
  queue_low([this, pub, img, index, term, n] {
    if (pub->skip || index <= snap_index_) {
      // Dropped: its chunks are garbage, deleted on the low queue (and by load()
      // if a crash comes first). Not those of a snapshot of the same index stored
      // meanwhile, whose keys they share.
      for (std::uint32_t p = 0; p < pub->written; ++p) {
        if (index == snap_index_ && p < snap_chunks_) continue;
        const std::string k = chunk_key(index, p);
        queue_low([this, k] { del(k); });
      }
    } else {
      Bytes man;
      put_u64(man, index);
      put_u64(man, term);
      put_u64(man, img->size());
      put_u32(man, static_cast<std::uint32_t>(n));
      put_u32(man, raft::crc32c(img->data(), img->size()));
      put(snap_key(), std::move(man));  // the switch
      const raft::Index old = snap_index_;
      const std::uint32_t old_n = snap_chunks_;
      snap_index_ = index;
      snap_term_ = term;
      snap_chunks_ = static_cast<std::uint32_t>(n);
      set_held(index, term);
      ++published_;
      for (std::uint32_t p = 0; p < old_n; ++p) {
        const std::string k = chunk_key(old, p);
        queue_low([this, k] { del(k); });
      }
    }
    std::lock_guard<std::mutex> g(wmu_);
    pub->done = true;
  });
  if (!started_) return true;
  std::unique_lock<std::mutex> lk(wmu_);
  dcv_.wait(lk, [&] { return pub->done || abandoned_ || writer_done_; });
  // Abandoned at a stop, or dropped by stop(): not stored. The loop's save_snapshot()
  // of it then writes it on the high queue (and throws there if the store is gone).
  return true;
}

bool RkvLogStore::compact(raft::Index base, raft::Term base_term) {
  {
    std::lock_guard<std::mutex> g(held_mu_);
    if (held_index_ < base) return false;  // never ahead of the manifest that covers it
  }
  run([this, base, base_term] { write_compaction(base, base_term); }, false);
  ++compactions_;
  return true;
}

void RkvLogStore::write_meta(raft::Term term, const std::optional<raft::NodeId>& voted_for) {
  Bytes v;
  put_u64(v, term);
  put_u32(v, voted_for ? *voted_for + 1 : 0);
  put(meta_key(), std::move(v));
}

void RkvLogStore::write_snapshot(raft::Index index, raft::Term term, const std::string& image) {
  // Held already: published meanwhile by the image thread, or older than the one
  // held. Skipped, as save_snapshot() skips it when it can see that.
  if (index < snap_index_ || (index == snap_index_ && term == snap_term_ && index != 0)) return;
  if (index == snap_index_ && snap_index_ != 0) {
    // Its chunks would be overwritten under a live manifest.
    std::fprintf(stderr, "replica %u: rkv store: snapshot %llu saved twice with another term\n",
                 o_.replica, static_cast<unsigned long long>(index));
    std::abort();
  }
  const std::size_t n = (image.size() + o_.chunk_bytes - 1) / o_.chunk_bytes;
  if (n > UINT32_MAX) {
    std::fprintf(stderr, "replica %u: rkv store: snapshot too large\n", o_.replica);
    std::abort();
  }
  for (std::size_t p = 0; p < n; ++p) {
    const std::size_t at = p * o_.chunk_bytes;
    const std::size_t len = std::min(o_.chunk_bytes, image.size() - at);
    put(chunk_key(index, static_cast<std::uint32_t>(p)),
        Bytes(image.begin() + static_cast<std::ptrdiff_t>(at),
              image.begin() + static_cast<std::ptrdiff_t>(at + len)));
  }
  Bytes man;
  put_u64(man, index);
  put_u64(man, term);
  put_u64(man, image.size());
  put_u32(man, static_cast<std::uint32_t>(n));
  put_u32(man, raft::crc32c(image.data(), image.size()));
  put(snap_key(), std::move(man));
  const raft::Index old = snap_index_;
  const std::uint32_t old_n = snap_chunks_;
  snap_index_ = index;
  snap_term_ = term;
  snap_chunks_ = static_cast<std::uint32_t>(n);
  set_held(index, term);
  // The old chunks are garbage now: the low queue deletes them (load() does, if a
  // crash comes first).
  for (std::uint32_t p = 0; p < old_n; ++p) {
    const std::string k = chunk_key(old, p);
    queue_low([this, k] { del(k); });
  }
}

void RkvLogStore::write_replacement(raft::Index base, raft::Term base_term,
                                    const std::vector<raft::Entry>& log) {
  for (std::size_t i = 0; i < log.size(); ++i) {
    if (log[i].index != base + 1 + i) {
      std::fprintf(stderr, "replica %u: rkv store: replace_log given index %llu at position %zu\n", o_.replica,
                   static_cast<unsigned long long>(log[i].index), i);
      std::abort();
    }
  }
  const raft::Index new_last = base + log.size();
  auto last = [&] { return first_ + stored_terms_.size() - 1; };  // valid when non-empty
  // The last index where the stored and the new log agree (base: none above it).
  raft::Index k = base;
  if (!stored_terms_.empty() && first_ <= base + 1) {
    for (raft::Index i = base + 1; i <= last() && i <= new_last; ++i) {
      if (stored_terms_[i - first_] != log[i - base - 1].term) break;
      k = i;
    }
  }
  // 1. The stale tail, top down.
  while (!stored_terms_.empty() && last() > k) {
    del(log_key(last()));
    stored_terms_.pop_back();
  }
  // 2. What the snapshot covers. The entry at base, if it has another term than the
  //    snapshot (what load() reads as "installed, log not yet replaced"), is deleted
  //    now, before any Put of step 3. The rest is garbage: the low queue deletes it,
  //    ascending, after this job.
  bool mark_gone = false;
  if (!stored_terms_.empty() && first_ <= base && base <= last() &&
      stored_terms_[base - first_] != base_term) {
    del(log_key(base));
    mark_gone = true;
  }
  while (!stored_terms_.empty() && first_ <= base) {
    if (!(mark_gone && first_ == base)) {
      const std::string key = log_key(first_);
      queue_low([this, key] { del(key); });
    }
    stored_terms_.pop_front();
    ++first_;
  }
  if (stored_terms_.empty()) first_ = k + 1;
  // 3. The new entries, ascending.
  for (raft::Index i = k + 1; i <= new_last; ++i) {
    const raft::Entry& e = log[i - base - 1];
    Bytes v;
    put_u64(v, e.term);
    v.insert(v.end(), e.payload.begin(), e.payload.end());
    put(log_key(i), std::move(v));
    stored_terms_.push_back(e.term);
  }
}

// A compaction's high job: no request. The entries at or below base leave what the
// store remembers, and the low queue deletes their keys, ascending. A crash before
// those Deletes leaves them beside a manifest at or past base (compact() refuses
// otherwise), and load() deletes them.
void RkvLogStore::write_compaction(raft::Index base, raft::Term base_term) {
  if (snap_index_ < base) {
    std::fprintf(stderr, "replica %u: rkv store: compaction to %llu ahead of snapshot %llu\n",
                 o_.replica, static_cast<unsigned long long>(base),
                 static_cast<unsigned long long>(snap_index_));
    std::abort();
  }
  if (!stored_terms_.empty() && first_ <= base && base < first_ + stored_terms_.size() &&
      stored_terms_[base - first_] != base_term) {
    std::fprintf(stderr, "replica %u: rkv store: compaction to %llu whose entry has another term\n",
                 o_.replica, static_cast<unsigned long long>(base));
    std::abort();
  }
  while (!stored_terms_.empty() && first_ <= base) {
    const std::string k = log_key(first_);
    queue_low([this, k] { del(k); });
    stored_terms_.pop_front();
    ++first_;
  }
  if (stored_terms_.empty()) first_ = base + 1;
}

// Queued, not waited for: the host sends the entries at once, and counts them
// (acknowledgements, the leader's own vote toward a commit) only up to
// durable_index().
void RkvLogStore::append(const std::vector<raft::Entry>& log, std::size_t from, raft::Index last) {
  std::vector<raft::Entry> fresh(log.begin() + static_cast<std::ptrdiff_t>(from), log.end());
  run([this, fresh = std::move(fresh), last] { write_entries(fresh, last); }, false);
}

void RkvLogStore::write_entries(const std::vector<raft::Entry>& fresh, raft::Index last) {
  for (const raft::Entry& e : fresh) {
    if (stored_terms_.empty()) first_ = e.index;
    if (e.index != first_ + stored_terms_.size()) {
      std::fprintf(stderr, "replica %u: rkv store: append of %llu after %llu stored from %llu\n", o_.replica,
                   static_cast<unsigned long long>(e.index), static_cast<unsigned long long>(stored_terms_.size()),
                   static_cast<unsigned long long>(first_));
      std::abort();
    }
    if (!o_.put_delay_file.empty()) {
      int ms = 0;
      if (std::FILE* f = std::fopen(o_.put_delay_file.c_str(), "r")) {
        if (std::fscanf(f, "%d", &ms) != 1) ms = 0;
        std::fclose(f);
      }
      if (ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(ms));
    }
    Bytes v;
    put_u64(v, e.term);
    v.insert(v.end(), e.payload.begin(), e.payload.end());
    put(log_key(e.index), std::move(v));
    stored_terms_.push_back(e.term);
  }
  durable_ = last;
  if (on_durable_) on_durable_();
}

}  // namespace rkv
