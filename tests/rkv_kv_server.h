// An in-process rkv stand-in for unit tests: a key-value map behind the real
// wire protocol (rkv/codec.h), one thread per connection, and a log of every
// Put and Delete it applied, so a test can rebuild the map as it stood after
// any prefix of them (a crash between two requests).
#pragma once

#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>

#include "rkv/codec.h"

namespace rkv_test {

struct Mutation {
  bool put = false;  // else a delete
  rkv::Bytes key, value;
};

inline std::string str(const rkv::Bytes& b) {
  return std::string(b.begin(), b.end());
}
inline const std::string& str(const std::string& s) {
  return s;
}

// Keyed by std::string (byte order, like rkv): GCC 13 reports a false
// -Wstringop-overread inside std::map<std::vector<uint8_t>, ...>::operator<.
using Kv = std::map<std::string, rkv::Bytes>;

inline void apply_mutation(Kv& kv, const Mutation& m) {
  if (m.put) {
    kv[str(m.key)] = m.value;
  } else {
    kv.erase(str(m.key));
  }
}

class KvServer {
 public:
  KvServer() {
    lfd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    ::setsockopt(lfd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    ::bind(lfd_, reinterpret_cast<sockaddr*>(&a), sizeof a);
    ::listen(lfd_, 64);
    socklen_t len = sizeof a;
    ::getsockname(lfd_, reinterpret_cast<sockaddr*>(&a), &len);
    addr_ = "127.0.0.1:" + std::to_string(ntohs(a.sin_port));
    accept_thread_ = std::thread([this] { accept_loop(); });
  }
  ~KvServer() {
    {
      std::lock_guard<std::mutex> g(gate_mu_);
      stop_ = true;
    }
    gate_cv_.notify_all();
    accept_thread_.join();
    std::deque<std::thread> threads;
    {
      std::lock_guard<std::mutex> g(mu_);
      threads.swap(conn_threads_);
    }
    for (auto& t : threads) t.join();
    ::close(lfd_);
  }
  KvServer(const KvServer&) = delete;
  KvServer& operator=(const KvServer&) = delete;

  const std::string& addr() const { return addr_; }
  Kv kv() {
    std::lock_guard<std::mutex> g(mu_);
    return kv_;
  }
  void set_kv(Kv kv) {
    std::lock_guard<std::mutex> g(mu_);
    kv_ = std::move(kv);
  }
  std::deque<Mutation> applied() {
    std::lock_guard<std::mutex> g(mu_);
    return applied_;
  }
  std::size_t applied_count() {
    std::lock_guard<std::mutex> g(mu_);
    return applied_.size();
  }
  std::size_t requests() const { return requests_; }
  std::atomic<bool> reject_writes{false};  // answer Error to every Put and Delete
  // Every Put and Delete first sleeps this long (a slow store; 0: none).
  std::atomic<int> write_delay_us{0};
  // Puts and Deletes received and not yet answered (held, delayed or running).
  int writes_in_flight() const { return in_flight_.load(); }
  // Every Put and Delete waits, unanswered, from hold_writes() to release_writes().
  void hold_writes() {
    std::lock_guard<std::mutex> g(gate_mu_);
    held_ = true;
  }
  void release_writes() {
    {
      std::lock_guard<std::mutex> g(gate_mu_);
      held_ = false;
    }
    gate_cv_.notify_all();
  }
  // A Put or Delete of one of these keys waits, unanswered, until the key is
  // released; writes of other keys go on.
  void hold_key(const std::string& k) {
    std::lock_guard<std::mutex> g(gate_mu_);
    held_keys_.insert(k);
  }
  void release_key(const std::string& k) {
    {
      std::lock_guard<std::mutex> g(gate_mu_);
      held_keys_.erase(k);
    }
    gate_cv_.notify_all();
  }
  // Writes of held keys waiting now.
  int writes_waiting_on_keys() const { return key_waiting_.load(); }
  // Puts that reached a held key while it was held (each attempt, retries too).
  int held_put_attempts(const std::string& k) {
    std::lock_guard<std::mutex> g(gate_mu_);
    auto it = held_put_attempts_.find(k);
    return it == held_put_attempts_.end() ? 0 : it->second;
  }

 private:
  std::atomic<int> in_flight_{0};
  bool readable(int fd) {
    while (!stop_) {
      pollfd p{fd, POLLIN, 0};
      if (::poll(&p, 1, 20) > 0) return true;
    }
    return false;
  }
  bool read_exact(int fd, std::uint8_t* out, std::size_t n) {
    std::size_t off = 0;
    while (off < n) {
      if (!readable(fd)) return false;
      const ssize_t r = ::recv(fd, out + off, n - off, 0);
      if (r <= 0) return false;
      off += static_cast<std::size_t>(r);
    }
    return true;
  }
  static bool reserved(const rkv::Bytes& k) {
    for (std::size_t i = 0; i + 1 < k.size(); ++i) {
      if (k[i] == 0 && k[i + 1] == 0) return true;
    }
    return false;
  }
  rkv::ResponseBody handle(const rkv::Request& q) {
    const bool write =
        std::holds_alternative<rkv::Put>(q.kind) || std::holds_alternative<rkv::Delete>(q.kind);
    struct InFlight {
      std::atomic<int>* n;
      ~InFlight() {
        if (n) --*n;
      }
    } in_flight{write ? &in_flight_ : nullptr};
    if (write) {
      ++in_flight_;
      const auto* p = std::get_if<rkv::Put>(&q.kind);
      const std::string key = p ? str(p->key) : str(std::get<rkv::Delete>(q.kind).key);
      std::unique_lock<std::mutex> lk(gate_mu_);
      gate_cv_.wait(lk, [&] { return !held_ || stop_; });
      if (held_keys_.count(key)) {
        if (p) ++held_put_attempts_[key];
        ++key_waiting_;
        gate_cv_.wait(lk, [&] { return !held_keys_.count(key) || stop_; });
        --key_waiting_;
      }
    }
    if (write && write_delay_us > 0)
      std::this_thread::sleep_for(std::chrono::microseconds(write_delay_us.load()));
    std::lock_guard<std::mutex> g(mu_);
    ++requests_;
    if (write && reject_writes) return rkv::Error{"refused by the test"};
    if (const auto* p = std::get_if<rkv::Put>(&q.kind)) {
      if (reserved(p->key)) return rkv::Error{"key contains 00 00"};
      Mutation m{true, p->key, p->value};
      apply_mutation(kv_, m);
      applied_.push_back(std::move(m));
      return rkv::Ok{};
    }
    if (const auto* d = std::get_if<rkv::Delete>(&q.kind)) {
      if (reserved(d->key)) return rkv::Error{"key contains 00 00"};
      Mutation m{false, d->key, {}};
      apply_mutation(kv_, m);
      applied_.push_back(std::move(m));
      return rkv::Ok{};
    }
    if (const auto* r = std::get_if<rkv::Get>(&q.kind)) {
      auto it = kv_.find(str(r->key));
      return it == kv_.end() ? rkv::Value{} : rkv::Value{it->second};
    }
    const auto& s = std::get<rkv::Scan>(q.kind);
    rkv::Kvs out;
    const std::string end = str(s.end);
    for (auto it = kv_.lower_bound(str(s.start));
         it != kv_.end() && (end.empty() || it->first < end) && out.kvs.size() < s.limit; ++it) {
      out.kvs.emplace_back(rkv::Bytes(it->first.begin(), it->first.end()), it->second);
    }
    return out;
  }
  void serve(int fd) {
    while (!stop_) {
      std::uint8_t hdr[4];
      if (!read_exact(fd, hdr, 4)) break;
      auto len = rkv::frame_body_len(rkv::ByteSpan(hdr, 4));
      if (!len) break;
      rkv::Bytes body(*len.value);
      if (!read_exact(fd, body.data(), body.size())) break;
      auto m = rkv::decode_body(body);
      if (!m) break;
      const auto* q = std::get_if<rkv::Request>(&*m.value);
      if (q == nullptr) break;
      auto f = rkv::encode(rkv::Response{q->id, handle(*q)});
      if (!f) break;
      std::size_t off = 0;
      while (off < f.value->size()) {
        const ssize_t n = ::send(fd, f.value->data() + off, f.value->size() - off, 0);
        if (n <= 0) break;
        off += static_cast<std::size_t>(n);
      }
    }
    ::close(fd);
  }
  void accept_loop() {
    while (!stop_) {
      pollfd p{lfd_, POLLIN, 0};
      if (::poll(&p, 1, 20) <= 0) continue;
      const int fd = ::accept(lfd_, nullptr, nullptr);
      if (fd < 0) continue;
      std::lock_guard<std::mutex> g(mu_);
      conn_threads_.emplace_back([this, fd] { serve(fd); });
    }
  }

  int lfd_ = -1;
  std::string addr_;
  std::atomic<bool> stop_{false};
  std::thread accept_thread_;
  std::mutex mu_;
  std::deque<std::thread> conn_threads_;
  Kv kv_;
  std::deque<Mutation> applied_;
  std::atomic<std::size_t> requests_{0};
  std::mutex gate_mu_;
  std::condition_variable gate_cv_;
  bool held_ = false;
  std::set<std::string> held_keys_;               // under gate_mu_
  std::map<std::string, int> held_put_attempts_;  // under gate_mu_
  std::atomic<int> key_waiting_{0};
};

}  // namespace rkv_test
