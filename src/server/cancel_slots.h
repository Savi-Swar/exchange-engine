// CancelSlots: one slot per reader thread holding the context of its open call, so a
// stop can cancel calls that block with nothing to read (md_ws_gateway's readers block
// in Read() until their shard sends something).
//
//   CancelSlots<grpc::ClientContext> slots(n);
//   // reader i, once the call has started:
//   auto held = slots.hold(i, ctx);  // declared after ctx: cleared before ctx dies
//   // on stop, from a normal thread (never a signal handler):
//   slots.cancel_all();
//
// cancel_all() cancels every held context once and marks the set stopped; hold() after
// that cancels its context at once, so a reader that starts a call while the stop is
// under way is not missed. Everything runs under one mutex. Ctx needs TryCancel(), which
// for grpc::ClientContext is thread-safe (grpcpp/client_context.h). No gRPC here, so
// tests use a fake context (tests/cancel_slots_test.cpp).
#pragma once

#include <cstddef>
#include <mutex>
#include <vector>

namespace exchange::net {

template <class Ctx>
class CancelSlots {
 public:
  explicit CancelSlots(size_t n) : slots_(n, nullptr) {}

  // Clears its slot when destroyed, on whatever path leaves the reader's scope.
  class Held {
   public:
    Held(const Held&) = delete;
    Held& operator=(const Held&) = delete;
    ~Held() { slots_.clear(idx_); }

   private:
    friend class CancelSlots;
    Held(CancelSlots& s, size_t idx) : slots_(s), idx_(idx) {}
    CancelSlots& slots_;
    size_t idx_;
  };

  // Holds ctx in slot idx until the returned guard is destroyed; cancels it at once if
  // cancel_all() has already run.
  [[nodiscard]] Held hold(size_t idx, Ctx& ctx) {
    std::lock_guard<std::mutex> lk(mu_);
    slots_[idx] = &ctx;
    if (stopped_) ctx.TryCancel();
    return Held(*this, idx);
  }

  // Cancels every held context, once; later calls do nothing.
  void cancel_all() {
    std::lock_guard<std::mutex> lk(mu_);
    if (stopped_) return;
    stopped_ = true;
    for (Ctx* c : slots_)
      if (c) c->TryCancel();
  }

 private:
  void clear(size_t idx) {
    std::lock_guard<std::mutex> lk(mu_);
    slots_[idx] = nullptr;
  }

  std::mutex mu_;
  std::vector<Ctx*> slots_;
  bool stopped_ = false;
};

}  // namespace exchange::net
