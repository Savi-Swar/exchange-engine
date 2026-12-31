// This repo's arm of the ITCH head-to-head: itch::FastHandler (sorted-vector levels, no
// observer), the handler behind the published figures. A fresh handler for every pass,
// built before the clock starts, as itch_handler's own bench does.
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "itch/handler.h"

namespace itch_h2h {

class OursArm {
 public:
  explicit OursArm(const itch::Config& cfg = {}) : cfg_(cfg) {}
  void fresh() {
    h_.reset();
    h_ = std::make_unique<itch::FastHandler>(cfg_);
  }
  void feed(const uint8_t* p, size_t n) { h_->feed(p, n); }
  uint64_t messages() const { return h_->counters().frames.messages; }
  const itch::FastHandler& handler() const { return *h_; }
  const itch::Config& config() const { return cfg_; }

 private:
  itch::Config cfg_;
  std::unique_ptr<itch::FastHandler> h_;
};

}  // namespace itch_h2h
