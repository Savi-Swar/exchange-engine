// CancelSlots (src/server/cancel_slots.h) with a fake context that counts cancels.
#include "server/cancel_slots.h"

#include <gtest/gtest.h>

#include <memory>

namespace {

struct FakeCtx {
  int cancels = 0;
  void TryCancel() { ++cancels; }
};

using Slots = exchange::net::CancelSlots<FakeCtx>;

TEST(CancelSlots, CancelAllCancelsEveryHeldContextExactlyOnce) {
  Slots s(2);
  FakeCtx a, b;
  auto ha = s.hold(0, a);
  auto hb = s.hold(1, b);
  s.cancel_all();
  s.cancel_all();
  EXPECT_EQ(a.cancels, 1);
  EXPECT_EQ(b.cancels, 1);
}

TEST(CancelSlots, AContextHeldAfterCancelAllIsCancelledAtOnce) {
  Slots s(1);
  s.cancel_all();
  FakeCtx a;
  auto h = s.hold(0, a);
  EXPECT_EQ(a.cancels, 1);
  s.cancel_all();
  EXPECT_EQ(a.cancels, 1);
}

TEST(CancelSlots, AContextHeldBeforeCancelAllIsNotCancelledByHolding) {
  Slots s(1);
  FakeCtx a;
  auto h = s.hold(0, a);
  EXPECT_EQ(a.cancels, 0);
}

TEST(CancelSlots, CancelAllTouchesNothingOnceTheGuardIsGone) {
  Slots s(2);
  // The context outlives its guard here so a stale slot shows up as a counted
  // cancel, not only as a use-after-free under ASan.
  FakeCtx a, b;
  {
    auto ha = s.hold(0, a);
  }
  auto hb = s.hold(1, b);
  s.cancel_all();
  EXPECT_EQ(a.cancels, 0);
  EXPECT_EQ(b.cancels, 1);
}

TEST(CancelSlots, AReaderThatReconnectsLeavesOnlyItsNewContextHeld) {
  Slots s(2);
  FakeCtx first, second, other;
  auto ho = s.hold(1, other);
  {
    auto h = s.hold(0, first);
  }
  auto h = s.hold(0, second);
  s.cancel_all();
  EXPECT_EQ(first.cancels, 0);
  EXPECT_EQ(second.cancels, 1);
  EXPECT_EQ(other.cancels, 1);
}

TEST(CancelSlots, AGuardClearsOnlyItsOwnSlot) {
  Slots s(2);
  FakeCtx a, b;
  auto hb = s.hold(1, b);
  {
    auto ha = s.hold(0, a);
  }
  s.cancel_all();
  EXPECT_EQ(b.cancels, 1);
}

TEST(CancelSlots, AFreedContextIsNeverTouched) {
  // Under ASan a stale slot here is a heap-use-after-free.
  Slots s(1);
  {
    auto a = std::make_unique<FakeCtx>();
    auto h = s.hold(0, *a);
  }  // h is destroyed before a: declared after it
  s.cancel_all();
  SUCCEED();
}

}  // namespace
