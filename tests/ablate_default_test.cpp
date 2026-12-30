// The default build carries no ablation (exchange/ablate.h; the book head-to-head's
// attribution plan): H2H_ABLATE is 0 unless a diagnostic book_h2h_ablate_<mask> target sets
// it, so every hook in the core compiles out here and in every other default target.
#include <gtest/gtest.h>

#include <type_traits>

#include "exchange/engine.h"
#include "exchange/event_sink.h"
#include "h2h/ours_arm.h"

static_assert(H2H_ABLATE == 0, "the default build must not set H2H_ABLATE");
static_assert(exchange::kAblate == 0, "the default build must carry no ablation");

namespace {

// A hook a default build must not have: EventSink::drop (A5), OrderBook::prefetch_id (A8),
// OursArm::segment (A8).
template <class T>
concept HasDrop = requires(T t) { t.drop; };
template <class T>
concept HasPrefetchId = requires(T t) { t.prefetch_id(exchange::OrderId{1}); };
template <class T>
concept HasSegment = requires(T t, const std::vector<exchange::Message>& v) { t.segment(v); };

static_assert(!HasDrop<exchange::EventSink>);
static_assert(!HasPrefetchId<exchange::FastBook>);
static_assert(!HasSegment<h2h::OursArm<exchange::FastEngine>>);

TEST(AblateDefault, DuplicateAndBandChecksStayOn) {
  exchange::FastEngine e(1);
  exchange::EventSink out;
  exchange::Message m{};
  m.kind = exchange::MsgKind::New;
  m.symbol = 0;
  m.order_id = 7;
  m.account = 1;
  m.side = exchange::Side::Buy;
  m.price = 100;
  m.qty = 10;
  e.apply(m, out);
  ASSERT_EQ(out.events.size(), 1u);
  EXPECT_EQ(out.events[0].type, exchange::EventType::Accepted);
  out.events.clear();
  e.apply(m, out);  // the same id again: A1/A2 off would accept it
  ASSERT_EQ(out.events.size(), 1u);
  EXPECT_EQ(out.events[0].type, exchange::EventType::Rejected);
  out.events.clear();
  m.order_id = 8;
  m.price = exchange::BookConfig{}.max_price + 1;  // A3 off would accept it
  e.apply(m, out);
  ASSERT_EQ(out.events.size(), 1u);
  EXPECT_EQ(out.events[0].type, exchange::EventType::Rejected);
}

TEST(AblateDefault, SelfTradePreventionStaysOn) {
  exchange::FastEngine e(1);
  exchange::EventSink out;
  exchange::Message m{};
  m.kind = exchange::MsgKind::New;
  m.order_id = 1;
  m.account = 5;
  m.side = exchange::Side::Sell;
  m.price = 100;
  m.qty = 10;
  e.apply(m, out);
  m.order_id = 2;
  m.side = exchange::Side::Buy;  // same account crosses: A4 off would trade
  e.apply(m, out);
  bool traded = false, stp = false;
  for (const exchange::Event& ev : out.events) {
    traded |= ev.type == exchange::EventType::Trade;
    stp |= ev.type == exchange::EventType::Cancelled &&
           ev.aux == static_cast<uint8_t>(exchange::CancelReason::SelfTrade);
  }
  EXPECT_FALSE(traded);
  EXPECT_TRUE(stp);
}

}  // namespace
