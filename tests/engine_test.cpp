#include "exchange/engine.h"

#include <gtest/gtest.h>

using namespace exchange;

TEST(Engine, RoutesBySymbolAndSharesSequence) {
  FastEngine eng(2);
  EventSink out;
  Message m{};
  m.kind = MsgKind::New;
  m.side = Side::Buy;
  m.order_id = 1;
  m.price = 100;
  m.qty = 1;
  m.symbol = 1;
  eng.apply(m, out);
  m.symbol = 0;
  eng.apply(m, out);  // same id is fine on a different symbol
  m.symbol = 2;
  eng.apply(m, out);
  ASSERT_EQ(out.events.size(), 3u);
  EXPECT_EQ(out.events[0].symbol, 1u);
  EXPECT_EQ(out.events[1].symbol, 0u);
  EXPECT_EQ(out.events[2].type, EventType::Rejected);
  EXPECT_EQ(out.events[2].aux, static_cast<uint8_t>(RejectReason::UnknownSymbol));
  EXPECT_EQ(out.events[2].seq, 3u);
  EXPECT_TRUE(eng.book(0).has_bid());
  EXPECT_TRUE(eng.book(1).has_bid());
}
