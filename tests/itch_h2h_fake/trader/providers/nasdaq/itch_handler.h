// A stand-in for CppTrader's <trader/providers/nasdaq/itch_handler.h>, written here (no
// third-party code), so the ITCH head-to-head's adapters (src/itch_h2h) compile and run in
// the unit tests on a machine that never holds CppTrader's source. It has the names and
// signatures the adapters and the benchmark glue use, as read from CppTrader at d9625c8:
//   * ITCHHandler::Process(buffer, size) walks 2-byte-length frames, keeps a partial frame
//     for the next call, and calls the virtual onMessage() overload of the frame's type;
//   * the 21 message types it knows: S R H Y L V W K A F E C X D U P Q B I N J; any other
//     type byte goes to onMessage(UnknownMessage);
//   * a known type with another length stops the walk (Process returns false).
// It is not CppTrader: each message struct carries the common header and only the fields
// the glue reads. The real library is compiled and tested only on offload runners.
#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

namespace CppTrader {
namespace ITCH {

#define ITCH_H2H_FAKE_HEADER \
  char Type;                 \
  uint16_t StockLocate;      \
  uint16_t TrackingNumber;   \
  uint64_t Timestamp;

struct SystemEventMessage {
  ITCH_H2H_FAKE_HEADER
};
struct StockDirectoryMessage {
  ITCH_H2H_FAKE_HEADER
  char Stock[8];
};
struct StockTradingActionMessage {
  ITCH_H2H_FAKE_HEADER
};
struct RegSHOMessage {
  ITCH_H2H_FAKE_HEADER
};
struct MarketParticipantPositionMessage {
  ITCH_H2H_FAKE_HEADER
};
struct MWCBDeclineMessage {
  ITCH_H2H_FAKE_HEADER
};
struct MWCBStatusMessage {
  ITCH_H2H_FAKE_HEADER
};
struct IPOQuotingMessage {
  ITCH_H2H_FAKE_HEADER
};
struct AddOrderMessage {
  ITCH_H2H_FAKE_HEADER
  uint64_t OrderReferenceNumber;
  char BuySellIndicator;
  uint32_t Shares;
  char Stock[8];
  uint32_t Price;
};
struct AddOrderMPIDMessage {
  ITCH_H2H_FAKE_HEADER
  uint64_t OrderReferenceNumber;
  char BuySellIndicator;
  uint32_t Shares;
  char Stock[8];
  uint32_t Price;
};
struct OrderExecutedMessage {
  ITCH_H2H_FAKE_HEADER
  uint64_t OrderReferenceNumber;
  uint32_t ExecutedShares;
};
struct OrderExecutedWithPriceMessage {
  ITCH_H2H_FAKE_HEADER
  uint64_t OrderReferenceNumber;
  uint32_t ExecutedShares;
  uint32_t ExecutionPrice;
};
struct OrderCancelMessage {
  ITCH_H2H_FAKE_HEADER
  uint64_t OrderReferenceNumber;
  uint32_t CanceledShares;
};
struct OrderDeleteMessage {
  ITCH_H2H_FAKE_HEADER
  uint64_t OrderReferenceNumber;
};
struct OrderReplaceMessage {
  ITCH_H2H_FAKE_HEADER
  uint64_t OriginalOrderReferenceNumber;
  uint64_t NewOrderReferenceNumber;
  uint32_t Shares;
  uint32_t Price;
};
struct TradeMessage {
  ITCH_H2H_FAKE_HEADER
};
struct CrossTradeMessage {
  ITCH_H2H_FAKE_HEADER
};
struct BrokenTradeMessage {
  ITCH_H2H_FAKE_HEADER
};
struct NOIIMessage {
  ITCH_H2H_FAKE_HEADER
};
struct RPIIMessage {
  ITCH_H2H_FAKE_HEADER
};
struct LULDAuctionCollarMessage {
  ITCH_H2H_FAKE_HEADER
};
struct UnknownMessage {
  char Type;
};
#undef ITCH_H2H_FAKE_HEADER

class ITCHHandler {
 public:
  ITCHHandler() = default;
  ITCHHandler(const ITCHHandler&) = delete;
  ITCHHandler& operator=(const ITCHHandler&) = delete;
  virtual ~ITCHHandler() = default;

  bool Process(void* buffer, size_t size) {
    const uint8_t* p = static_cast<const uint8_t*>(buffer);
    if (!cache_.empty()) {  // finish the frame a previous call left
      cache_.insert(cache_.end(), p, p + size);
      std::vector<uint8_t> all;
      all.swap(cache_);
      return Walk(all.data(), all.size());
    }
    return Walk(p, size);
  }
  bool ProcessMessage(void* buffer, size_t size) {
    return Dispatch(static_cast<const uint8_t*>(buffer), size);
  }
  void Reset() { cache_.clear(); }

 protected:
  virtual bool onMessage(const SystemEventMessage&) { return true; }
  virtual bool onMessage(const StockDirectoryMessage&) { return true; }
  virtual bool onMessage(const StockTradingActionMessage&) { return true; }
  virtual bool onMessage(const RegSHOMessage&) { return true; }
  virtual bool onMessage(const MarketParticipantPositionMessage&) { return true; }
  virtual bool onMessage(const MWCBDeclineMessage&) { return true; }
  virtual bool onMessage(const MWCBStatusMessage&) { return true; }
  virtual bool onMessage(const IPOQuotingMessage&) { return true; }
  virtual bool onMessage(const AddOrderMessage&) { return true; }
  virtual bool onMessage(const AddOrderMPIDMessage&) { return true; }
  virtual bool onMessage(const OrderExecutedMessage&) { return true; }
  virtual bool onMessage(const OrderExecutedWithPriceMessage&) { return true; }
  virtual bool onMessage(const OrderCancelMessage&) { return true; }
  virtual bool onMessage(const OrderDeleteMessage&) { return true; }
  virtual bool onMessage(const OrderReplaceMessage&) { return true; }
  virtual bool onMessage(const TradeMessage&) { return true; }
  virtual bool onMessage(const CrossTradeMessage&) { return true; }
  virtual bool onMessage(const BrokenTradeMessage&) { return true; }
  virtual bool onMessage(const NOIIMessage&) { return true; }
  virtual bool onMessage(const RPIIMessage&) { return true; }
  virtual bool onMessage(const LULDAuctionCollarMessage&) { return true; }
  virtual bool onMessage(const UnknownMessage&) { return true; }

 private:
  static uint16_t U16(const uint8_t* p) { return static_cast<uint16_t>((p[0] << 8) | p[1]); }
  static uint32_t U32(const uint8_t* p) {
    return (uint32_t{p[0]} << 24) | (uint32_t{p[1]} << 16) | (uint32_t{p[2]} << 8) | uint32_t{p[3]};
  }
  static uint64_t U64(const uint8_t* p) { return (uint64_t{U32(p)} << 32) | U32(p + 4); }

  bool Walk(const uint8_t* p, size_t n) {
    size_t pos = 0;
    while (pos + 2 <= n) {
      const size_t len = U16(p + pos);
      if (pos + 2 + len > n) break;
      if (!Dispatch(p + pos + 2, len)) return false;
      pos += 2 + len;
    }
    cache_.assign(p + pos, p + n);
    return true;
  }

  template <class M>
  static M Header(const uint8_t* m) {
    M v{};
    v.Type = static_cast<char>(m[0]);
    v.StockLocate = U16(m + 1);
    v.TrackingNumber = U16(m + 3);
    v.Timestamp = (uint64_t{U16(m + 5)} << 32) | U32(m + 7);
    return v;
  }
  template <class M>
  bool Plain(const uint8_t* m, size_t len, size_t want) {
    if (len != want) return false;
    return onMessage(Header<M>(m));
  }

  bool Dispatch(const uint8_t* m, size_t len) {
    if (len == 0) return onMessage(UnknownMessage{0});
    switch (m[0]) {
      case 'S':
        return Plain<SystemEventMessage>(m, len, 12);
      case 'R': {
        if (len != 39) return false;
        auto v = Header<StockDirectoryMessage>(m);
        std::memcpy(v.Stock, m + 11, 8);
        return onMessage(v);
      }
      case 'H':
        return Plain<StockTradingActionMessage>(m, len, 25);
      case 'Y':
        return Plain<RegSHOMessage>(m, len, 20);
      case 'L':
        return Plain<MarketParticipantPositionMessage>(m, len, 26);
      case 'V':
        return Plain<MWCBDeclineMessage>(m, len, 35);
      case 'W':
        return Plain<MWCBStatusMessage>(m, len, 12);
      case 'K':
        return Plain<IPOQuotingMessage>(m, len, 28);
      case 'A': {
        if (len != 36) return false;
        auto v = Header<AddOrderMessage>(m);
        v.OrderReferenceNumber = U64(m + 11);
        v.BuySellIndicator = static_cast<char>(m[19]);
        v.Shares = U32(m + 20);
        std::memcpy(v.Stock, m + 24, 8);
        v.Price = U32(m + 32);
        return onMessage(v);
      }
      case 'F': {
        if (len != 40) return false;
        auto v = Header<AddOrderMPIDMessage>(m);
        v.OrderReferenceNumber = U64(m + 11);
        v.BuySellIndicator = static_cast<char>(m[19]);
        v.Shares = U32(m + 20);
        std::memcpy(v.Stock, m + 24, 8);
        v.Price = U32(m + 32);
        return onMessage(v);
      }
      case 'E': {
        if (len != 31) return false;
        auto v = Header<OrderExecutedMessage>(m);
        v.OrderReferenceNumber = U64(m + 11);
        v.ExecutedShares = U32(m + 19);
        return onMessage(v);
      }
      case 'C': {
        if (len != 36) return false;
        auto v = Header<OrderExecutedWithPriceMessage>(m);
        v.OrderReferenceNumber = U64(m + 11);
        v.ExecutedShares = U32(m + 19);
        v.ExecutionPrice = U32(m + 32);
        return onMessage(v);
      }
      case 'X': {
        if (len != 23) return false;
        auto v = Header<OrderCancelMessage>(m);
        v.OrderReferenceNumber = U64(m + 11);
        v.CanceledShares = U32(m + 19);
        return onMessage(v);
      }
      case 'D': {
        if (len != 19) return false;
        auto v = Header<OrderDeleteMessage>(m);
        v.OrderReferenceNumber = U64(m + 11);
        return onMessage(v);
      }
      case 'U': {
        if (len != 35) return false;
        auto v = Header<OrderReplaceMessage>(m);
        v.OriginalOrderReferenceNumber = U64(m + 11);
        v.NewOrderReferenceNumber = U64(m + 19);
        v.Shares = U32(m + 27);
        v.Price = U32(m + 31);
        return onMessage(v);
      }
      case 'P':
        return Plain<TradeMessage>(m, len, 44);
      case 'Q':
        return Plain<CrossTradeMessage>(m, len, 40);
      case 'B':
        return Plain<BrokenTradeMessage>(m, len, 19);
      case 'I':
        return Plain<NOIIMessage>(m, len, 50);
      case 'N':
        return Plain<RPIIMessage>(m, len, 20);
      case 'J':
        return Plain<LULDAuctionCollarMessage>(m, len, 35);
      default:
        return onMessage(UnknownMessage{static_cast<char>(m[0])});
    }
  }

  std::vector<uint8_t> cache_;
};

}  // namespace ITCH
}  // namespace CppTrader
