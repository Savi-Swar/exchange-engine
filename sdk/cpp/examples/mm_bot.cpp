// Minimal C++ market maker on the SDK: quotes one level each side around the
// mid from the feed, re-quotes when the mid moves, reports fills from drop copy.
//
//   sdk_mm_bot --targets 127.0.0.1:50051 --account 42 --symbol 0 --seconds 10
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <mutex>
#include <string>
#include <thread>

#include "exchange_sdk/client.h"

using namespace exchange_sdk;

int main(int argc, char** argv) {
  std::vector<std::string> targets{"127.0.0.1:50051"};
  AccountId account = 42;
  SymbolId symbol = 0;
  int seconds = 10;
  Qty size = 5;
  Price half = 2, anchor = 10000;
  for (int i = 1; i + 1 < argc; i += 2) {
    std::string k = argv[i], v = argv[i + 1];
    if (k == "--targets") {
      targets.clear();
      size_t p = 0;
      while (p <= v.size()) {
        size_t c = v.find(',', p);
        if (c == std::string::npos) c = v.size();
        targets.push_back(v.substr(p, c - p));
        p = c + 1;
      }
    } else if (k == "--account")
      account = static_cast<AccountId>(std::atoi(v.c_str()));
    else if (k == "--symbol")
      symbol = static_cast<SymbolId>(std::atoi(v.c_str()));
    else if (k == "--seconds")
      seconds = std::atoi(v.c_str());
    else if (k == "--size")
      size = std::atoll(v.c_str());
  }
  Client c(targets, account);

  std::mutex mu;
  std::map<Price, Qty> bids, asks;  // local book for our symbol
  auto md = c.subscribe_market_data({symbol}, [&](const MdUpdate& u) {
    if (u.type != 0 && u.type != 2) return;
    std::lock_guard<std::mutex> g(mu);
    auto& side = u.side == 0 ? bids : asks;
    if (u.qty == 0) side.erase(u.price);
    else side[u.price] = u.qty;
  }, c.shard_of(symbol));

  std::atomic<Qty> position{0};
  std::atomic<int> fills{0};
  OrderId my_bid = 0, my_ask = 0;
  auto ex = c.subscribe_executions([&](const Event& e) {
    if (e.type != EventType::Trade) return;
    ++fills;
    // We are the maker if id1 is ours (it carries our account in the top bits).
    bool mine1 = (e.id1 >> 48) == account, mine2 = (e.id2 >> 48) == account;
    if (mine1 && e.id1 == my_bid) position += e.qty;
    if (mine1 && e.id1 == my_ask) position -= e.qty;
    if (mine2) position += (static_cast<Side>(e.aux) == Side::Buy ? e.qty : -e.qty);
  }, c.shard_of(symbol));

  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  double last_mid = -1;
  auto end = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
  int requotes = 0;
  while (std::chrono::steady_clock::now() < end) {
    double mid;
    {
      std::lock_guard<std::mutex> g(mu);
      if (!bids.empty() && !asks.empty()) mid = (static_cast<double>(bids.rbegin()->first) + static_cast<double>(asks.begin()->first)) / 2;
      else mid = static_cast<double>(anchor);
    }
    if (std::abs(mid - last_mid) >= 1 || (my_bid == 0 && my_ask == 0)) {
      try {
        if (my_bid) c.cancel(symbol, my_bid);
        if (my_ask) c.cancel(symbol, my_ask);
        auto b = c.new_order(symbol, Side::Buy, size, static_cast<Price>(mid) - half);
        auto a = c.new_order(symbol, Side::Sell, size, static_cast<Price>(mid) + half);
        my_bid = b.empty() ? 0 : b[0].id1;
        my_ask = a.empty() ? 0 : a[0].id1;
        last_mid = mid;
        ++requotes;
      } catch (const std::exception& e) {
        std::fprintf(stderr, "%s\n", e.what());
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  if (my_bid) c.cancel(symbol, my_bid);
  if (my_ask) c.cancel(symbol, my_ask);
  md.stop();
  ex.stop();
  std::printf("{\"requotes\": %d, \"fills\": %d, \"position\": %lld}\n", requotes, fills.load(),
              static_cast<long long>(position.load()));
  return 0;
}
