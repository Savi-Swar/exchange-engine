// mdsub: subscribe to the UDP market data feed and report packets, updates,
// gaps, and the last top-of-book per symbol. Measures fan-out health.
//   mdsub --port 30100 [--group 239.1.1.1] [--seconds 10]
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <string>

#include "exchange/md_udp.h"

using namespace exchange;

int main(int argc, char** argv) {
  int port = 30100, seconds = 10;
  std::string group;
  for (int i = 1; i < argc; ++i) {
    std::string s = argv[i];
    if (s == "--port" && i + 1 < argc) port = std::atoi(argv[++i]);
    else if (s == "--group" && i + 1 < argc) group = argv[++i];
    else if (s == "--seconds" && i + 1 < argc) seconds = std::atoi(argv[++i]);
  }
  UdpSubscriber sub(port, group, 500);
  if (!sub.ok()) {
    std::fprintf(stderr, "cannot bind udp port %d\n", port);
    return 1;
  }
  std::map<SymbolId, std::pair<Price, Price>> touch;  // symbol -> (last trade px, last level px)
  uint64_t updates = 0, trades = 0;
  std::vector<MdUpdate> got;
  auto end = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
  while (std::chrono::steady_clock::now() < end) {
    got.clear();
    if (!sub.receive(got)) continue;
    for (const MdUpdate& u : got) {
      ++updates;
      if (u.type == MdType::Trade) {
        ++trades;
        touch[u.symbol].first = u.price;
      } else {
        touch[u.symbol].second = u.price;
      }
    }
  }
  std::printf("{\"packets\": %llu, \"updates\": %llu, \"trades\": %llu, \"gaps\": %llu, "
              "\"reordered\": %llu, \"malformed\": %llu, \"symbols\": %zu}\n",
              static_cast<unsigned long long>(sub.packets()), static_cast<unsigned long long>(updates),
              static_cast<unsigned long long>(trades), static_cast<unsigned long long>(sub.gaps()),
              static_cast<unsigned long long>(sub.reordered()),
              static_cast<unsigned long long>(sub.malformed()), touch.size());
  return 0;
}
