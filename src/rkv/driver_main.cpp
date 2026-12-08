// rkv_client_driver: the C++ client behind storage-engine's conformance-kit
// driver contract (header of src/bin/rkv-client-driver.rs there):
//
//   rkv_client_driver --addrs a,b,c [--timeout-ms 10000] [--rpc-timeout-ms 2000] [--cluster ID]
//
// One JSON request per stdin line, one JSON reply per stdout line, in order;
// byte strings are lowercase hex.
//   {"op":"put","key":"6b","value":"76"}            -> {"ok":true}
//   {"op":"delete","key":"6b"}                      -> {"ok":true}
//   {"op":"get","key":"6b"}                         -> {"ok":true,"value":"76"|null}
//   {"op":"scan","start":"61","end":null,"limit":5} -> {"ok":true,"kvs":[["61","31"],...]}
//   failure -> {"ok":false,"error":"rejected"|"unavailable"|"bad_request","message":"..."}
// The contract has two failure kinds: WrongShard and Frozen (not routed by this
// client) and TooLarge (a frame over 256 MiB, refused before sending) report "rejected",
// WrongCluster reports "unavailable", as the reference driver does for its WrongCluster.
//
// RKV_DRIVER_BREAK=no-session sends writes without the session trailer: the
// kit's negative control, which must fail its `retry` case.
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <optional>
#include <string>

#include "rkv/client.h"
#include "rkv/json.h"

namespace {

std::string hex(const rkv::Bytes& b) {
  static constexpr char kDigits[] = "0123456789abcdef";
  std::string s;
  s.reserve(b.size() * 2);
  for (auto c : b) {
    s.push_back(kDigits[c >> 4]);
    s.push_back(kDigits[c & 15]);
  }
  return s;
}

std::optional<rkv::Bytes> unhex(const rkv::json::Value* v) {
  if (v == nullptr || v->type != rkv::json::Value::Type::String || v->text.size() % 2 != 0) {
    return std::nullopt;
  }
  auto nib = [](char c) -> int {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
  };
  rkv::Bytes out;
  out.reserve(v->text.size() / 2);
  for (std::size_t i = 0; i < v->text.size(); i += 2) {
    const int hi = nib(v->text[i]), lo = nib(v->text[i + 1]);
    if (hi < 0 || lo < 0) return std::nullopt;
    out.push_back(static_cast<std::uint8_t>(hi * 16 + lo));
  }
  return out;
}

std::string fail(const char* kind, const std::string& message) {
  return std::string("{\"ok\":false,\"error\":\"") + kind +
         "\",\"message\":" + rkv::json::quote(message) + "}";
}

std::string fail(const rkv::ClientError& e) {
  const char* kind = "rejected";
  if (e.kind == rkv::ErrorKind::Unavailable || e.kind == rkv::ErrorKind::WrongCluster) {
    kind = "unavailable";
  }
  return fail(kind, std::string(rkv::error_kind_name(e.kind)) + ": " + e.message);
}

std::string handle(rkv::Client& c, const std::string& line, std::chrono::milliseconds timeout) {
  std::string err;
  const auto req = rkv::json::parse(line, &err);
  if (!req) return fail("bad_request", err);
  const auto* op = req->get("op");
  if (op == nullptr || op->type != rkv::json::Value::Type::String) {
    return fail("bad_request", "missing op");
  }
  const auto deadline = rkv::Clock::now() + timeout;
  const std::string& o = op->text;
  if (o == "put") {
    const auto k = unhex(req->get("key")), v = unhex(req->get("value"));
    if (!k || !v) return fail("bad_request", "put needs hex key and value");
    const auto r = c.put(*k, *v, deadline);
    return r.ok() ? "{\"ok\":true}" : fail(r.error());
  }
  if (o == "delete") {
    const auto k = unhex(req->get("key"));
    if (!k) return fail("bad_request", "delete needs a hex key");
    const auto r = c.del(*k, deadline);
    return r.ok() ? "{\"ok\":true}" : fail(r.error());
  }
  if (o == "get") {
    const auto k = unhex(req->get("key"));
    if (!k) return fail("bad_request", "get needs a hex key");
    const auto r = c.get(*k, deadline);
    if (!r.ok()) return fail(r.error());
    if (!r.value()) return "{\"ok\":true,\"value\":null}";
    return "{\"ok\":true,\"value\":\"" + hex(*r.value()) + "\"}";
  }
  if (o == "scan") {
    const auto s = unhex(req->get("start"));
    const auto* endv = req->get("end");
    const auto* limv = req->get("limit");
    std::optional<rkv::Bytes> end;
    if (endv != nullptr && !endv->is_null()) {
      end = unhex(endv);
      if (!end) return fail("bad_request", "scan end must be hex or null");
    }
    const auto limit = limv != nullptr ? limv->as_u64() : std::nullopt;
    if (!s || !limit) return fail("bad_request", "scan needs a hex start and a limit");
    const auto r = c.scan(*s, end, *limit, deadline);
    if (!r.ok()) return fail(r.error());
    std::string out = "{\"ok\":true,\"kvs\":[";
    bool first = true;
    for (const auto& [k, v] : r.value().kvs) {
      if (!first) out += ",";
      first = false;
      out += "[\"" + hex(k) + "\",\"" + hex(v) + "\"]";
    }
    return out + "]}";
  }
  return fail("bad_request", "unknown op " + o);
}

[[noreturn]] void usage(const char* why) {
  std::cerr << "rkv_client_driver: " << why
            << "\nusage: rkv_client_driver --addrs host:port,... [--timeout-ms N] "
               "[--rpc-timeout-ms N] [--cluster ID]\n";
  std::exit(2);
}

long long number(const char* s) {
  char* end = nullptr;
  errno = 0;
  const long long v = std::strtoll(s, &end, 10);
  if (errno != 0 || end == s || *end != '\0' || v < 0) usage("bad number");
  return v;
}

}  // namespace

int main(int argc, char** argv) {
  rkv::ClientOptions opts;
  std::chrono::milliseconds timeout{10000};
  bool have_addrs = false;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (i + 1 >= argc) usage(("flag needs a value: " + a).c_str());
    const char* v = argv[++i];
    if (a == "--addrs") {
      std::string s = v;
      std::size_t pos = 0;
      while (pos <= s.size()) {
        const auto comma = s.find(',', pos);
        const auto part =
            s.substr(pos, comma == std::string::npos ? std::string::npos : comma - pos);
        if (!part.empty()) opts.addrs.push_back(part);
        if (comma == std::string::npos) break;
        pos = comma + 1;
      }
      have_addrs = !opts.addrs.empty();
    } else if (a == "--timeout-ms") {
      timeout = std::chrono::milliseconds(number(v));
    } else if (a == "--rpc-timeout-ms") {
      opts.rpc_timeout = std::chrono::milliseconds(number(v));
    } else if (a == "--cluster") {
      opts.cluster = static_cast<std::uint64_t>(number(v));
    } else {
      usage(("unknown flag " + a).c_str());
    }
  }
  if (!have_addrs) usage("--addrs is required");
  if (const char* brk = std::getenv("RKV_DRIVER_BREAK");
      brk && std::strcmp(brk, "no-session") == 0) {
    opts.session_trailer = false;
  }
  rkv::Client client(std::move(opts));
  std::string line;
  while (std::getline(std::cin, line)) {
    if (line.find_first_not_of(" \t\r") == std::string::npos) continue;
    std::cout << handle(client, line, timeout) << '\n' << std::flush;
  }
  return 0;
}
