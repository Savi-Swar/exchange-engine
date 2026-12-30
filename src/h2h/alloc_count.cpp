// A counting global operator new for book_h2h_alloc (untimed: the counts come from a build
// that is never timed). Every allocation through new/new[] adds to two relaxed counters.
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <new>

namespace h2h_alloc {
std::atomic<uint64_t> g_count{0};
std::atomic<uint64_t> g_bytes{0};
uint64_t count() {
  return g_count.load(std::memory_order_relaxed);
}
uint64_t bytes() {
  return g_bytes.load(std::memory_order_relaxed);
}
}  // namespace h2h_alloc

namespace {
void* counted(std::size_t n) {
  h2h_alloc::g_count.fetch_add(1, std::memory_order_relaxed);
  h2h_alloc::g_bytes.fetch_add(n, std::memory_order_relaxed);
  if (void* p = std::malloc(n == 0 ? 1 : n)) return p;
  throw std::bad_alloc();
}
}  // namespace

void* operator new(std::size_t n) {
  return counted(n);
}
void* operator new[](std::size_t n) {
  return counted(n);
}
void operator delete(void* p) noexcept {
  std::free(p);
}
void operator delete[](void* p) noexcept {
  std::free(p);
}
void operator delete(void* p, std::size_t) noexcept {
  std::free(p);
}
void operator delete[](void* p, std::size_t) noexcept {
  std::free(p);
}
