// clock_gap: one thread pinned to one CPU, spinning on CLOCK_MONOTONIC, writing
// every gap between two consecutive reads longer than a threshold. A gap is time
// the thread did not run: the guest scheduler ran something else (the thread's
// involuntary context switches rose across the gap), or nothing in the guest
// could see it (no switch: the hypervisor ran another VM on this vCPU, or an
// interrupt and its softirq ran on this CPU). /proc/stat steal covers the first
// of those only on hypervisors that report it.
//
//   cc -O2 -o clock_gap scripts/clock_gap.c
//   clock_gap CPU SECONDS OUT.csv THRESHOLD_NS
//
// OUT.csv: "start_ns,len_ns,switched" per gap (start on CLOCK_MONOTONIC, the
// clock of loadgen --trace on Linux), then "# reads N cpu C threshold_ns T".
// Used by scripts/e2e_profile.py --clock-gap-bin; Linux only.
#define _GNU_SOURCE
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <time.h>

static long long now_ns(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (long long)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static long nivcsw(void) {
  struct rusage ru;
  getrusage(RUSAGE_THREAD, &ru);
  return ru.ru_nivcsw;
}

int main(int argc, char** argv) {
  if (argc != 5) {
    fprintf(stderr, "usage: clock_gap CPU SECONDS OUT.csv THRESHOLD_NS\n");
    return 2;
  }
  const int cpu = atoi(argv[1]);
  const long long until = now_ns() + (long long)(atof(argv[2]) * 1e9);
  const long long thr = atoll(argv[4]);
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  if (sched_setaffinity(0, sizeof set, &set) != 0) {
    perror("sched_setaffinity");
    return 1;
  }
  // Up to 1M gaps kept in memory: no I/O while measuring.
  enum { kMax = 1 << 20 };
  long long* start = malloc(sizeof(long long) * kMax);
  long long* len = malloc(sizeof(long long) * kMax);
  char* sw = malloc(kMax);
  if (!start || !len || !sw) return 1;
  long n = 0;
  long long reads = 0;
  // The switch count is read with every clock read, so a switch is put on the
  // gap it happened in, not on a later one (a syscall per read: ~0.3 us apart,
  // far under the threshold).
  long cs = nivcsw();
  long long prev = now_ns();
  while (prev < until) {
    const long long t = now_ns();
    const long c = nivcsw();
    ++reads;
    if (t - prev > thr && n < kMax) {
      start[n] = prev;
      len[n] = t - prev;
      sw[n] = c != cs;
      ++n;
    }
    cs = c;
    prev = t;
  }
  FILE* f = fopen(argv[3], "w");
  if (!f) {
    perror(argv[3]);
    return 1;
  }
  for (long i = 0; i < n; ++i) fprintf(f, "%lld,%lld,%d\n", start[i], len[i], sw[i]);
  fprintf(f, "# reads %lld cpu %d threshold_ns %lld\n", reads, cpu, thr);
  fclose(f);
  return 0;
}
