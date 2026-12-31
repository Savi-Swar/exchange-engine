// itch_h2h_agg: see driver.h. Built only where CppTrader's source is (offload runners), and
// against the stand-ins in tests/itch_h2h_fake for the unit tests.
#include "itch_h2h/driver.h"
#include "itch_h2h/variant_agg.h"

int main(int argc, char** argv) {
  return itch_h2h::run<itch_h2h::BaseArm>(argc, argv, itch_h2h::kBinary);
}
