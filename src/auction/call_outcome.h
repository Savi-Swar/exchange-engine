// How the auction exchange counts one bidder call once it stops waiting
// (auction_server_main.cpp, RunAuction step 2). Kept apart from gRPC so the
// rule can be tested with fixed time points (tests/auction_test.cpp).
//
// The wait for the fan-out can end later than the deadline (a loaded host, or
// timer coalescing under background QoS), so whether a call is done when we
// look does not say whether it was on time. Only its arrival does: an OK
// answer that arrived after the deadline is a timeout and its bid is dropped.
// The arrival is stamped when the callback runs, never before the answer came,
// so a late answer cannot pass; the possible error is the conservative one.
#pragma once

namespace auction {

enum class CallOutcome {
  Answered,  // on time; the bid (if any) takes part
  TimedOut,  // no answer by the deadline, gRPC's DEADLINE_EXCEEDED, or an OK answer after it
  Failed,    // any other error status
};

// done: the callback ran. ok / deadline_exceeded: its status (meaningful only
// if done). arrived: when the callback ran (only if done).
template <class TimePoint>
CallOutcome classify_call(bool done, bool ok, bool deadline_exceeded, TimePoint arrived,
                          TimePoint deadline) {
  if (!done) return CallOutcome::TimedOut;
  if (ok) return arrived > deadline ? CallOutcome::TimedOut : CallOutcome::Answered;
  return deadline_exceeded ? CallOutcome::TimedOut : CallOutcome::Failed;
}

}  // namespace auction
