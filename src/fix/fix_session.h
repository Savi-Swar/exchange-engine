// FIX 4.4 session layer as a pure state machine: bytes in, bytes out, application
// messages up, with an injected clock. No sockets, so it is unit-testable and the
// same code runs under the gateway's poll loop.
//
// Acceptor side only (the venue). Handles Logon (with ResetSeqNumFlag),
// Heartbeat/TestRequest, ResendRequest (app messages resent with PossDupFlag,
// admin gaps filled with SequenceReset-GapFill), SequenceReset, Logout, and
// session-level Reject for messages missing required header fields. Inbound
// sequence gaps trigger one ResendRequest; the out-of-order message is dropped
// and the counterparty's resend delivers it in order. A too-low sequence number
// without PossDupFlag is a fatal error (Logout, disconnect) as the spec requires.
#pragma once

#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <string>
#include <string_view>

#include "fix/fix_message.h"

namespace exchange::fix {

struct SessionConfig {
  std::string sender_comp_id = "EXCHANGE";
  int64_t logon_timeout_ms = 10'000;     // first message must be a Logon within this
  int64_t default_heartbeat_ms = 30'000; // if the Logon carries no HeartBtInt
  size_t resend_store_max = 100'000;     // app messages kept for ResendRequest
  // A message whose BodyLength passes this ends the session as soon as its header
  // is read, before its body is buffered. Bounds what one peer can make the session
  // hold, and answers an oversized message in one read instead of after all of it.
  size_t max_body_bytes = 64 * 1024;
};

class Session {
 public:
  // Called for every in-sequence application message after logon.
  using AppHandler = std::function<void(const Message&)>;

  Session(SessionConfig cfg, int64_t now_ms, AppHandler on_app)
      : cfg_(std::move(cfg)), on_app_(std::move(on_app)), created_ms_(now_ms), last_in_ms_(now_ms),
        last_out_ms_(now_ms) {}

  // Feed inbound bytes. Complete messages are processed immediately.
  void on_bytes(std::string_view data, int64_t now_ms) {
    in_buf_.append(data);
    size_t off = 0;
    while (off < in_buf_.size() && !disconnect_) {
      Message m;
      size_t used = 0;
      std::string err;
      ParseStatus st =
          parse(std::string_view(in_buf_).substr(off), m, used, &err, cfg_.max_body_bytes);
      if (st == ParseStatus::Incomplete) break;
      if (st == ParseStatus::Malformed) {
        // Framing is lost; the spec says ignore garbled messages, but without a
        // frame boundary we cannot resync safely. Disconnect.
        last_error_ = "malformed message: " + err;
        disconnect_ = true;
        break;
      }
      off += used;
      last_in_ms_ = now_ms;
      handle(m, now_ms);
    }
    in_buf_.erase(0, off);
  }

  // Drive heartbeats and timeouts. Call at least every second.
  void on_timer(int64_t now_ms) {
    if (disconnect_) return;
    if (!logged_on_) {
      if (now_ms - created_ms_ >= cfg_.logon_timeout_ms) {
        last_error_ = "no Logon received";
        disconnect_ = true;
      }
      return;
    }
    if (now_ms - last_out_ms_ >= heartbeat_ms_) {
      Message hb;
      hb.set(tag::MsgType, msg::Heartbeat);
      send_admin(hb, now_ms);
    }
    int64_t idle = now_ms - last_in_ms_;
    if (test_req_pending_) {
      if (now_ms - test_req_sent_ms_ >= heartbeat_ms_ * 12 / 10) {
        Message lo;
        lo.set(tag::MsgType, msg::Logout);
        lo.set(tag::Text, "no response to TestRequest");
        send_admin(lo, now_ms);
        last_error_ = "TestRequest timed out";
        disconnect_ = true;
      }
    } else if (idle >= heartbeat_ms_ * 12 / 10) {
      Message tr;
      tr.set(tag::MsgType, msg::TestRequest);
      test_req_id_ = "TEST" + std::to_string(++test_req_counter_);
      tr.set(tag::TestReqID, test_req_id_);
      send_admin(tr, now_ms);
      test_req_pending_ = true;
      test_req_sent_ms_ = now_ms;
    }
  }

  // Application message out (ExecutionReport etc). Header fields are added
  // here; the body must start with MsgType (35). Stored for resend.
  void send_app(Message body, int64_t now_ms) {
    uint64_t seq = out_seq_next_++;
    std::string ts = utc_timestamp(now_ms);
    out_buf_ += frame(body, seq, ts, false, "").encode();
    last_out_ms_ = now_ms;
    store_[seq] = Stored{std::move(body), std::move(ts)};
    if (store_.size() > cfg_.resend_store_max) store_.erase(store_.begin());
  }

  // Graceful logout initiated by the venue.
  void logout(std::string_view text, int64_t now_ms) {
    Message lo;
    lo.set(tag::MsgType, msg::Logout);
    if (!text.empty()) lo.set(tag::Text, text);
    send_admin(lo, now_ms);
    logout_sent_ = true;
  }

  std::string take_outbound() {
    std::string s = std::move(out_buf_);
    out_buf_.clear();
    return s;
  }
  bool has_outbound() const { return !out_buf_.empty(); }
  bool should_disconnect() const { return disconnect_; }
  bool logged_on() const { return logged_on_; }
  const std::string& target_comp_id() const { return target_; }
  const std::string& last_error() const { return last_error_; }
  uint64_t in_seq_expected() const { return in_seq_expected_; }
  uint64_t out_seq_next() const { return out_seq_next_; }
  int64_t heartbeat_ms() const { return heartbeat_ms_; }

 private:
  struct Stored {
    Message body;
    std::string sending_time;
  };

  Message frame(const Message& body, uint64_t seq, std::string_view sending_time, bool poss_dup,
                std::string_view orig_sending_time) const {
    Message m;
    m.set(tag::MsgType, body.type());
    m.set(tag::SenderCompID, cfg_.sender_comp_id);
    m.set(tag::TargetCompID, target_.empty() ? std::string_view("UNKNOWN") : std::string_view(target_));
    m.set(tag::MsgSeqNum, static_cast<int64_t>(seq));
    m.set(tag::SendingTime, sending_time);
    if (poss_dup) {
      m.set(tag::PossDupFlag, 'Y');
      m.set(tag::OrigSendingTime, orig_sending_time);
    }
    for (const auto& f : body.fields())
      if (f.tag != tag::MsgType) m.set(f.tag, f.value);
    return m;
  }

  void send_admin(const Message& body, int64_t now_ms) {
    uint64_t seq = out_seq_next_++;
    out_buf_ += frame(body, seq, utc_timestamp(now_ms), false, "").encode();
    last_out_ms_ = now_ms;
    // Admin messages are not stored: a ResendRequest covering them gets a GapFill.
  }

  void session_reject(const Message& in, int reason, std::string_view text, int64_t now_ms,
                      int ref_tag = 0) {
    Message r;
    r.set(tag::MsgType, msg::Reject);
    if (auto s = in.get_int(tag::MsgSeqNum)) r.set(tag::RefSeqNum, *s);
    if (ref_tag) r.set(tag::RefTagID, ref_tag);
    if (in.has(tag::MsgType)) r.set(tag::RefMsgType, in.type());
    r.set(tag::SessionRejectReason, reason);
    r.set(tag::Text, text);
    send_app(r, now_ms);  // Reject is an app-level seq consumer per spec: stored, resendable
  }

  void fatal(std::string_view why, int64_t now_ms) {
    Message lo;
    lo.set(tag::MsgType, msg::Logout);
    lo.set(tag::Text, why);
    send_admin(lo, now_ms);
    last_error_ = std::string(why);
    disconnect_ = true;
  }

  void handle(const Message& m, int64_t now_ms) {
    std::string_view type = m.type();
    if (type.empty()) return session_reject(m, 1, "missing MsgType", now_ms, tag::MsgType);
    auto seq_opt = m.get_int(tag::MsgSeqNum);
    if (!seq_opt || *seq_opt <= 0) return session_reject(m, 1, "missing MsgSeqNum", now_ms, tag::MsgSeqNum);
    if (!m.has(tag::SenderCompID) || !m.has(tag::TargetCompID))
      return session_reject(m, 1, "missing CompID", now_ms, tag::SenderCompID);
    if (m.get_or(tag::TargetCompID) != cfg_.sender_comp_id) return fatal("wrong TargetCompID", now_ms);
    uint64_t seq = static_cast<uint64_t>(*seq_opt);
    bool poss_dup = m.get_or(tag::PossDupFlag) == "Y";

    if (!logged_on_) {
      target_ = std::string(m.get_or(tag::SenderCompID));  // so the reply is addressed
      if (type != msg::Logon) return fatal("first message must be Logon", now_ms);
      if (m.get_or(tag::ResetSeqNumFlag) == "Y") {
        in_seq_expected_ = 1;
        out_seq_next_ = 1;
        store_.clear();
      }
      if (auto hb = m.get_int(tag::HeartBtInt); hb && *hb > 0) heartbeat_ms_ = *hb * 1000;
      else heartbeat_ms_ = cfg_.default_heartbeat_ms;
      if (seq < in_seq_expected_) return fatal("MsgSeqNum too low on Logon", now_ms);
      bool gap = seq > in_seq_expected_;
      if (!gap) ++in_seq_expected_;
      logged_on_ = true;
      Message reply;
      reply.set(tag::MsgType, msg::Logon);
      reply.set(tag::EncryptMethod, 0);
      reply.set(tag::HeartBtInt, heartbeat_ms_ / 1000);
      if (m.get_or(tag::ResetSeqNumFlag) == "Y") reply.set(tag::ResetSeqNumFlag, 'Y');
      send_admin(reply, now_ms);
      if (gap) {
        // Logon itself is processed; ask for what we missed, then expect the
        // counterparty to resend from the gap through the Logon (gap-filled).
        request_resend(now_ms);
      }
      return;
    }

    if (type == msg::SequenceReset) {
      bool gap_fill = m.get_or(tag::GapFillFlag) == "Y";
      auto new_seq = m.get_int(tag::NewSeqNo);
      if (!new_seq) return session_reject(m, 1, "missing NewSeqNo", now_ms, tag::NewSeqNo);
      if (!gap_fill) {  // Reset mode: unconditional
        in_seq_expected_ = static_cast<uint64_t>(*new_seq);
        resend_requested_ = false;
        return;
      }
      if (seq < in_seq_expected_) {
        if (poss_dup) return;
        return fatal("MsgSeqNum too low", now_ms);
      }
      if (seq > in_seq_expected_) return request_resend(now_ms);
      if (static_cast<uint64_t>(*new_seq) <= in_seq_expected_)
        return session_reject(m, 5, "NewSeqNo not greater than expected", now_ms, tag::NewSeqNo);
      in_seq_expected_ = static_cast<uint64_t>(*new_seq);
      resend_requested_ = false;
      return;
    }

    if (seq < in_seq_expected_) {
      if (poss_dup) return;  // duplicate of something we already have
      return fatal("MsgSeqNum too low, expecting " + std::to_string(in_seq_expected_) +
                       " received " + std::to_string(seq),
                   now_ms);
    }
    if (seq > in_seq_expected_) {
      // Spec allows processing a Logout or ResendRequest out of order; we keep
      // it simple and ask for the gap. The counterparty resends everything.
      if (type == msg::Logout) {
        Message lo;
        lo.set(tag::MsgType, msg::Logout);
        send_admin(lo, now_ms);
        disconnect_ = true;
        return;
      }
      return request_resend(now_ms);
    }
    ++in_seq_expected_;
    resend_requested_ = false;

    if (type == msg::Heartbeat) {
      if (test_req_pending_ && m.get_or(tag::TestReqID) == test_req_id_) test_req_pending_ = false;
      return;
    }
    if (type == msg::TestRequest) {
      Message hb;
      hb.set(tag::MsgType, msg::Heartbeat);
      hb.set(tag::TestReqID, m.get_or(tag::TestReqID));
      send_admin(hb, now_ms);
      return;
    }
    if (type == msg::ResendRequest) {
      auto b = m.get_int(tag::BeginSeqNo), e = m.get_int(tag::EndSeqNo);
      if (!b || !e) return session_reject(m, 1, "missing BeginSeqNo/EndSeqNo", now_ms, tag::BeginSeqNo);
      resend(static_cast<uint64_t>(*b), static_cast<uint64_t>(*e), now_ms);
      return;
    }
    if (type == msg::Logout) {
      if (!logout_sent_) {
        Message lo;
        lo.set(tag::MsgType, msg::Logout);
        send_admin(lo, now_ms);
      }
      disconnect_ = true;
      return;
    }
    if (type == msg::Logon) return session_reject(m, 99, "already logged on", now_ms);
    if (type == msg::Reject) return;  // counterparty rejected something of ours; nothing to do
    if (poss_dup) {
      // A legitimately resent app message that we had not seen: process it.
    }
    if (on_app_) on_app_(m);
  }

  void request_resend(int64_t now_ms) {
    if (resend_requested_) return;  // one request per gap
    Message rr;
    rr.set(tag::MsgType, msg::ResendRequest);
    rr.set(tag::BeginSeqNo, static_cast<int64_t>(in_seq_expected_));
    rr.set(tag::EndSeqNo, 0);
    send_admin(rr, now_ms);
    resend_requested_ = true;
  }

  // Resend [begin, end] (end = 0 means through the last sent). Stored app
  // messages go out with PossDupFlag=Y; runs of admin (unstored) sequence
  // numbers collapse into one SequenceReset-GapFill each.
  void resend(uint64_t begin, uint64_t end, int64_t now_ms) {
    if (end == 0 || end >= out_seq_next_) end = out_seq_next_ - 1;
    if (begin == 0) begin = 1;
    std::string ts = utc_timestamp(now_ms);
    uint64_t gap_start = 0;
    auto flush_gap = [&](uint64_t next) {
      if (!gap_start) return;
      Message sr;
      sr.set(tag::MsgType, msg::SequenceReset);
      sr.set(tag::GapFillFlag, 'Y');
      sr.set(tag::NewSeqNo, static_cast<int64_t>(next));
      out_buf_ += frame(sr, gap_start, ts, true, ts).encode();
      gap_start = 0;
    };
    for (uint64_t s = begin; s <= end; ++s) {
      auto it = store_.find(s);
      if (it == store_.end()) {
        if (!gap_start) gap_start = s;
        continue;
      }
      flush_gap(s);
      out_buf_ += frame(it->second.body, s, ts, true, it->second.sending_time).encode();
    }
    flush_gap(end + 1);
    last_out_ms_ = now_ms;
  }

  SessionConfig cfg_;
  AppHandler on_app_;
  std::string target_;
  std::string in_buf_, out_buf_;
  std::map<uint64_t, Stored> store_;
  uint64_t in_seq_expected_ = 1, out_seq_next_ = 1;
  int64_t created_ms_, last_in_ms_, last_out_ms_;
  int64_t heartbeat_ms_ = 30'000;
  int64_t test_req_sent_ms_ = 0;
  int test_req_counter_ = 0;
  std::string test_req_id_;
  std::string last_error_;
  bool logged_on_ = false, disconnect_ = false, logout_sent_ = false, test_req_pending_ = false,
       resend_requested_ = false;
};

}  // namespace exchange::fix
