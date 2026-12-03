# HANDOFF: things only Savi can decide or do

Rule in force: spend no money. Items below need a decision or a payment and are
parked here with the cheapest option and its price. Everything else proceeds.

## 1. GKE deployment and the cost-per-million-orders study (roadmap Dec-Feb, Mar-May)

What: run the 3-shard StatefulSet on a real GKE cluster to measure in-cluster
end-to-end latency, the pod-kill recovery time on real nodes, and $ per million
orders. The manifests in `k8s/` are ready and validated on kind.

Cheapest option: GKE Autopilot, 3 pods at 1 vCPU / 1 GiB each for one 2-hour
measurement session, roughly $0.40 to $0.60 of compute plus the Autopilot
cluster fee (about $0.10/hour; the first zonal/Autopilot cluster per billing
account is free under the GKE free tier). Expected total for one session: under
$2, but it requires a GCP project with billing enabled. `gcloud` is logged in
on this machine; the billing link is yours to make.

Alternative at $0: the numbers that do not need GCP (in-cluster latency,
pod-kill recovery) are measured on kind on this Mac and labelled as such. The
cost number stays "not measured" in the README until a GKE session is approved.

## 2. Public paper-trading venue and competition hosting (roadmap Sep-Nov)

What: a reachable endpoint for external bots, a leaderboard page, SDK docs.

Done at $0: the results site is live on GitHub Pages at
http://saviturswarup.com/exchange-engine/ (rebuilt by `.github/workflows/pages.yml`
from the committed JSON in `bench/results/`). Its leaderboard page appears once a
`compete` run is committed. External bots can already read the feed through the
websocket gateway (`md_ws_gateway`) and trade over gRPC or FIX.

Still open: the venue itself run on this Mac
behind a free Cloudflare Tunnel or Tailscale Funnel (both free tiers need an
account but no card) during competition hours only. Nothing here is started
until you say which tunnel account to use, since it exposes a port on this
machine.

## 3. Real order-flow data beyond the one free LOBSTER day

The AMZN 2012-06-21 sample is free and in use. More days/symbols from LOBSTER
are paid (academic licence). The Coinbase level-3 public feed delivered no
messages on 2026-12-03 (script kept in tools/); a retry on another day costs
nothing. No action needed unless you want more real days.

## 4. Where the posts go

`posts/` has two drafts (deterministic replay; sequencer failover). The roadmap
wants them public. Options at $0: the repo itself (already public), GitHub Pages
next to the results site, or an external blog that needs an account (dev.to,
Medium, Substack, all free). Which one, and under what byline, is yours to
choose; nothing is posted until you say so. The failover post's numbers are
replaced by the 1,000-kill run before it goes anywhere.
