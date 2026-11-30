# Phase 2 ideas

Not in V1. Ideas land here by default instead of expanding scope.

- **Better adoption proxies.** Dependents counts (deps.dev, GitHub dependency graph) and full PyPI
  history (BigQuery public dataset). Both need tools outside the V1 stack.
- **GitHub events from OpenDigger, with completeness monitoring (D015 Direction 2).** Health flags
  per hour × event type from the mirror's per-minute manifests, plus reconciliation against repo
  snapshots. It brings real late data (pushes arrive up to 33 h late), but it's 10 GB a day and
  depends on one volunteer.
- **Star history from OpenDigger WatchEvents (D018).** Rebuild per-star events back to
  2026-09-06, the only public source left for star timestamps. About 10 GB a day to scan.
- **Bluesky Jetstream.** A public WebSocket stream of every post, filtered for project names:
  the only genuinely push-based source. It needs an always-on producer, which serverless can't
  host.
- **HN via the Firebase `updates` feed** instead of polling Algolia: items change (points,
  comments), so it's an upsert/CDC story rather than append-only.
- **Conda download stats** (weekly batch files) for more adoption coverage.
- **Website follow-ups** (the site itself shipped in D031). "Why?": click a spike to list its
  evidence (`signal_evidence`, linking to GitHub). A compare view (2–3 projects overlaid), a
  weekly digest of label changes, and a "JSON ↗" link next to each project's GitHub link.
- **Market intelligence for VCs** (Manav, 2026-11-29). The same signals as a tool for investors:
  watchlists, an email digest when a label changes, CSV export, and wider coverage than AI
  inference (out of V1 scope). A paid version would also end the Vercel Hobby plan's
  non-commercial fit (D031).
- **Spike-robust labels.** On 2026-11-23 SGLang read as attention without adoption (PyPI −44%),
  but the drop came from a three-day burst (78k–137k downloads a day on Oct 26–28, about 10×
  normal) sitting in the prior window. Two days later it had rolled out and the label was gone.
  Options: the median instead of the mean per window, or a label that must hold for N
  consecutive days before it shows. Decide before the README picks its finding.
