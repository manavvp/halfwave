# Design decisions

Format: Context / Decision / Alternatives / Trade-off / Interview angle.
Numbered in order; superseded entries stay and are marked, never deleted.

---

## D001: Kafka provider is Confluent Cloud
*2026-09-27*

- **Context:** Kafka has to be hosted and reachable from Databricks serverless, so localhost is out.
  The riskiest platform unknown is `from_avro` + Schema Registry on serverless.
- **Decision:** Confluent Cloud, with Confluent Schema Registry.
- **Alternatives:** Redpanda Serverless. It's simpler to operate and has a Confluent-compatible SR,
  but it uses SCRAM auth, and Databricks' Kafka/SR docs and examples are written against Confluent.
  Its "easy to run locally" advantage doesn't apply because we can't use a local broker.
- **Trade-off:** The signup credits are time-limited and the project will probably outlive them.
  To keep costs down, bound the firehose runs, delete the firehose topic afterwards, and keep volume
  small. Switching providers later only changes the bootstrap servers, credentials and SR URL,
  because the Kafka protocol is the same.
- **Interview angle:** "I picked the provider that cut down the unknowns in my riskiest integration,
  and kept the switching cost to configuration only."

## D002: Bronze is append-only with idempotent batch writes (no MERGE)
*2026-09-27. Supersedes the original spec's "MERGE on (source, source_event_id)".*

- **Context:** `foreachBatch` is at-least-once. If the job dies after writing a micro-batch but
  before the checkpoint records it as committed, Spark re-runs that same batch (same `batchId`,
  same offsets) on restart. Without protection, the rows land twice.
- **Decision:** Bronze appends raw rows plus Kafka metadata. Every write inside `foreachBatch` sets
  `txnAppId = <stable per-table id>` and `txnVersion = batchId`. Delta records the
  `(appId, version)` pair in its transaction log and skips any later write whose version has already
  been committed, so a replayed batch is a no-op. Bronze does not dedup at all.
- **Alternatives:** MERGE on `(source, source_event_id)`. It's idempotent too, but every batch has
  to join against the whole target table to find matches, so the cost grows as the table grows. The
  firehose table is exactly where we want clean throughput numbers, and we're on a daily compute
  quota. It would also dedup a second time, repeating what silver does (D003).
- **Trade-off:** Bronze contains source duplicates, which is on purpose: it's a faithful log and
  the evidence for the duplicate drill. **Gotcha:** if a checkpoint is deleted or reset, `batchId`
  restarts at 0 and every write would be silently skipped as "already done." A checkpoint reset
  therefore needs a new `txnAppId`. This is recorded in the runbook.
- **Interview angle:** "The sink is idempotent per batch, not per row. Retries are absorbed by
  batch identity, so bronze never needs a MERGE."

## D003: Dedup happens exactly once, in silver
*2026-09-27*

- **Context:** There are two different ways a duplicate can appear. (1) *Pipeline retries*: the
  same Kafka offsets are processed twice. D002 handles those. (2) *Source duplicates*: the same
  real-world event is produced twice (a replay, a re-poll, a producer retry) and lands at
  *different* offsets. Offset-based protection can't see those.
- **Decision:** Silver runs `dropDuplicatesWithinWatermark` on `(source, source_event_id)` with an
  event-time watermark. That is the only dedup. Gold `unique` tests act as a backstop that
  *detects* anything that slips through; they don't fix it.
- **Alternatives:** Dedup in bronze (MERGE) as well as silver. Rejected because it's redundant and
  you'd have to answer "why both?". Plain `dropDuplicates` without a watermark was also rejected,
  because its state grows forever.
- **Trade-off:** Streaming dedup state is bounded by the watermark. Two copies further apart than
  the watermark delay are not both kept in state. Rows older than the watermark are dropped as late,
  so re-running an old backfill is silently ignored. That's correct for duplicates, but it means
  real reprocessing needs a full refresh (D006).
- **Interview angle:** "Each kind of duplicate has exactly one owner. Offsets are handled at the
  sink, and business identity is handled in silver."

## D004: Deterministic `source_event_id` per source
*2026-09-27*

- **Context:** D003 dedups on `source_event_id`. It has to be identical every time the same
  real-world fact is seen, so it can't use poll timestamps or random UUIDs.
- **Decision:**

  | Source | `source_event_id` |
  |---|---|
  | GH Archive | GitHub event `id` |
  | HN (Algolia) | `objectID` |
  | PyPI (pypistats) | `{package}:{date}:{category}` |
  | Docker Hub | `{namespace}/{image}:{snapshot_date_utc}`. One snapshot per UTC day, and the first poll of the day wins |

- **Alternatives:** Hash the whole payload. Rejected because the same fact re-fetched with a changed
  field (such as an HN points count) would get a new ID and sneak past dedup.
- **Trade-off:** Docker's rule throws away intra-day polls. That's fine, because the signal is a
  daily delta.
- **Interview angle:** "Idempotency is only as good as the key. I derived the key from the source's
  identity for the fact, never from when I happened to see it."

## D005: Streaming daily aggregation only for GH Archive and HN
*2026-09-27*

- **Context:** The spec's single streaming aggregation is daily buckets per entity per signal.
  PyPI and Docker Hub already arrive as one row per day.
- **Decision:** The watermarked daily aggregation runs on GH Archive and HN events. PyPI and Docker
  rows are normalized into the event model and go straight on. Rolling windows and Docker
  snapshot deltas stay in dbt.
- **Alternatives:** Aggregate every source uniformly. Rejected because it's an identity operation
  on daily data, it adds state, and it delays output until the watermark passes, for no benefit.
- **Trade-off:** Two paths through silver instead of one. The common event model keeps downstream
  code uniform.
- **Interview angle:** "I put stateful streaming only where events are finer-grained than the
  output. Anything already at the target grain doesn't need state."

## D006: Backfill is 90 days, streamed, in event-time order; reprocessing = full refresh
*2026-09-27*

- **Context:** I measured one GH Archive day (Sunday 2026-09-20) with HEAD requests: 24 hourly
  files, ~403 MB compressed. Weekdays are probably higher, so 90 days is roughly 36–55 GB of
  download. The earlier worry about "hundreds of GB" was wrong. Watermarks drop rows that arrive
  out of order by more than the delay.
- **Decision:** The backfill producer streams each hourly file, filters to registry repos, and
  discards it without writing to disk. It produces hours in ascending order. It's validated on
  1 day before the full 90. To reprocess silver (for example after changing resolution rules),
  run an SDP full refresh from bronze.
- **Alternatives:** Download files and keep them locally. Rejected because it costs disk for no
  benefit. The GitHub stargazers API was also rejected: it covers stars only, and it would be a
  different source from the firehose.
- **Trade-off:** Re-downloading is needed if the filter changes. That's acceptable because it's
  bounded and cheap.
- **Interview angle:** "A backfill fights the watermark unless it's ordered. I ordered the replay
  and made reprocessing an explicit full refresh from an immutable bronze."

## D007: Delivery is a vertical slice first
*2026-09-27*

- **Context:** Applications go out ~Oct 7. It's 10 days to learn six technologies and build four
  sources.
- **Decision:** By Oct 7, GH Archive + PyPI run end to end: Kafka → bronze → silver → dbt, with
  drills and a README finding. HN, Docker deltas, SCD2, Mongo and FastAPI follow before onsites.
  Timeline in SPEC.md.
- **Alternatives:** Build every layer for all four sources at once. Rejected because it risks four
  sources stuck in bronze with nothing to show.
- **Trade-off:** The quarantine table stays thin until HN lands, because exact-alias sources rarely
  quarantine.
- **Interview angle:** "I shipped a thin, complete slice and widened it, rather than a wide pipeline
  with no output."

## D008: Daily pollers run as a scheduled serverless Databricks Job
*2026-10-02*

- **Context:** Docker Hub, PyPI and HN are polled daily, and SPEC.md didn't say where producers
  run. Docker Hub only exposes the current pull count, so every missed day is a permanent gap.
  Verified 2026-10-02: serverless can reach hub.docker.com, pypistats.org and hn.algolia.com.
- **Decision:** Each poller is a plain Python module (`python -m producers.sources.<source>`)
  that reads only env vars. A thin notebook in `databricks/jobs/` copies secrets from scope
  `radar` into env vars and calls the module's `main()`. A Databricks Job runs it daily. The
  same code runs locally for development.
- **Alternatives:** A laptop cron or launchd job, rejected because it misses days whenever the
  laptop is asleep. Calling `dbutils.secrets` from inside the producer, rejected because the
  code would then only run on Databricks and would need mocks locally.
- **Trade-off:** It uses a little daily compute quota (seconds of serverless time per run). The
  backfill and firehose replays still run locally, because they're bounded, one-off and
  download-heavy.
- **Interview angle:** "The scheduler lives on the platform that's always on. The code doesn't
  know where it runs, because config comes from env vars and the wrapper adapts the platform's
  secret store."

## D009: `radar.dockerhub.snapshots.v1`: 1 partition, unlimited retention, delete policy, keyed by image
*2026-10-02*

- **Context:** About 13 messages a day. Bronze won't exist for days, and Confluent's default
  retention (7 days) would delete snapshots before bronze reads them. Kafka is our durable
  history until then.
- **Decision:** 1 partition, `retention.ms = -1` (unlimited), `cleanup.policy = delete`. The
  message key is the image name.
- **Alternatives:** **Compaction** (`cleanup.policy = compact`) looks natural for "latest value
  per key", but it would keep only the newest snapshot per image and destroy exactly the
  history we need. More partitions would add parallelism we don't need at 13 messages a day.
- **Trade-off:** Storage grows forever, by roughly a few KB a day, which is negligible. Adding
  partitions later would remap keys to partitions and break per-key ordering, so the
  partition count is fixed at creation.
- **Interview angle:** "Compaction is a table, retention is a log. I needed a log, because the
  value of a snapshot is in its history."

## D010: Entity list v1: 25 entities; Ray Serve excluded; controls and attention-only entities labelled
*2026-10-02*

- **Context:** Handles were verified against the GitHub, pypistats and Docker Hub APIs on
  2026-10-02. Coverage is uneven: many projects ship images on GHCR, NVIDIA NGC or a vendor
  registry, none of which publish pull counts.
- **Decision:** 25 entities across 4 types, listed in `config/entities.yaml`.
  - 13 have Docker Hub images, 19 have PyPI packages, and 3 are attention-only (MLC LLM,
    llamafile, Higress).
  - TGI and TorchServe (archived) and GPT4All (inactive) are kept as **controls**. Their
    attention should decay, which sanity-checks the pipeline.
  - Ray Serve is excluded: its repo and image cover all of Ray, so both signals would be
    polluted.
  - Every entity carries `adoption_proxy_notes` explaining what its numbers really measure.
  - Bare common words ("triton", "bifrost") are deliberately not aliases.
  - `producers/registry.py` rejects any alias or handle claimed by two entities, which keeps
    exact-match resolution unambiguous.
- **Alternatives:** Only entities with full coverage. Rejected because the coverage gap *is* a
  finding, and the attention-only entities still feed attention marts.
- **Trade-off:** Adoption comparisons are only valid where proxies exist and mean something. The
  marts must carry the per-entity caveat. **Follow-up for the GH Archive producer:** two repos
  were renamed (llamafile, Higress), and GH Archive records the name *at event time*. Matching
  must use the stable GitHub repo id, not the name.
- **Interview angle:** "I measured coverage before trusting the metric. Half the projects have
  no usable Docker signal, and the registry says so per entity."

## D011: Dates dropped; Bronze is built next, on the Docker Hub topic
*2026-10-21. Supersedes D007's dated timeline; the vertical-slice principle stays.*

- **Context:** The Oct 7 deadline has passed, and the goal is now depth of understanding rather
  than a date. The spec's order built the GH Archive producer before Bronze.
- **Decision:** No dates. Build order: (0) run the Docker poller live and schedule it,
  (1) Bronze on `radar.dockerhub.snapshots.v1`, (2) GH Archive replay producer feeding the same
  Bronze job, (3) PyPI producer, (4) Silver, (5) Gold, (6) end-to-end job + README,
  (7) HN, SCD2, Mongo + FastAPI.
- **Alternatives:** Keep the spec's order (GH Archive first). Rejected because 90 days of GitHub
  events is too much to inspect by eye while learning checkpoints and crash recovery.
- **Trade-off:** Bronze is first tested on a tiny, slow topic, so throughput behaviour only shows
  up in step 2. That's acceptable, because correctness is what needs to be learned first.
- **Interview angle:** "I proved the streaming mechanics on a topic small enough to verify every
  offset by hand, then pointed the same job at a high-volume topic."

## D012: Bronze is raw only: Kafka bytes plus metadata, never decoded
*2026-10-25. Decided by Manav.*

- **Context:** Bronze's invariant is "raw payload plus Kafka metadata". The open question was
  whether to also store a decoded copy of the Avro payload.
- **Decision:** Every bronze table has the same columns: `kafka_topic`, `kafka_partition`,
  `kafka_offset`, `kafka_timestamp`, `kafka_key`, `value_raw` (exact bytes, Confluent header
  included), `schema_id` (parsed from bytes 1–4, null if unframed), `ingest_ts`, and
  `bronze_batch_id` (the micro-batch, equal to the Delta `txnVersion`). Decoding with Schema
  Registry moves to silver.
- **Alternatives:** Decoded only, rejected: no re-decode path, and a single undecodable message
  would stop the stream for good (a poison pill). Raw plus decoded, rejected because it couples
  bronze to Schema Registry and duplicates storage, for convenience only.
- **Trade-off:** Bronze isn't human-readable without `from_avro`, and the poison-pill decision
  moves to silver's design. In exchange, bronze can never be blocked by a decode failure, one
  DDL serves every topic, and bronze doesn't talk to Schema Registry at all. `bronze_batch_id`
  lets a bad deploy be undone surgically (delete batches 120–135, replay) and joins rows to
  `stream_progress`.
- **Interview angle:** "Bronze is a byte-for-byte copy of the topic, so nothing downstream can
  break ingestion, and I can always re-decode."

## D013: `txnAppId` is derived from the checkpoint's query id
*2026-10-25. Resolves the gotcha recorded in D002. Decided by Manav.*

- **Context:** Delta skips a write whose `txnVersion` is ≤ the last version recorded for its
  `txnAppId`. Batch ids restart at 0 when a checkpoint is deleted or replaced. With a fixed
  `txnAppId`, every batch after a reset would be skipped as "already committed", new data
  included, and the job would still report success.
- **Decision:** `txnAppId = "<table>:<query_id>"`, where `query_id` comes from
  `<checkpoint>/metadata`. Spark writes that file when a checkpoint is created and reuses it on
  every restart. The `foreachBatch` function reads it on each batch. It never falls back to a
  fixed id.
- **Alternatives:** A fixed per-table id (the D002 design) plus a runbook warning. Rejected
  because a warning doesn't prevent silent data loss.
- **Trade-off:** After a checkpoint reset, bronze re-ingests everything from the earliest offset,
  which creates duplicates. Silver's dedup on `source_event_id` absorbs them, or the table can be
  truncated first.
- **Interview angle:** "When the checkpoint and the sink disagree, I fail toward visible
  duplicates, never toward invisible gaps."

## D014: One bronze notebook, run once per topic, each with its own checkpoint
*2026-10-25*

- **Context:** Four topics, each needing one bronze table (an invariant).
- **Decision:** `databricks/bronze/ingest_topic` takes `topic` as a parameter. The table is
  `radar.bronze.<source>_<type>_v<n>` and the checkpoint is
  `/Volumes/radar/bronze/checkpoints/<table>`.
  - `startingOffsets=earliest` applies only on first run; after that the checkpoint decides.
  - `failOnDataLoss=true`, so retention-deleted, unread offsets fail loudly.
  - `maxOffsetsPerTrigger=10000` bounds each micro-batch.
  - Trigger `AvailableNow`.
  - Each run's `recentProgress` is appended to `radar.bronze.stream_progress`.
- **Alternatives:** One query subscribed to every `radar.*` topic, splitting into tables inside
  `foreachBatch`. Rejected because one shared checkpoint couples the topics: a problem in one
  stalls all of them, and they can't be reset independently.
- **Trade-off:** One job task per topic. With four topics, that's fine.
- **Interview angle:** "One topic, one table, one checkpoint: failures and resets stay
  isolated."

## D015: Signals come from the GitHub API, not GH Archive; GH Archive was audited and retired
*2026-10-30. Decided by Manav. Supersedes the GH Archive rows of SPEC.md's sources, D004's
GH Archive id, and D006's hourly-file backfill. D006's event-time ordering still holds.*

- **Context:** Before building the GH Archive producer, I audited the source. I compared it with
  OpenDigger, an independent collector that has published files in GH Archive's format since
  2026-09-06, and checked file sizes for every hour from May to October 2026. I also counted
  events at 15:00 UTC on every other day, plus spot checks back to 2025. All sampled 2026-10-30.
  - **Coverage collapsed in stages.** 15:00 UTC on 2025-04-15 had 268k events and 9.9k stars. By
    2026-10-28 that hour had 3k events, 225 stars and no pushes. OpenDigger's file for the same
    hour has 692k events and 22.9k stars. Since 2026-09-06, GH Archive has held 0.9–37% of
    OpenDigger's bytes per day (median about 5%). vLLM gains about 100 stars a day, and GH
    Archive recorded about 1.
  - **Volume hid it.** From May to August 2026, daily file sizes looked normal (500–700 MB),
    but 85–97% of the events were pushes. Stars and PRs were at 1–5%. A volume health check
    would have called those months healthy.
  - **Some losses are upstream, at GitHub.** Tag `CreateEvent`s are absent from both archives
    since October 2025. In the same month, push, create and delete events moved to a separate
    id range (about 25 billion, against about 18 billion for everything else).
  - **Even the complete-looking mirror has caveats.** It's run by one volunteer and had a
    bandwidth crisis on Oct 19–24. It's about 10 GB a day, and its history starts on
    2026-09-06. Its files are grouped by when an event was observed, not when it happened.
    Pushes arrive with a p99 lateness of 32.5 h; stars, forks and releases arrive in under 1 h.
  - **The per-repo events API can't be ground truth.** vLLM's last 300 events span 27 days.
  - Public reports agree: igrigorik/gharchive.org issues #310, #320 and #323.
- **What I considered first:** keep GH Archive and flag "recording errors", leaving flagged
  hours out of the gold rolling windows. That fails here for three reasons:
  1. Degradation is the normal state, not the exception. No hour sampled since about March 2026
     had more than a few percent of the mirror's stars, so every window would be empty.
  2. The loss is per event type. A volume-based flag misses it, as May–August 2026 shows.
  3. You can't scale it back up. At 1% capture, 100 real stars show up as about 1, and
     1 × 100 = 100 ± 100, because counting noise swamps the signal.

  The principle survives: a collection gap is **global** (every repo dips at once), while a real
  dip is **local**. Completeness has to be measured against a reference the collector doesn't
  control: a second collector, the platform's own counters, or the sequence of event ids.
- **Decision (Direction 1):**
  - Attention and activity signals come from the **GitHub GraphQL API** with a read-only token:
    stars, forks, releases, opened and merged PRs, and opened issues, each timestamped by
    GitHub. Topic `radar.github.events.v1`.
  - A **daily repo snapshot** (star, fork, watcher and open issue/PR totals), topic
    `radar.github.snapshots.v1`. Gold reconciles counted star events against the change in
    GitHub's star counter between snapshots. That's the completeness check against an
    independent reference, for free.
  - **Firehose load test, parked:** 1–3 hours of OpenDigger (about 700k events an hour),
    downloaded once as a fixed test input. Own topic, own bronze table, short retention. It
    never feeds silver: only `stream_progress` and the README's throughput table read it.
    Taking a one-time download means the volunteer risk doesn't matter.
  - The official GH Archive host is no longer used.
- **Alternatives:**
  - **Direction 2:** OpenDigger as the signal source, with per-hour × per-event-type health flags
    plus snapshot reconciliation. More depth (real late data, completeness classification), but
    it means 10 GB a day, a single-volunteer dependency on the critical path, and history only
    from September. It's moved to phase2.md.
  - **GitHub REST:** its stargazer listing stops at 40k, and vLLM and Ollama are past that.
    GraphQL lists newest first.
- **Trade-off:** We lose the "real firehose" as the signal source. The API is polled per repo, so
  its *load* is tiny, and the load test covers scale instead. Stars that were later removed
  disappear from the API, which reconciliation makes visible. A token becomes a required
  secret.
- **Interview angle:** "I audited my source before trusting it, found it captured about 1% of
  stars, moved signals to an exact source, kept the archive only for load testing, and
  reconcile my counts against the platform's own counter every day."

## D016: GitHub producer: stateless "yesterday plus overlap" window, two topics, GitHub-id keys
*2026-10-30. Window rule decided by Manav (Q7); topic separation agreed (Q8).*

- **Context:** The producer needs to know which events to fetch on each run, and each fact needs
  an id that's identical every time it's re-fetched (D004).
- **Decision:**
  - **Window:** `--days` whole UTC days ending at `--date` (default yesterday), plus
    `--overlap-hours` (default 6) before them. It's a pure function of the arguments, so there's
    no cursor or state file. A crash is fixed by rerunning, a missed day by `--date`, and the
    backfill is `--days 90`. **Rule: the overlap must stay below silver's watermark delay**,
    otherwise re-fetched events that are genuinely new land behind the watermark and are
    silently dropped.
  - **Paging:** each list (stargazers, forks, releases, PRs, issues) is paged newest first and
    stops at the first page older than the window. PRs are ordered by `updatedAt`, so an old PR
    merged inside the window is still seen.
  - **Order:** all events for a run are sorted by `(event_ts, source_event_id)` before they're
    produced, so the backfill is in event-time order (D006).
  - **`source_event_id`:** `{event_type}:{repo_id}:{github_object_id}`, or for stars
    `star:{repo_id}:{user_id}:{starred_at}` (an unstar and re-star is a new fact). The snapshot
    uses `{repo}:{snapshot_date}`, the same as Docker Hub. `repo_id` is stable across renames,
    which settles D010's rename follow-up.
  - **Topics:** both have 1 partition, unlimited retention and the delete policy, keyed by
    `repo` (the D009 reasoning). The volume is a few thousand events a day, and one partition
    keeps the global event-time order the producer creates. Snapshots can't be re-fetched, so
    Kafka is their history until bronze reads them.
  - **Placement:** the daily run goes in the scheduled job (`databricks/jobs/poll_github`,
    D008). The 90-day backfill runs locally, once, **before** the first daily run feeds silver,
    because otherwise it arrives behind the watermark (D003).
- **Alternatives:**
  - **A high-water-mark cursor** (store the last time produced). Rejected: if you save it after
    producing, a crash in between gives duplicates; if you save it before, a crash loses data.
    Since dedup is needed either way, the cursor adds state without adding safety.
  - **One topic for events and snapshots:** rejected because they're different shapes going
    down two different silver paths (D005), just as Docker snapshots have their own topic.
  - **An Avro enum for `event_type`:** rejected, because adding a symbol later breaks readers
    that have the old schema. It's a string with documented values.
- **Trade-off:** Every daily run re-fetches 6 hours that were already produced, so bronze holds
  those duplicates (expected, and absorbed in silver). One partition caps consumer parallelism
  at 1, which doesn't matter at this volume.
- **Interview angle:** "The producer is stateless and at-least-once. The consumer is idempotent,
  so a cursor would have added state without adding any safety."

## D017: Producers apply backpressure when librdkafka's local queue is full
*2026-10-31. Found when the first 90-day GitHub backfill crashed.*

- **Context:** `produce()` only puts a message in librdkafka's local queue (100k messages by
  default); a background thread sends it. The backfill queued about 109k events in under a
  second, far faster than one partition could drain from a laptop to us-east-1. At message
  100,001, `produce()` raised `BufferError: Queue full`. The exception skipped `flush()`, and the
  client dropped all 100k queued messages on exit, so the events topic got nothing. The 25
  snapshots had already been delivered.
- **Decision:** `produce_records` catches `BufferError`, calls `poll(1)` to let deliveries free
  space, and retries the same message. It logs, per topic, how many messages were delivered, the
  time taken, messages per second, and how often it waited on a full queue. Per-message delivery
  logs move to DEBUG.
- **Alternatives:**
  - **Raise `queue.buffering.max.messages`.** Rejected: it absorbs bursts but only postpones the
    crash when the producer is continuously faster than the network, and the backfill grows with
    every entity.
  - **Tune `linger.ms` or the batch size.** These trade latency for throughput. Under a backlog,
    batches fill immediately, so linger has no effect. Neither tuning prevents the crash.
- **Trade-off:** If the broker is unreachable, the loop waits until queued messages time out
  (`message.timeout.ms`, 5 minutes by default) and come back as delivery errors. Recovery was
  just a rerun: the producer is stateless (D016), and silver's dedup absorbs the 25
  re-produced snapshots.
- **Interview angle:** "Produce isn't send. When the app is faster than the network, the
  buffer fills, and something has to push back. Java's producer blocks, and librdkafka
  raises, so I added the wait-and-retry myself."

## D018: Stars come only from the daily snapshot; fork events are the reconciled signal
*2026-10-31. Decided by Manav. Amends D015 (star events and star reconciliation) and D016 (the
star `source_event_id`).*

- **Context:** The first live run of the GitHub producer returned forks, PRs, issues and
  releases, but zero stars. A probe showed why: GraphQL `stargazers` returns `totalCount: 0`
  with no edges, and REST `/repos/{repo}/stargazers` returns 404, for vLLM and KServe alike.
  Since mid-2026, GitHub lists a repo's stargazers only to its admins and collaborators. The
  repo's `stargazerCount` is still public. The failure was silent: an empty list, not an error.
- **Decision:**
  - The producer no longer queries `stargazers`, so it can't silently return nothing again.
    A test asserts that the connection is absent.
  - The star signal is the **daily change in `stars`** between GitHub snapshots, computed in dbt
    like Docker Hub pull deltas. Its history starts with the first snapshot (2026-10-31).
  - D015's completeness check moves to forks: gold compares counted fork events per day with
    the daily change in the snapshot's `forks` counter.
  - Fork events (90-day history) become the event-level attention signal.
- **Alternatives:**
  - **Rebuild star history from OpenDigger WatchEvents** (back to 2026-09-06). It's the only
    public source left for star timestamps, but it means scanning about 10 GB a day. Moved to
    phase2.md.
  - **Keep the stargazers query, guarded** (warn when `totalCount` is 0 while `stargazerCount`
    is not). Rejected: it's code for a signal we know we can't get.
- **Trade-off:** Stars lose their 90-day history and per-event evidence. A daily delta is a net
  number (new stars minus unstars), so it can't be traced back to individual stargazers.
  Attention windows that need history lean on forks, PRs and issues until the snapshots
  accumulate.
- **Interview angle:** "The platform closed the endpoint and returned an empty list, not an
  error. I caught it because zero stars on vLLM was impossible. I moved stars to a counter and
  moved reconciliation to forks."

## D019: PyPI producer, and PyPI's 2026-08-24 counting change is a structural break handled in gold
*2026-10-31*

- **Context:** pypistats.org's `/overall` endpoint returns every day it holds (about 180 days,
  currently 2026-04-08 onwards) in one request per package. It rate-limits hard (429s during
  setup, runbook), and a day appears some hours after it ends. Before building, I compared all
  19 packages' histories. **Almost every package dropped on the same day, 2026-08-25:** litellm
  −87%, mlx-lm −55%, vLLM −50%, tritonclient −30%, while llama-cpp-python didn't move. A step
  that hits every package at once is a change in measurement, not adoption (the D015 principle:
  a collection change is global, a real change is local). PyPI confirms it: on 2026-08-24 it
  stopped counting installer metadata requests as downloads, and did not restate history
  ([PyPI blog](https://blog.pypi.org/posts/2026-08-31-download-counts/),
  [pypistats #113](https://github.com/psf/pypistats.org/issues/113)). How inflated the old counts
  are varies by package, with installer mix and CI usage.
- **Decision:**
  - **Producer** (`producers/sources/pypi.py`), stateless like D016: one `/overall?mirrors=false`
    request per package, kept to `--days` whole UTC days ending at `--date` (default yesterday).
    The daily run re-reads the **last 3 days**, so a day pypistats hadn't published yet is
    picked up on the next run. Records are sorted by `(download_date, package)` and paced 3 s
    apart, with 429 backoff that honours `Retry-After`.
  - `source_event_id` = `{package}:{download_date}:{category}` (D004). The category is always
    `without_mirrors` (mirror re-downloads excluded).
  - Topic `radar.pypi.downloads.v1`: 1 partition, unlimited retention, delete policy, keyed by
    `package` (the D009 and D016 reasoning). The backfill (`--days 180`) runs locally once,
    before the daily job feeds silver.
  - **The break is handled in gold, not the producer.** The producer and bronze stay raw.
    dbt holds `pypi_comparable_from = 2026-08-25` (the first full day under the new rule; the
    24th is mixed) as a documented variable. No rolling window, growth rate or
    attention-vs-adoption comparison may span it. Earlier rows stay queryable but are flagged.
- **Alternatives:**
  - **Rescale pre-break history** by each package's before/after ratio. Rejected: the inflation
    differs per package, and a one-week ratio mixes the counting change with real change in that
    week. As with D015, you can't reliably correct a measurement after the fact.
  - **BigQuery's `file_downloads` table**, which can filter to distributions only and so gives a
    consistent history. Rejected: not in the V1 stack (already in phase2.md).
  - **Fetch one day per run, no lookback.** Rejected: a run made before pypistats publishes
    yesterday would miss that day for good.
- **Trade-off:** Comparable PyPI history starts 2026-08-25 (about 67 days at the backfill),
  which is enough for 30-day windows. Silver's dedup keeps the first copy of a day. If
  pypistats ever restated a day, we'd keep the old number. Not observed: the same day fetched
  hours apart matched. The 3-day lookback must stay below silver's PyPI watermark delay.
- **Interview angle:** "Before trusting the adoption metric, I checked it for a step that hit
  every package at once. I found PyPI's counting change, confirmed it from their announcement,
  and modelled it as a structural break in gold instead of 'fixing' the history."

## D020: Silver watermarks are per source, sized from each producer's re-read window
*2026-11-09. Delays agreed by Manav.*

- **Context:** Our producers poll after the fact and send each run in event-time order, so the
  only out-of-order data is the window each producer re-reads: 6 h of overlap for GitHub events
  (D016), 2 days for PyPI's 3-day lookback (D019), and none for snapshots (one per day, dated by
  the poll). The topics confirm it run by run.
- **Decision:** One silver flow per bronze table, each with its own watermark: **GitHub events
  12 h, PyPI 3 days, GitHub and Docker Hub snapshots 1 day**. The rule: each delay must exceed
  its producer's re-read window. `github_events_daily` uses the same 12 h.
- **Alternatives:**
  - **One watermark over a union of all sources.** Spark takes the minimum across inputs, so the
    slowest source would hold back every other source's state and output.
  - **Longer delays "to be safe".** They buy nothing, because nothing arrives later than the
    re-read window. They only hold more dedup state and close days later.
- **Trade-off:** Rows behind the watermark are dropped silently. Here they can only be
  re-fetched duplicates; deliberately reloading old data is a full refresh, not a late arrival
  (D006). For GitHub, any delay under 24 h gives the same daily timing: each run's newest event
  is about midnight, so yesterday closes on the next run whatever the delay.
- **Interview angle:** "The lateness in this pipeline comes from my own producers' re-read
  windows, so I sized each watermark from those, per source, plus a margin."

## D021: Undecodable and unresolved rows go to one quarantine table; silver never blocks
*2026-11-09. Decided by Manav (one table, don't fail); reasoning amended.*

- **Context:** D012 moved the poison-pill question to silver. The spike (2026-11-09) showed
  that `from_avro` in PERMISSIVE mode doesn't return null for a bad message. It returns a struct
  whose fields are all null, for truncated bytes, an unknown schema id and unframed bytes alike.
- **Decision:**
  - Decode with `mode = PERMISSIVE`. A row failed to decode exactly when `rec.source_event_id`,
    which is required in every schema, is null.
  - One table, `radar.silver.quarantine`, with `source`, `reason` (`decode_failed` or
    `unresolved_entity`), `bronze_ref`, `payload` (base64 raw bytes or the decoded record as
    JSON) and `quarantined_at`. It isn't deduplicated.
  - The alarm is quarantine volume, checked by a dbt test in gold.
- **Alternatives:**
  - **FAILFAST, failing the pipeline.** It's loud, but one bad message stops every table
    downstream.
  - **One quarantine table per source.** It gives typed columns, but there are more tables to
    watch, and a filter on `source` gives the same view.
- **Trade-off:** Decode failures are usually systematic (a bad deploy or an unregistered schema
  breaks every message after some point), so the real risk is silence. Hence the volume alarm.
  Nothing is lost, because bronze keeps the bytes and a full refresh after the fix re-decodes
  them.
- **Interview angle:** "Don't block, but make it loud. The bytes are safe in bronze, so a bad
  message costs an alert and a replay, not an outage."

## D022: The registry is loaded into `radar.silver.entity_registry` by a job task
*2026-11-09. Decided by Manav (a physical table, loaded by a task). Amends the CLAUDE.md
invariant "resolve entities against `dim_entity`".*

- **Context:** Silver resolves each row's handle (repo, package, image) to an `entity_id` with a
  stream-static join, so the registry has to be a table. `dim_entity` is a gold (dbt) model that
  runs after silver, so silver can't join against it.
- **Decision:**
  - A job task, `databricks/jobs/load_registry`, loads `config/entities.yaml` into
    `radar.silver.entity_registry` before the pipeline runs. It writes only when the registry
    changed, so each Delta version of the table is a real registry change.
  - Silver matches exactly on the handle, ignoring case. The registry already rejects any handle
    claimed by two entities (D010).
  - Gold's `dim_entity` will be built from this table. The YAML stays the source of truth.
- **Alternatives:**
  - **A materialized view inside the pipeline that reads the YAML.** It's just as physical, but
    it ties the registry's refresh to the pipeline's.
  - **Stamping `entity_id` in the producers.** Rejected: deciding which entity a handle belongs
    to is interpretation, and interpretation stays out of the raw log. A registry change would
    then mean re-producing Kafka instead of re-running silver.
- **Trade-off:** A stream-static join reads the registry's current version for every
  micro-batch, so a registry change applies to new rows only. Old rows need a full refresh
  (D006). It also adds one job task.
- **Interview angle:** "Identity resolution is interpretation, so it sits downstream of the
  immutable log, against a versioned table loaded from config."

## D023: GitHub daily totals are a streaming aggregation, and a closed day never changes
*2026-11-09. Decided by Manav (option A).*

- **Context:** D005 keeps one streaming aggregation, daily buckets for GitHub events (and later
  HN). In append mode, a day's row is written once, when the watermark passes the end of that
  day.
- **Decision:** `github_events_daily` (entity_id, day, event_type, signal_class, event_count)
  aggregates `events` with a 12 h watermark in append mode. A local test confirmed that a day
  closes within the same `AvailableNow` run: Spark runs one extra batch without data to emit it.
  On any morning, the newest closed day is the day before yesterday.
- **Alternatives:** **Option B:** a dedup-only streaming table, plus a materialized view that
  recounts every run. It's current, but counts can change after they first appear, and "the
  watermark decides when a day is final" disappears.
- **Trade-off:** Daily totals arrive one run later than they could. An event behind the
  watermark never changes a closed day (silver drill 2).
- **Interview angle:** "The watermark is the point where I promise a number is final. After it,
  late data is dropped, not merged in."

## D024: Silver event model details: one row per metric, readable ids, signal classes
*2026-11-09. Signal classes agreed by Manav.*

- **Context:** The common event model has one `value` per row, but snapshots carry several
  counters, and `signal_evidence` has to trace every row by eye.
- **Decision:**
  - **Snapshots explode to one row per metric:** GitHub `stars_total` and `forks_total`, Docker
    Hub `pulls_total`. The value is the running total, and dbt computes daily changes. Watchers,
    open issues and Docker stars stay in bronze until something needs them.
  - **`event_id`** is `source:source_event_id` for events, and
    `source:source_event_id:event_type` for metric rows, for example
    `github:fork:599547518:12345`. `source_event_id` is kept as a column too (an addition to the
    CLAUDE.md model).
  - **`value`** is a BIGINT: 1 for an event, the running total for a snapshot metric, and the
    day's downloads for PyPI.
  - **`event_ts`** for date-only records is that day's UTC midnight.
  - **`signal_class`:** fork, stars and forks totals are attention; release, PRs and issues
    are activity; PyPI downloads and Docker pulls are adoption.
  - **`source_url`** is the GitHub object's URL for events, and the repo, package or image page
    for snapshots.
- **Alternatives:**
  - **Wide per-source silver tables.** They push the union of four shapes into dbt, which is the
    job the common model exists to do.
  - **A hashed `event_id`.** It's shorter, but you can't read it.
- **Trade-off:** Adding a metric later means a full refresh. Issues opened partly measure usage,
  and release counts are inflated by CI. Both caveats belong in the gold model docs.
- **Interview angle:** "One shape for every source, and an id you can read back to the source,
  so any gold number can be traced by hand."

## D025: Gold runs on dbt Core v1 with `dbt-databricks`; staging views, mart tables, dev and prod targets
*2026-11-25*

- **Context:** Gold is the dbt layer. When we installed it, dbt Labs had made **dbt v2** (a Rust
  rewrite shipped as one binary, under its own licence, with an Apache-licensed `dbt-oss` build)
  the default for new installs. dbt Core v1 is still supported. dbt also needs a way to log in to
  the SQL warehouse.
- **Decision:**
  - **dbt Core v1** (`dbt-core` 1.12, `dbt-databricks` 1.13), installed with pip as the `dbt`
    extra. It's the stack as written, and the Databricks job's dbt task installs it the same
    way. Code is written v2-clean (`--select`, configs under `config:`, `arguments:` for test
    inputs), so moving to v2 later is cheap.
  - **Auth reuses the Databricks CLI login.** `profiles.yml` reads a short-lived OAuth token
    from `databricks auth token`. No personal access token is created or stored.
  - **Targets:** `dev` builds into `radar.gold_dev` (the default), `prod` into `radar.gold`.
  - **Materializations:** staging models are views (1:1 with silver, no storage). Marts are
    tables rebuilt in full on every run. About 130k silver rows rebuild in seconds.
    **Switch a mart to incremental when its full rebuild becomes noticeable in the daily run**,
    not before: incremental adds merge logic and the risk of missing a late row.
  - **Freshness per producer:** `events` is declared once per producer with a `filter`, so a
    stalled source can't hide behind the others. Warn after 26 h, error after 50 h.
  - **No `dbt_utils`** (scope guard). Composite keys are tested with `unique` on a
    `concat_ws('|', ...)` expression.
- **Alternatives:**
  - **dbt v2.** It's faster and the future default, but it's a different binary and licence, so
    it's a stack change we'd decide on separately.
  - **Incremental marts from day one.** They're the right tool when rebuilds hurt. Here they'd
    be complexity with nothing to gain.
  - **A personal access token in `.env`.** Rejected: one more long-lived secret, when the CLI
    already holds a login.
- **Trade-off:** The CLI token lasts about an hour, so a long local session re-exports it.
  Freshness only checks the newest row, so it catches a source that has *stopped*, not a gap in
  the past (Nov 7, Nov 18–19). Historical gaps are a separate check.
- **Interview angle:** "Rebuild in full until the rebuild hurts. Incremental is an optimisation
  with a correctness cost, so I wrote down the condition for switching rather than paying it
  up front."

## D026: Gold's fact is long and narrow; snapshot deltas need consecutive polls; windows carry coverage
*2026-11-25. Shape, gap rule and coverage flag decided by Manav (Q1–Q3).*

- **Context:** Gold turns silver's events into daily signals per project. Signals come in three
  kinds: GitHub event counts, changes in snapshot counters (stars, Docker pulls), and PyPI's
  daily totals. Snapshot polls have been missed (Oct 22 for Docker; Nov 7, 18 and 19 for both).
  HN is coming next.
- **Decision:**
  - **`fct_entity_signal_daily`: one row per entity × day × signal**, with `value`,
    `signal_class` and `is_comparable`. A new source or signal adds rows, not columns.
    `dim_signal` lists each signal, its kind and its `comparable_from` date.
  - **Snapshot deltas need polls on consecutive days.** A delta is the change from one day's
    poll to the next day's, dated to the earlier day: polls run around 06:00 UTC, so most of
    the interval falls on that day. After a missed poll, *neither* neighbouring day gets a
    delta. Nothing is split or guessed.
  - **`entity_signal_rolling`: rolling 7/14/30-day windows over a date spine.**
    - A day without events counts as 0.
    - A missed snapshot or PyPI day stays null.
    - `avg_Nd` is the average per day with data, so a gap doesn't drag it down.
    - `days_with_data_Nd` and `low_coverage_Nd` (under 70% of days) flag windows that rest
      on too little.
    - Only comparable days enter a window, so no PyPI window spans the D019 break.
  - **One rolling table, filtered by `signal_class`,** instead of the spec's separate
    `entity_attention_daily` and `entity_adoption_daily`. It's the same narrow principle.
  - **`signal_evidence`** has one row per (signal row, silver event): every counted event, both
    snapshots behind a delta, or the PyPI row. A test checks that each count has exactly
    `value` evidence rows.
- **Alternatives:**
  - **Wide fact** (a column per signal). Easier to eyeball, but every source is a schema change.
  - **Spread a two-day change evenly.** It invents daily numbers we never observed.
  - **Date the whole change to the later day.** Rejected by Manav: it mixes two days into one.
  - **A strict "complete window" flag.** Too strict for a trend tool. One or two missing days
    shouldn't blank a 7- or 14-day window.
- **Trade-off:**
  - A missed poll costs two days of deltas, not one.
  - A 7-day star sum across a gap undercounts. Averages and the coverage flag make that visible,
    not hidden.
  - A missed *producer* run would look like a real zero in event counts. The `no_missing_event_days`
    test warns on any day with zero GitHub events across all projects.
- **Interview angle:** "Absence means different things per signal: no forks is a real zero, a
  missed poll is unknown. I modelled that difference instead of filling it in."

## D027: Attention vs adoption is a labelled side-by-side comparison, never a score
*2026-11-25. Decided by Manav (Q4): 14 vs 14 days, numbers plus a label.*

- **Context:** The project asks whether attention turns into adoption. A single "hype score"
  is the obvious product shape, and the spec already rules it out.
- **Decision:**
  - `entity_attention_vs_adoption` has one row per entity × day × adoption proxy (PyPI
    downloads, Docker pulls).
  - **Attention is forks for now.** They have 90 days of history; stars only start on Oct 30.
  - **Growth** = the average per day with data over the last 14 days vs the 14 days before,
    minus 1. It's computed by joining each row to the row 14 days earlier.
  - **Labels:**
    - `both_rising` and `both_falling`
    - `attention_without_adoption` and `adoption_without_attention`
    - `no_clear_divergence`
    - `insufficient_data`, with `insufficient_reason` (`low_coverage`, `low_attention_volume`,
      `low_adoption_volume`)
  - **Thresholds** are dbt vars, documented in the model's YAML: rising > +20%, falling < −20%,
    flat at most +5%.
  - **Volume floor:** at least 10 forks in the prior 14 days, and at least 50 a day for the
    adoption proxy. That stops 2 → 4 forks from reading as +100%.
- **Alternatives:**
  - **A weighted score.** The weights are opinions nobody can check, the proxies mean different
    things per project (client SDK vs server), and one number hides which signal moved.
  - **A raw ratio** such as forks per download. The units differ, and the scale varies about
    1000× across projects.
- **Trade-off:** Growth is a percentage, so it ignores size: a small project and vLLM get the
  same labels. That's on purpose; the averages are published next to it. The label is only as
  good as the proxy, so `adoption_proxy_notes` travels with every row.
- **Interview angle:** "I published the comparison, the rule and the caveat, not a score. A
  reader can check every label against two numbers."

## D028: Fork reconciliation warns only when events fall short of the counter
*2026-11-25. Amends D018's reconciliation.*

- **Context:** `fork_reconciliation` compares fork events we counted with the change in
  GitHub's fork counter over 7 days. On the first build, events exceeded the counter's growth
  for **every** project over Oct 30 – Nov 23: sglang +9%, vLLM +26%, litellm +34%, ollama +107%.
  The likely reason is deleted forks: the counter is net, while each event is a fork that
  existed when we fetched it, within a day of its creation. This hasn't been verified against
  GitHub directly.
- **Decision:** The warn-only test fires when the gap is **below −10%** (we counted fewer events
  than the counter grew), with at least 20 forks and 5 comparable days. That's the direction
  missing events would show. Surplus events aren't flagged.
- **Alternatives:**
  - **A two-sided ±10% test** (the first version). It would warn for most projects every day
    and teach us to ignore it.
  - **A tolerance per project, learned from history.** More precise, but more machinery than a
    warn-only check needs.
- **Trade-off:** A bug that *duplicated* fork events wouldn't trip this check. The `unique`
  tests on `event_id` cover that instead.
- **Interview angle:** "A reconciliation check should point in the direction of the failure
  it's looking for. The counter is net of deletions, so only a shortfall means missing data."

## D029: Gold is served from MongoDB, synced daily, one document per entity, replaced whole
*2026-11-28. Decided by Manav (keep MongoDB + FastAPI; evidence deferred, option a).*

- **Context:** The website needs an API, and the API needs data. The obvious shortcut is to query
  the gold tables in Unity Catalog directly. On Free Edition that would put website traffic on
  the same SQL warehouse and daily compute quota as the pipeline: a busy day could shut compute
  down and stop the 06:00 run. The warehouse also stops when idle, so the first visitor would
  wait for a cold start, and the public API would need a Databricks token.
- **Decision:**
  - A job task, `sync_mongo`, runs after `gold` (only if it succeeded). It builds one
    document per entity from five marts (`serving/documents.py`, pure Python, unit-tested) and
    writes them to Atlas, database `radar`, collection `entities`, `_id = entity_id`.
  - A document holds the registry entry, the latest comparisons, 30 days of label history, and
    per signal: metadata, latest 7/14/30-day windows, days without data, and the full daily
    series. It also holds the latest fork reconciliation. Dates are ISO strings.
  - **Replace whole, by `_id`, with upsert,** then delete documents for entities no longer in
    the registry. Mongo mirrors gold: a rerun gives the same documents, and a field gold stops
    producing disappears.
  - **Guard:** nothing is written unless gold yields exactly one document per entity in
    `radar.silver.entity_registry`. An empty or half-built gold can't wipe the API's data.
  - **Gated on tests:** a failed dbt test fails `gold`, so the sync doesn't run and yesterday's
    documents stay online.
  - **Evidence is not synced yet.** It's 155k rows growing by about 2k a day. When the website
    needs drill-down, an `evidence` collection keyed by `signal_key` is added alongside.
- **Alternatives:**
  - **Query Unity Catalog from the API.** Rejected for the reasons above.
  - **Static JSON files on the website's host.** The fewest moving parts, and enough for 25
    entities, but every view the site wants (sort, filter, compare, drill-down) would have to be
    pre-computed into files.
  - **Partial updates with `$set`.** Smaller writes, but fields that gold drops would linger.
  - **Write a new collection and rename it over the old one,** so readers never see a mix of
    old and new documents. The mix lasts under a second once a day and every document carries
    its `as_of`, so it isn't worth the extra step.
- **Trade-off:** A second store to keep in sync and a second set of credentials. Documents are
  24–36 KB each (785 KB for all 25 on the first sync), so the free tier's 512 MB isn't a concern until evidence arrives. Atlas
  pauses an idle free cluster (it happened before this sync existed); a daily sync connects
  every day, which should keep it active.
- **Interview angle:** "I didn't serve from the warehouse, because reads would share compute
  with the pipeline. Gold is pushed once a day to a document store shaped like the API response,
  replaced whole and only after the tests pass. At 25 entities a JSON file would do; the pattern
  is what scales."

## D030: The API is read-only FastAPI over MongoDB: a summary list, the full document, and health
*2026-11-28. Plan approved by Manav, including `httpx` as a test-only dependency.*

- **Context:** The website needs a leaderboard and a project page, read from the documents the
  daily sync writes (D029). A full document is 24–36 KB, so all 25 come to 785 KB.
- **Decision:**
  - `GET /entities` returns one **summary row** per project (about 10 KB for all 25): the latest
    labels and growth per adoption proxy, fork growth, and 14-day fork and star averages. It
    uses a MongoDB projection, so only those fields cross the network. `sort` and `type` accept
    only listed values (`type` comes from the registry's types); anything else is a 422.
    Sorting happens in Python, and rows without a value for the sort key always come last.
  - `GET /entity/{id}` returns the document as stored, without Mongo's `_id`; 404 if unknown.
  - `GET /health` returns 200 with the newest `as_of` and `synced_at`, or 503 when the store is
    empty or down. Any MongoDB error becomes a clean 503 with a fixed message.
  - **Credentials:** a separate Atlas user with `read@radar` only, in `MONGODB_READ_URI`. The
    read-write URI lives only in the Databricks secret scope; nothing local can write.
  - **One client per server**, opened at startup (FastAPI's lifespan) and pooled. Endpoints are
    plain `def`, so FastAPI runs the blocking PyMongo calls in its thread pool.
  - `Cache-Control: public, max-age=300` on data endpoints (the data changes daily), `no-store`
    on health. CORS allows only origins listed in `API_CORS_ORIGINS`, GET only.
  - Hosting is decided with the website. The code reads only env vars.
- **Alternatives:**
  - **Full documents from `/entities`.** Less code, but every visitor downloads ~800 KB to draw
    one table.
  - **Sorting in a MongoDB aggregation pipeline.** It's the right tool at 25,000 documents; at
    25 it's more code for no gain.
  - **`async def` with PyMongo's async client.** It handles more concurrent requests per process,
    which this traffic doesn't need.
- **Trade-off:** The summary's fields are a second shape to keep in step with the document.
  There's no rate limiting in the app; that belongs to the host or a CDN in front of it.
- **Interview angle:** "The public API holds credentials that can only read, returns a small
  projection for list views, and turns a store outage into a clean 503 rather than a stack trace."

## D031: The website is rendered by the API's own FastAPI app and hosted on Vercel's free plan
*2026-11-30. Look and copy decided by Manav (2026-11-29 to 30); stack and hosting approved by him.
Amends SPEC's "no frontend beyond the API".*

- **Context:** The project needs a public URL for the resume. SPEC ruled out any frontend
  beyond the API. Manav decides the look and the words; the engineering choices are recorded
  here. Traffic will be small (links from a resume), but a cold or slow first visit would be
  the first impression.
- **Decision:**
  - **Pages:** a start screen (headline, four type tiles), one list per type, one page per
    project, and a questions section. The headline is "Attention vs adoption in open-source AI
    inference": the scope words match the coverage (every project is open source, and every
    one runs or routes models).
  - **Same app as the API.** `serving/web/` adds the pages to the D030 FastAPI app;
    `serving/web/app.py` is the deployed entrypoint and `serving/api/main.py` still runs alone.
    Jinja2 templates put every number in the HTML. Sparklines and activity bars are SVG drawn
    in Python and unit-tested. `static/site.js` adds the wave, the start-to-list transition,
    live filtering and sorting, and the project chart. With JavaScript off, every link and
    number still works.
  - **Hosting: Vercel's Hobby plan, $0.** Pages send `public, max-age=300, s-maxage=3600,
    stale-while-revalidate=86400, stale-if-error=604800`: the edge serves a page for an hour,
    refreshes it in the background, and keeps the last good copy for a week if Atlas is down.
    Error pages are `no-store`, so a 503 never replaces a good page. The domain is bought at a
    separate registrar, so it isn't tied to the host.
  - **Python and dependencies:** Vercel runs Python 3.12 or newer, so `requires-python` goes
    from `>=3.11,<3.12` to `>=3.11` (the cap had no recorded reason; local tooling stays on
    3.11). FastAPI and Jinja2 move into `[project] dependencies`, because Vercel installs those
    and not extras. `[tool.vercel] entrypoint = "serving.web.app:app"`.
  - **Look:** white only. Orange is attention and indigo is adoption on every page (checked
    for colour-blind separation). A serif start screen, a mixed list (grotesk text, serif
    numbers), a grotesk project page. Four OFL fonts, self-hosted. A half-wave of dashes on
    the start screen speeds up near the cursor and gives a few pixels only while it moves.
  - **Copy rules** are a test (`tests/test_web.py`): banned words, no em dashes.
  - **Badges** show coverage (PyPI only, Docker only, attention only) until registry tags land
    (D032).
- **Alternatives:**
  - **A separate frontend (Next.js or Astro) calling the API.** Two deployments, a Node
    toolchain in a Python repo, and the API's cold start in front of every first visit.
  - **A separate repo for the site.** It splits the end-to-end story and puts the API's
    response shape in two places.
  - **Other hosts:** Cloud Run (needs a card, slow first request after idle, no cache in front
    unless added), Fly.io (about $2.19 a month, always on), Render's free tier (sleeps after
    15 minutes, so a 30–50 s first visit), Railway ($5 a month).
- **Trade-off:** The Hobby plan is for non-commercial use and can't buy extra usage: a limit
  that's hit pauses the feature. If the VC idea becomes a product, move to Vercel Pro ($20 a
  month) or Fly; the code doesn't change. The start page is about 146 KB of HTML, mostly
  sparklines, compressed in transit. The project chart needs JavaScript. Tests run on 3.11
  while the site runs on 3.12.
- **Interview angle:** "The site is the API's own app rendering HTML, cached at the edge for an
  hour and served stale for a week if the database is down. One deployment, $0, and a traffic
  spike never reaches the database."

## D033: A duplicate `event_id` in silver warns; it doesn't fail gold
*2026-12-17. Decided by Manav. Amends D003's "gold `unique` tests act as a backstop".*

- **Context:** Gold failed on Dec 16 and 17 because `unique_stg_events_event_id` found one id
  twice: `github:release:615869301:445949675`, LocalAI's rolling `dev-master` release. LocalAI
  re-publishes that one release, so GitHub gave the same release id a new `publishedAt` (Nov 15,
  then Dec 15). Silver's dedup remembers ids only within its 12 h watermark, so a copy a month
  later passes as new. Because the sync runs only after gold succeeds, the site stayed on Dec 14
  data for two days. It's 1 duplicate in 2,759 release rows.
- **Decision:** the `unique` test on `stg_events.event_id` runs with `severity: warn`. The
  duplicate stays in silver and counts as a second release on Dec 15. `not_null` and every
  mart's key tests still fail the build.
- **Alternatives:**
  - **Put `published_at` in the release id** and full-refresh silver. It's exact, but it
    changes an id used across the pipeline to fix a count that's off by one.
  - **Delete the row from silver by hand.** The next re-publish breaks the job again.
- **Trade-off:** a real duplication bug in silver now shows up as a warning in the job log,
  not a red run. The mart keys, `evidence_matches_signal` and fork reconciliation still catch
  duplicates that would change a signal. Release counts already carry CI noise (D024), and
  rolling releases add a little more.
- **Interview angle:** "A check should fail the pipeline only when the error is bigger than the
  noise it protects against. An off-by-one release count isn't, so that check warns, and the
  site stays fresh."
