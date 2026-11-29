# Full-system Rails comparison lab

First smoke comparison, not a final performance ranking. Same database-free OrdersChannel and connection credentials, 100 or 1,000 Alice sockets plus an isolated Bob socket, subscribe to two authorized streams, one real Ruby read action per socket, warmup broadcast, 6-second idle hold, 20 sequential closed-loop broadcasts of 256 bytes of text plus metadata. All deliveries must arrive exactly once, no cross-user delivery or disconnect during the measured interval. A persistent Ruby process publishes using the standard ActionCable.server.broadcast API.

Variants: native Rails/Puma + Redis adapter; AnyCable OSS 1.6 + real Ruby RPC + Redis; Onecable release + the same RPC fixture + Redis. Native mode does not load AnyCable gems; fixture event logging disabled for all. Same Linux runner, sequential variants, shared server CPU affinity (up to two CPUs), separate client cores when available. If only two cores are available, generator contention is explicitly reported. No aggregate RAM cap or strict CPU quota; report process RSS and CPU separately, sum RSS includes shared pages, publisher RSS and CPU separately. Not comparable to earlier standalone lab. Sample /proc every 250ms; no proportional set size/cgroup attribution yet. Container images tagged (digest logged); no universal max-capacity claims. Single trial per condition, later rotate order and repeat three times. Node native WebSocket with fixture cookie/Origin, no browser.

Run via CI rails-comparative-benchmark. Results JSON and logs in benchmark-results/rails. Do not publish numbers for failed trials. After smoke validation move heavy repeats and 10k scenarios to manual benchmark workflow.

## Measurement revision 2

The Node workload reports the persistent Ruby publisher's actual process ID; /proc sampling now includes it. Server-only totals exclude the publisher, full totals include it. The publish start/end markers use stdin acknowledgements so the runner cannot publish before the initial CPU snapshot, or terminate before the final snapshot. CPU snapshots are sequential, tick-resolution approximations; RSS is not PSS. Initial 100-connection smoke must pass before 1,000-connection repeats; three repeats rotate the order to reduce order bias. Keep results from revision 1 separate. Failed trial log tails are printed to CI for diagnosis. No browser tests.

## Revision 1 smoke evidence and follow-up

Run #41, job 140843210491: native Rails succeeded at 101 and 1001 connections, delivering 2,000 and 20,000 expected broadcasts. Both RPC variants failed during the first connection batch at both sizes; no valid comparative measurements.

| Native only | 101 connections | 1001 connections |
|---|---:|---:|
| Server RSS (bytes) | 102567936 | 141692928 |
| Publisher RSS (KiB) | 69024 | 70232 |
| Connection/subscription setup (ms) | 332.926 | 1364.968 |
| Broadcast p99 (ms) | 6.289 | 32.913 |
| Observed deliveries/s | 17401.046 | 30090.262 |

These are one-shot revision 1 observations, not comparable with later revisions. Artifact 15245830056 contains the raw logs. AnyCable's configured allowed_origins incorrectly included a URL scheme; the documented option expects hostnames (https://docs.anycable.io/anycable-go/configuration). Corrected to localhost. Onecable emitted server_restart during authentication/subscription, but the exact failure is not established. Restore the verified RPC fixture broadcaster setting (HTTP, no channel action publishes in this workload), keep Redis in the separate publisher, set identical Ruby RPC pool/queue settings for both RPC engines, log only transport status codes, and test a single connection before batches of eight in all engines. This is a diagnostic change, not a demonstrated engine fix.

## Verified revision 3

Run #43 passed all 12 trials. See [real Rails comparison report](2026-11-28-real-rails-comparison.md) and raw results. Do not pool with prior revisions.

## 10k authenticated workload

The dedicated [Rails 10k workflow](../../.github/workflows/rails-10k.yml) runs three rotated trials per engine with 10,000 Alice subscribers plus one isolated Bob connection, 20 measured broadcasts, 6s hold and identical batch-of-eight admission/actions. It uses the exact Redis and AnyCable image digests from run #43. The host and Docker nofile limits are checked/raised for 10k sockets; progress markers expose admission and action phases. Same fixture, release executable, CPU affinity and publisher measurement as revision 3. Expected total: 1.8 million measured broadcast deliveries, excluding warmups. The 1k repeated test is now gated by workflow_dispatch or rails-benchmark-full label; ordinary PR CI retains 100-subscriber smoke. Dedicated 10k CI triggers for PR changes to the workflow or workload harness and is manually runnable once present on the default branch. The PR trigger permits inspection through the GitHub connector, which lists only PR-triggered commit runs. A prior push-triggered run may exist but was not visible through that connector. Runner hardware and sampled RSS still limit comparability; do not infer max throughput or production capacity. No 10k results yet.

## Verified 10k run

Dedicated workflow #2 (46103442181) passed all nine trials. See [10k real Rails report](2026-11-28-real-rails-10k.md) and raw JSON. 1k and 10k runners are distinct; do not claim controlled scaling across runners.

## 25k capacity milestone

The dedicated [Rails 25k workflow](../../.github/workflows/rails-25k.yml) retains the verified 10k harness unchanged, uses 25,000 Alice subscribers plus one isolated Bob, 20 broadcasts, three rotated trials per engine, same exact image digests, and two server/two client CPUs on the hosted runner when available. Expected measured deliveries: 4,500,000. The Linux runner's ephemeral port range is expanded to 10240-60999 and checked for at least 50,002 nonreserved slots, enough for two cohorts before TIME_WAIT reuse, and a hard descriptor limit of at least 51,024. This reduces but does not eliminate client-side exhaustion: existing sockets, TIME_WAIT and runner resource limits remain possible confounders. No changes to kernel settings on production systems. Actual results pending. 50k/100k should use independent client source addresses/shards and a coordinated publisher instead of assuming a single localhost TCP tuple can accommodate 100k sockets. The previous 10k workflow now runs only on manual dispatch or the rails-benchmark-10k PR label, because PR paths compare against the base branch and would otherwise retrigger on unrelated commits.

## Verified 25k run

Dedicated workflow #1 (46150202206) passed all nine trials. See [25k real Rails report](2026-11-28-real-rails-25k.md) and raw JSON. Native, AnyCable OSS and Onecable all delivered 500,000 measured messages per trial with no loss or duplicates. The next scale requires independent source addresses or equivalent socket sharding.

The verified 25k workflow is now gated by manual dispatch or the rails-benchmark-25k PR label to avoid repeated expensive runs while the PR remains open.

## Sharded capacity harness (experimental)

The new [sharded workflow](../../.github/workflows/rails-sharded.yml) runs three 1k smoke trials (two 500-client shards), then one trial per engine at 50k, with a manual 100k option. Each shard owns an independent Node process, 127.0.0.x source address and one isolated Bob sentinel; the fixture still listens only on 127.0.0.1. Source addresses are checked on WebSocket upgrade. A pinned ws 8.18.3 client is installed only in the ephemeral benchmark runner, not the product or conformance suite. Ruby publisher remains shared. Admission and actions are sequential across shards with batches of eight; all sockets stay open through publication. Each broadcast waits for all shard receipts and the real Ruby publisher acknowledgement. Sequence, duplicate, owner, action and count checks are strict; a Bob-only final barrier and 500ms drain provide an additional isolation check. Cross-process receipt latency uses the same Linux monotonic clock and timestamp in the payload; raw Float64Arrays are merged for exact pooled percentiles outside the measurement interval. The measured publish interval includes shard coordination, so compare variants within this harness, not directly to single-process throughput. The high-capacity job raises the inherited nofile limit on the ephemeral runner only. 50k expects 50,010 connections and 1m measured deliveries per trial; 100k expects 100,020 and 2m respectively. The existing 1k/10k/25k reports remain unchanged. No results from this new harness yet.

## Verified sharded 50k run

Sharded workflow #2 (46197762752) passed all six trials. See [50k report](2026-11-29-real-rails-50k.md) and raw JSON. The sharded harness is now verified at 1k and 50k, with one trial per engine at each size. Do not pool throughput with the single-process harness.

## 100k capacity milestone

After verified 50k results, the sharded workflow defaults to 100k on the PR and manual dispatch; 50k remains selectable manually. Same sharded-v1 workload, exact image digests, two server/two client CPU affinities, 20 shards of 5,000 Alice subscribers plus one Bob sentinel each (100,020 sockets), 20 measured broadcasts, 2,000,000 expected deliveries per engine. The workflow timeout is raised to 90 minutes for the larger capacity probe. Three 1k smoke trials precede one 100k trial per engine. Results are pending; runner memory, generator overhead and socket limits remain potential constraints. An existing 50k repeat may finish first because the workflow concurrency group does not cancel active runs.

## Verified 100k results (partial overall workflow failure)

Sharded workflow #4 (46210226236) passed both RPC engines at 100,020 connections, with 2 million measured deliveries each. Native timed out during admission of its twentieth shard, so the job failed overall. See [100k report](2026-11-29-real-rails-100k.md) and raw evidence. Do not infer a native capacity ceiling or report a native 100k throughput. Gate the expensive workflow to manual dispatch or the rails-benchmark-sharded PR label after recording this milestone.
