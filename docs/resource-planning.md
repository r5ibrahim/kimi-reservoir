# Resource planning

## What one live account costs

| Live account type | RAM (steady) | CPU idle | CPU while streaming | Notes |
|---|---|---|---|---|
| **Browser** (persistent Chromium profile on kimi.com) | **300–500 MB** | ~0–2 % of a core | 10–40 % of a core (markdown re-render) | `launch_persistent_context` starts a separate browser process tree per profile: browser ≈ 80–120 MB, utility/GPU ≈ 40–80 MB, kimi.com renderer ≈ 150–300 MB, growing with very long chats. A cold wake (decrypt profile + launch + load SPA) costs a 1–3 s CPU burst. |
| **Kimi Code** (device-login token) | ~1–2 MB | 0 | negligible (an HTTP stream) | No browser. "Live" just means the token is loaded and refreshed. |
| **Dormant** (either type) | 0 RAM | 0 | 0 | Encrypted archive on disk: browser profiles are 2–20 MB each with caches stripped; tokens are a few hundred bytes in the DB. |

These are planning estimates for a modern Chromium on Linux, headless. Measure your own:
`docker stats` (container total ÷ live contexts) or `ps -o rss -C chrome` on the host.
Idle contexts are recycled every `RESERVOIR_RECYCLE_AFTER_S` (default 6 h) to cap memory creep.

## Sizing formula

```
N_browser ≈ min( (free_RAM_GB − 2 GB headroom) / 0.45 GB ,  vCPUs × 3 )
```

The CPU term assumes at most about a third of live accounts are streaming at once; if you run
batch jobs that keep *every* account busy, use `vCPUs × 1.5` instead.

## Recommended defaults

| Host | Browser accounts live (`pool scale N`) | Kimi Code tokens warm | Notes |
|---|---|---|---|
| Typical laptop (16 GB RAM, 8 cores) | **4–6** | all | Leaves room for your own apps. Use `RESERVOIR_HEADLESS=true`. |
| Small server (4 vCPU / 16 GB) | **10–12** | all | |
| Small server (8 vCPU / 32 GB) — **your setup** | **20–30** (default 20 in `.env.example`) | all | `shm_size: 2gb` in compose (already set). Start at 20, watch `docker stats`, then scale. |
| 16 vCPU / 64 GB | 50+ | all | The whole 50-account reservoir can be live. |

Kimi Code accounts are cheap: keep `pool scale <all> --adapter kimi_code`.

## Disk and network

* Encrypted profiles: ≈ 50 accounts × ≤ 20 MB ≈ 1 GB worst case.
* SQLite: a few MB per 10k turns. Switch to Postgres when you exceed one writer process or want backups via `pg_dump`.
* Each browser wake loads the kimi.com SPA (a few MB). Staggered wakes (max 4 in parallel) avoid bursts.
