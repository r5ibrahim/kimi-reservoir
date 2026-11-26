# Architecture

```mermaid
flowchart LR
    subgraph Clients
        OAI["OpenAI-compatible clients<br/>(SDKs, editors, scripts)"]
        UI["Web chat UI<br/>/ui"]
        DASH["Dashboard<br/>/dashboard"]
        CLI["Typer CLI<br/>pool ..."]
    end

    subgraph Gateway["FastAPI gateway (127.0.0.1:8787)"]
        FD["Front door<br/>/v1/chat/completions (SSE)<br/>/v1/models · /v1/batch"]
        ADM["Admin API<br/>/api/* (scale, kill, leases, accounts)"]
    end

    subgraph Core
        RT["Router<br/>strategies · sticky-with-failover<br/>max 3 tries before first token"]
        REC["Recap builder<br/>condensed history on account switch"]
        BAT["Batch fan-out<br/>ordered results, per-item retry"]
        POOL["Pool manager<br/>active set (N) · per-account slots<br/>leases · cooldowns · status machine"]
        KILL["Kill switch<br/>DB flag + KILL file + API"]
        HC["Health scheduler<br/>dormant-account checks"]
        NOTE["Notifier<br/>webhook · desktop · events table"]
    end

    subgraph Adapters["Session adapters (one interface)"]
        BA["BrowserAdapter<br/>Playwright persistent profile<br/>selectors.yaml"]
        KA["KimiCodeAdapter<br/>official device-auth flow<br/>token refresh"]
    end

    subgraph Storage
        DB[("SQLite / Postgres<br/>accounts · leases · conversations<br/>messages · bindings · events")]
        VAULT[("Session vault<br/>AES-256-GCM<br/>profile archives / token blobs")]
        RUNTIME[("runtime/<br/>decrypted profiles of LIVE accounts only")]
    end

    KIMI["kimi.com (chat)"]
    KCODE["auth.kimi.com + api.kimi.com/coding/v1"]

    OAI --> FD
    UI --> FD
    DASH --> ADM
    CLI --> ADM
    CLI -.->|"offline: direct DB"| DB
    FD --> RT
    FD --> BAT --> RT
    RT --> REC
    RT --> POOL
    ADM --> POOL
    ADM --> KILL
    KILL --> POOL
    HC --> POOL
    POOL --> NOTE
    POOL --> BA
    POOL --> KA
    POOL <--> DB
    RT <--> DB
    BA <--> VAULT
    KA <--> VAULT
    BA <--> RUNTIME
    BA --> KIMI
    KA --> KCODE
```

## Components

**Front door** (`reservoir/api/app.py`). OpenAI-compatible `POST /v1/chat/completions` (streaming SSE or JSON),
`GET /v1/models`, and `POST /v1/batch` for parallel mode. Clients never see accounts; they see three models:
`kimi` (kimi.com chat), `kimi-search` (chat with web search on) and `kimi-for-coding` (Kimi Code). A conversation
is identified by the `X-Conversation-Id` header (or `conversation_id` body field). If the client sends neither,
the gateway fingerprints the message prefix (sha256 of the prior turns) and resumes the matching conversation,
so stock OpenAI clients that resend the whole history still map onto a single conversation. The response carries
`X-Conversation-Id` and `X-Reservoir-Account` (label only).

**Router** (`reservoir/router/router.py`). For each turn: check the kill switch, load the conversation from *our*
database, choose an account with the configured strategy (`sticky`, `lru`, `least_loaded`, `most_remaining`),
acquire that account's slot (one in-flight turn by default), and stream. Failures *before* the first text delta
are retried on a different account (max 3 attempts total); failures *after* text has streamed end the turn with
a `partial_response` error that includes the partial text, and nothing is re-sent, so you never get a silently
duplicated answer. Each assistant message records which account served it and every failed attempt.

**Recap builder** (`reservoir/router/recap.py`). When a conversation must move to a different account (sticky
account is cooling down, needs login, leased away, or removed), the new account starts a fresh remote chat and
its first message is a condensed recap of the master history (recent turns verbatim, older turns clipped, within
a character budget) followed by the new user message. The Kimi Code adapter is stateless (it sends the full
message list as the CLI does), so it never needs a recap.

**Batch fan-out** (`reservoir/router/batch.py`). Takes N independent prompts or one prompt x M variations, runs
them concurrently across the active set (bounded by available slots), retries failed items on other accounts
via the same router logic, and returns results in input order with per-item status.

**Pool manager** (`reservoir/pool/manager.py`). Owns the runtime state:
- *Active set*: at most N accounts are live (`is_live`). A reconcile loop (every 2s) compares `target_active_n`
  in the `pool_state` row with reality: scaling up wakes the healthiest idle accounts (fewest recent errors,
  most remaining usage, least recently used); scaling down marks the surplus as draining, waits for their
  in-flight turns to finish, then closes them. `pool scale N` just writes the DB row (and pings the API), so it
  works whether or not the server is running.
- *Slots*: an asyncio semaphore per live account (`max_inflight`, default 1).
- *Status machine*: `idle → active → (cooling_down | needs_login | disabled) → idle`. Cooldowns expire
  automatically on the reconcile loop. `needs_login` accounts are closed and never routed until a manual login.
- *Leases*: `pool lease K --ttl 2h` atomically reserves K routable accounts for a holder. Leased accounts only
  serve requests that present the lease id (`X-Reservoir-Lease`). Leases expire on their own when the job dies
  (no heartbeat needed: the TTL is the deadline; `pool lease renew` extends it).
- New accounts added by the CLI are picked up on the next reconcile, with no restart.

**Kill switch** (`reservoir/pool/manager.py`, `Pool.kill`). Three independent triggers, any of which stops everything:
`POST /api/kill` (dashboard button), the `pool_state.kill_switch` DB flag (`pool kill`), or the existence of
`data/KILL` (works even if the API and DB are unavailable). On trigger: every in-flight turn is cancelled, every
live context is closed and sealed, the health scheduler pauses, and all requests get HTTP 503 until `pool resume`.

**Health scheduler** (`reservoir/pool/health.py`). Periodically checks dormant accounts (oldest check first,
bounded concurrency): Kimi Code accounts refresh their token if needed and call `GET /usages`; browser accounts
open their profile headless, load kimi.com and check the logged-in markers. A failure marks the account
`needs_login` and notifies you, so you find out before traffic hits it.

**Notifier** (`reservoir/notify.py`). Webhook (Slack/Discord/ntfy compatible JSON), optional desktop
notifications, and the `events` table (visible on the dashboard). Alerts: account needs login, mass cooldown
(fraction of reservoir cooling down), low routable capacity. Each alert key is throttled.

**Adapters** (`reservoir/adapters/`). Both implement `SessionAdapter`:
`login_interactive()`, `check_health()`, `send(conversation, message) -> AsyncIterator[StreamEvent]`,
`get_limits_status()`, `close()` (plus `start()` to warm a live account).
- `BrowserAdapter`: one persistent Chromium profile directory per account. Dormant profiles exist only as an
  encrypted archive (`data/sessions/<label>.profile.enc`); waking decrypts into `data/runtime/<label>/`, closing
  re-seals it and deletes the plaintext. Every selector comes from `config/selectors.yaml`. Detects logged-out
  pages, verification challenges, usage-limit text (parsing a reset time when shown), error banners and stalled
  streams.
- `KimiCodeAdapter`: the same OAuth 2.0 device-authorization flow the official Kimi Code CLI uses
  (`POST {auth}/api/oauth/device_authorization`, poll `POST {auth}/api/oauth/token`, refresh with
  `grant_type=refresh_token`), the same `X-Msh-*` device headers, and the same OpenAI-style
  `POST {base}/chat/completions` with model `kimi-for-coding`. `GET {base}/usages` supplies the 5-hour / 7-day
  quota and reset times. Refresh failures with 401/403/`invalid_grant` mark `needs_login`.

**Storage**. Everything in one database (SQLite WAL by default, Postgres via `RESERVOIR_DATABASE_URL`).
Session material is AES-256-GCM encrypted with associated data bound to the account, key from
`RESERVOIR_MASTER_KEY`, a key file, or the OS keychain. Passwords are never seen or stored; you type them into
the real login page yourself.

## Data model

| table | purpose |
|---|---|
| `accounts` | label, email, adapter, session_path / session_blob (encrypted), device_id, plan_tier, status, status_reason, cooldown_until, cooldown_strikes, last_used_at, last_health_check/ok, last_needs_login_at, last_login_at, msgs_today/month, remaining_ratio, error_count, consecutive_errors, last_error, current_task, is_live, max_inflight, tags, notes |
| `pool_state` | singleton: target_active_n, kill_switch, kill_reason |
| `leases`, `lease_accounts` | exclusive reservations with expiry |
| `conversations` | master conversation, sticky_account_id |
| `conversation_bindings` | per (conversation, account): remote chat URL and how far that remote chat is synced |
| `messages` | master history; account_id that served it, status (complete/partial/failed), attempts, prefix_hash |
| `events` | audit log (status changes, alerts, admin actions); never contains secrets |

Migrations live in `migrations/` (Alembic, async). `pool db upgrade` applies them.

## Request lifecycle (sticky with failover)

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Gateway
    participant R as Router
    participant P as Pool
    participant A as Account adapter
    C->>G: POST /v1/chat/completions (stream)
    G->>R: turn(conversation, user msg)
    R->>P: acquire(sticky or best account)
    P-->>R: slot on acct-07
    R->>A: send(conversation, msg [+ recap if new binding])
    alt fails before first token
        A--xR: NeedsLogin / UsageLimited / Error
        R->>P: mark status, release
        R->>P: acquire(another account)  %% up to 3 attempts
    else streams
        A-->>R: deltas...
        R-->>G: SSE chunks
        A-->>R: done(full text, citations, files)
        R->>P: release, record usage
    end
    G-->>C: [DONE]
```
