# kimi-reservoir

A self-hosted **account reservoir**: many of *your own* paid Kimi accounts, each used only through its own
legitimate logged-in session, behind **one** OpenAI-compatible endpoint, a web chat UI and an ops dashboard.
To clients it looks like one account; a router decides which real account serves each turn.

* **Four account types, one interface.** `browser` drives kimi.com chat in a persistent Playwright profile per
  account; `kimi_code` uses the official Kimi Code CLI device login; `codex` signs a ChatGPT Plus/Pro account in
  through the official Codex CLI login (device code or browser) and calls the Codex backend like the CLI;
  `demo` simulates accounts so you can try everything with no real logins.
* **Manage accounts from the website** (`/accounts`): add, sign in, test, re-login, disable, remove. The CLI does
  the same from a terminal.
* **You log in by hand, once.** The tool stores only the resulting session (encrypted with AES-256-GCM). It never
  sees or stores passwords. **No CAPTCHA solving, no stealth, no fingerprint tricks:** any challenge or logout
  marks the account `needs_login`, takes it out of rotation and notifies you.
* **Respects limits.** One in-flight turn per account by default. Usage-limit messages put an account in
  `cooling_down` until the reset time shown, or exponential backoff when none is shown.
* **Active set.** Only N accounts are live at once (`pool scale N`); the rest stay dormant on disk using no RAM.
* **Unified history** in your own database, sticky routing, seamless failover with a condensed recap,
  exclusive **leases**, **parallel batch mode**, and a global **kill switch**.

Docs: [architecture + diagram](docs/architecture.md) ·
[resource planning](docs/resource-planning.md) ·
[fragility points & open decisions](docs/fragility-and-decisions.md)

---

## Quick start (laptop, no Docker)

Fastest way to see it work: `pool serve`, open <http://127.0.0.1:8787/accounts>, add two **Demo** accounts, then
chat at `/ui`. Type `/limit demo-01 hello` to watch a usage limit fail the conversation over to another account
(with a recap), and watch `/dashboard`.

```bash
uv venv --python 3.12 && uv pip install -e ".[dev]"   # or: python -m venv .venv && pip install -e ".[dev]"
playwright install chromium
cp .env.example .env
pool keygen                     # paste the printed RESERVOIR_MASTER_KEY=... into .env
                                # (or: pool keygen --keychain to keep it in the OS keychain)
pool add --label acct-01 --email you@example.com --adapter browser     # a window opens, you log in
pool add --label code-01 --email you@example.com --adapter kimi_code   # device page opens, you approve
pool serve                      # http://127.0.0.1:8787/ui  and  /dashboard
```

On a laptop set `RESERVOIR_ACTIVE_N=4` to `6` in `.env` (see [resource planning](docs/resource-planning.md)).

## Server (Docker, Linux)

```bash
cp .env.example .env            # set RESERVOIR_MASTER_KEY, RESERVOIR_ACTIVE_N=20, TZ if needed
docker compose up -d --build    # gateway on 127.0.0.1:8787 of the server (loopback only)
```

First-time logins need a visible browser. Two options:

1. **noVNC (on the server).**
   ```bash
   docker compose --profile login run --rm --service-ports login \
       pool add --label acct-01 --email you@example.com --adapter browser
   ```
   From your laptop: `ssh -L 6080:127.0.0.1:6080 -L 8787:127.0.0.1:8787 you@server`, then open
   <http://127.0.0.1:6080/vnc.html> and log in to kimi.com in the window. The window closes by itself once
   you're logged in (or press Enter in the terminal). For many accounts: `... login pool bulk-add emails.txt`.
2. **Log in on your laptop, ship the encrypted session.** With the *same* master key on both machines:
   `pool add ...` locally → `pool export acct-01 --out acct-01.enc` → copy → on the server
   `docker compose exec reservoir pool import acct-01 /data/acct-01.enc --email you@example.com`.

Kimi Code accounts need no desktop: `docker compose exec reservoir pool add --label code-01 --email you@x.com --adapter kimi_code --no-open-browser`
prints a URL and code you approve from any device.

## Using the front door

Models: `kimi` (kimi.com chat), `kimi-search` (chat, web search requested), `kimi-for-coding` (Kimi Code),
`codex` (ChatGPT/Codex default model, or name a model such as `gpt-6.2-sol`), `demo` (simulated).
`GET /v1/models` lists them with how many accounts of each type you have.

```bash
curl -N http://127.0.0.1:8787/v1/chat/completions -H 'Content-Type: application/json' \
  -d '{"model":"kimi","stream":true,"messages":[{"role":"user","content":"hello"}]}'
```

```python
from openai import OpenAI
client = OpenAI(base_url="http://127.0.0.1:8787/v1", api_key="unused-unless-RESERVOIR_API_TOKEN-is-set")
r = client.chat.completions.create(model="kimi", messages=[{"role": "user", "content": "hi"}],
                                   extra_headers={"X-Conversation-Id": "my-project-chat"})
print(r.choices[0].message.content)
```

| Request header / field | Meaning |
|---|---|
| `X-Conversation-Id` or body `conversation_id` | Continue this conversation (any id you choose). Without it, the gateway matches the message history you resend, so stock OpenAI clients work too. |
| `X-Reservoir-Lease` | Use only the accounts reserved by this lease. |
| `X-Reservoir-Strategy` | Per-request override: `sticky`, `lru`, `least_loaded`, `most_remaining`. |
| body `web_search: true` | Turn kimi.com web search on for this turn. |
| content parts `image_url` / `file` (data URIs) | Uploaded to kimi.com (browser) or inlined (Kimi Code). |

Responses carry `X-Conversation-Id` and `X-Reservoir-Account` headers, and a `reservoir` object (account,
citations, files, failed attempts). If an account fails **before** any text, the turn silently moves to another
account (max 3 attempts). If it fails **mid-response**, you get a `partial_response` error with the partial text;
it is never silently re-asked elsewhere.

**Parallel mode**: `POST /v1/batch` with `{"prompts": [...]}` or `{"prompt": "...", "variations": 5}`; or
`pool batch prompts.jsonl --out results.jsonl`. Items fan out across the active set, failed items are retried on
other accounts, and results come back in input order.

## CLI

| Command | What it does |
|---|---|
| `pool add --label L --email E --adapter browser\|kimi_code` | Log in once by hand, save the session encrypted, health-check, add to the reservoir. No restart needed. |
| `pool bulk-add emails.txt [--adapter ...] [--label-prefix acct-]` | Walk through a list (one email per line, or `label,email[,adapter]`), one login window at a time. |
| `pool login L` | Re-login an account (after `needs_login`). |
| `pool list` / `pool status` | Accounts / live pool summary. |
| `pool scale N [--adapter kimi_code]` | Change the active-set size at runtime. |
| `pool lease K --ttl 2h [--holder job]` | Reserve K accounts exclusively; auto-expires. `lease-renew`, `lease-release`, `leases`. |
| `pool kill [--reason]` / `pool resume` | **Kill switch.** Also: `touch data/KILL` stops everything even if the API is down. |
| `pool health [L]` | Health-check now. |
| `pool enable L` / `disable L` / `remove L` / `tag L --tags a,b --notes ... --max-inflight 1` | Admin. |
| `pool export L --out f` / `pool import L f` | Move an encrypted browser session between machines. |
| `pool selectors-check L [--headed]` | Show which `selectors.yaml` keys resolve on the live kimi.com page. |
| `pool chat "prompt"` / `pool batch file.jsonl` | Quick client for the running gateway. |
| `pool keygen [--keychain]` / `pool db upgrade` / `pool serve` | Setup / migrations / run. |

## Dashboard

`/dashboard`: every account's status, live/draining, current task, today's and this month's turns, cooldown
countdown, last error, when it last needed a login, last health check; live set vs target vs total; scale control;
kill switch; leases; event and alert log. `/ui` is the chat UI with conversation history, model picker, web search
toggle and file attachments.

## When kimi.com changes

Edit `config/selectors.yaml` (comments inside explain the format), then run `pool selectors-check acct-01`.
The running server reloads the file automatically.

## Security

* Sessions are encrypted at rest (AES-256-GCM, key from `RESERVOIR_MASTER_KEY`, a key file, or the OS keychain),
  bound to the account label/id so blobs cannot be swapped. Live profiles are decrypted only while live.
* Logs pass through a redaction filter (bearer tokens, cookies, refresh tokens, JWTs).
* The gateway binds `127.0.0.1` by default and refuses a public bind without `RESERVOIR_API_TOKEN`.
  The Docker setup binds inside the container but publishes only on the host loopback.
* Nothing in `data/` is ever committed (`.gitignore`).

## Tests

```bash
pytest -q            # 113 tests; browser tests need `playwright install chromium`
```

Covers the pure scheduler (strategies, active-set planning, leases, backoff), the pool (scale up/down with
draining, slots, status machine, cooldowns, circuit breaker, kill switch incl. KILL file and restart, health,
recycling), the router (failover before first token, partial responses, sticky routing, recap injection,
prefix-hash resume, batch order/retry/concurrency), the API (SSE format, errors, leases, auth, attachments),
the Kimi Code adapter against a mock auth/API (device flow, refresh, 401/402/429, quota), the browser adapter
against a mock chat page (streaming, logout, challenge, usage limits, stalls, error banner, web search, uploads,
profile sealing), and crypto/vault/log redaction.

## Configuration

All settings are `RESERVOIR_*` environment variables; see [.env.example](.env.example) for the full list with
defaults and comments.
