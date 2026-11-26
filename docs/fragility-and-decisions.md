# Known fragility points

1. **kimi.com DOM changes (highest risk).** The browser adapter knows the page only through
   `config/selectors.yaml`. The default candidates are role/text based with CSS fallbacks, and they were
   validated against the mock page in `tests/mock_site/` and, on 2026-11-26, against the **logged-out**
   kimi.com page: composer (`div.chat-input-editor[role=textbox]`), send (`div.send-button-container`),
   login button, new-chat link, hidden file input, tools menu and logged-out detection all verified.
   **Still unverified until you log in:** the reply bubble (`assistant_message`, `assistant_text`),
   `stop_button`, `done_marker` and usage-limit wording. kimi.com currently has **no web-search toggle**
   (search is automatic); `kimi-search` therefore prepends `site.web_search_hint` to the message.
   First thing to do after adding one real account: `pool selectors-check acct-01` (add `--headed` to watch)
   and fix any key that shows `no`. The server hot-reloads the file; no restart needed.
2. **"Is it still generating?"** Completion is detected by the stop button disappearing, then the text staying
   unchanged for `settle_ms`. Without a resolvable stop button it falls back to `settle_without_marker_ms`
   (slower, and a long pause mid-answer could end a turn early). Keep `stop_button` correct.
3. **Streaming fidelity.** Text is read by polling the newest reply bubble. Markdown re-rendering can rewrite
   earlier text; the adapter holds back the last `holdback_chars` while streaming and, if the prefix changes,
   stops streaming deltas and stores the final page text as the canonical reply. A client may then see a
   slightly different stream than what is stored (flagged as `diverged_stream` in usage metadata).
4. **Login, challenge and usage-limit detection** depend on visible text patterns (English and Chinese)
   in `texts:`. New wording means a missed detection: the turn usually ends as `stalled` or `error`, and the
   circuit breaker cools the account after 3 consecutive errors, so it fails safe but slower.
5. **Reset-time parsing** uses the server's local timezone for clock times ("resets at 14:30"). Set `TZ` in
   the container to match how kimi.com displays times for your accounts.
6. **Kimi Code protocol drift.** The adapter mirrors `MoonshotAI/kimi-code` `packages/oauth` at CLI v2.8.x
   (`auth.kimi.com/api/oauth/*`, client id `17e5f671-…`, `X-Msh-*` headers, `/coding/v1/chat/completions`,
   `/coding/v1/usages`). If Moonshot changes the client id, headers or rejects old versions, update the
   `RESERVOIR_KIMI_CODE_*` settings (or the adapter) to match the current CLI.
7. **Refresh-token rotation.** Refresh tokens rotate. If two processes refresh the same account at once,
   one of them may invalidate the other and the account lands in `needs_login`. The CLI routes health checks
   through the running server to avoid that; avoid running two gateways against one database.
8. **Crash leaves plaintext.** While an account is live, its profile is decrypted under `data/runtime/`.
   After a crash it stays there until the next start (it is sealed on startup). Put `data/` on an
   encrypted disk, or mount `data/runtime` as tmpfs.
9. **SQLite with two writers** (CLI + server) relies on WAL + `busy_timeout`. Fine for this workload; use
   Postgres if you script heavy concurrent CLI use.
10. **Single process.** One gateway owns all live contexts; it does not shard across machines.
11. **Prefix-hash conversation matching** (for clients that resend full history without
    `X-Conversation-Id`) requires the client to send back the assistant text exactly as streamed. Clients that
    edit or trim history start a new conversation (with the imported history as a recap). Prefer sending
    `X-Conversation-Id`.

12. **Codex (ChatGPT) protocol drift.** The `codex` adapter mirrors `openai/codex` `codex-rs/login` and
    `codex-api` (CLI 0.17x): device code at `auth.openai.com/api/accounts/deviceauth/*`, client id
    `app_EMoamEEZ73f0CkXaXp7hrann`, `/oauth/token` exchange and JSON refresh, and
    `chatgpt.com/backend-api/codex/responses` with `chatgpt-account-id` + `originator: codex_cli_rs`.
    The default model (`RESERVOIR_CODEX_MODEL`) and `RESERVOIR_CODEX_CLIENT_VERSION` must track the CLI.
    Device-code sign-in may have to be enabled once in ChatGPT Settings > Security; the browser method
    needs port 1455 free on the machine running the server.

# Open decisions I need from you

1. **Terms of service risk.** Automating the kimi.com web UI and spreading one workload over 50+ accounts
   may conflict with Moonshot's terms even though every account is yours and paid, and accounts could be
   restricted. The tool deliberately does no evasion, so this is a policy call: are you comfortable with it,
   and do you want an extra per-account pacing limit (for example, at least N seconds between turns on the
   same account) on top of "one in-flight turn"?
2. **Kimi Code client identity.** As requested, the adapter presents itself exactly like the official CLI
   (`kimi-code-cli/<version>` user agent, `X-Msh-Platform: kimi_code_cli`, the CLI's OAuth client id).
   Keep that, or identify as `kimi-reservoir` in the user agent (may be rejected by the server)?
3. **Tool calling for `kimi-for-coding`.** The front door is text-in/text-out (plus files). Coding agents
   that need OpenAI `tools` / `tool_calls` passthrough would need a raw pass-through mode for the Kimi Code
   adapter. Do you want it?
4. **Recap quality.** Recaps are deterministic (recent turns verbatim, older clipped). Alternative: ask the
   new account to summarise first (costs one extra turn per failover, better on very long chats).
5. **Browser isolation model.** One persistent Chromium *process* per account (as specified) costs
   ~300–500 MB each. A shared browser with one lightweight context per account (cookies restored from the
   encrypted vault) would roughly halve RAM, at the cost of less isolation. Switch?
6. **Region.** All browser accounts use one base URL (`RESERVOIR_KIMI_BASE_URL`, default `www.kimi.com`).
   Do any accounts live on `kimi.ai` (global)? If so, the base URL should become per account.
7. **Notifications.** Which webhook should alerts go to (Slack, Discord, ntfy, other)? Desktop notifications
   are off by default on a server.
8. **Health-check cadence.** Dormant accounts are checked every 6 h (2 at a time). More frequent checks find
   logouts sooner but are more automated traffic. What cadence do you want?
10. **ChatGPT terms.** A ChatGPT Plus/Pro subscription is for one person. Using your own account through
    this gateway for yourself matches how the Codex CLI uses it; pooling several people's or many
    ChatGPT accounts behind one endpoint is a different matter. Keep Codex use personal.
9. **Usage counters.** The tool counts turns it sends; kimi.com's own quota (for browser accounts) is not
   readable, so `most_remaining` routing only has real data for Kimi Code accounts. Acceptable?
