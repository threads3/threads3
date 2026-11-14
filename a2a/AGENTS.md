# framework a2a — agent notes

Moved from `framework/AGENTS.md` (read that first).

- `a2a/` — A2A 1.0 server (JSON-RPC binding, stdlib): Task↔run, contextId↔task; `serve --a2a`. Push notifications (`push.go`: one `Pusher` per host — `Config.Push`; configs persisted (file / Load+Save, credentials masked on read), ≤10 per task, SSRF-guarded client, statusUpdate-only payloads (`application/a2a+json`, `Authorization` from `authentication`, `X-A2A-Notification-Token`), 3 attempts, dropped at a terminal state, `Start` resumes; `configuration.taskPushNotificationConfig` on SendMessage); `Config.ExtendedCard` (GetExtendedAgentCard; none → -32004, false → -32007); file parts in: raw png/jpeg/gif/webp ≤5 MiB → image block (content-sniffed), PDF ≤10 MiB → document block, textual ≤256 KiB UTF-8 → `<file>` text, url → a reference text (never fetched), others -32005.
