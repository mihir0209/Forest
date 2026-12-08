# Telegram setup and frontend verification — December 7, 2026

> Historical fixture report. Superseded for the delivered runtime by
> [real-windows-acceptance-2026-12-07.md](real-windows-acceptance-2026-12-07.md).
> The current launcher uses real Windows workers; DEMO01/DEMO02 and fixture
> inference are no longer part of the user acceptance environment.

The local Telegram setup/dashboard work is implemented and verified against the
compiled embedded Rust application. A persistent private preview is running for
manual acceptance. Real Telegram delivery and real hardware inference are not
claimed.

## Delivered

- An admin-only Telegram section under **Security**: configuration checklist,
  sanitized bot/webhook probe, own-ID linking, fresh-MFA authorization, webhook
  registration, and durable test-message enqueue.
- Four setup API endpoints under `/api/cluster/admin/telegram`, using persisted
  admin sessions, existing request-boundary CSRF checks, allowlists, current
  account bindings, audit and the existing alert outbox.
- Webhook registration accepts only the master's configured public HTTPS URL;
  bot credentials remain server-side. Redirects are refused and upstream
  responses are bounded and sanitized.
- Root `.env.example` documents `TELEGRAM_WEBHOOK_URL` and setup through Security.
- `scripts/cluster-preview.mjs` starts/stops an owned local PostgreSQL container,
  the release binary and two explicitly synthetic protocol workers. Its private
  configuration persists outside Git.
- A reproducible manual guide: `deploy/frontend-telegram-acceptance.md`.

## Current evidence

| Check | Result |
| --- | --- |
| `cargo check --locked --manifest-path rust/app/Cargo.toml` | Passed |
| Focused Telegram unit/PostgreSQL integration tests | 4 passed |
| `NODE_OPTIONS=--max-old-space-size=2048 ./build.sh --rebuild-ui` | Passed; 3,945 verified embedded assets; release binary built |
| Full Rust suite, disposable PostgreSQL, `-- --test-threads=1` | **703 passed, 0 failed, 0 ignored** |
| Compiled-binary browser acceptance | **26 checkpoints passed; zero unexpected hydration, page, HTTP or request failures** |
| Telegram desktop and 390-pixel viewport | Passed; screenshots inspected; no horizontal overflow |
| Preview stop/start, idempotent start, private-file permissions | Passed; directory 0700, environment/receipt 0600 |
| Restarted preview protocol smoke test | Two online fixture workers; submitted text job reached `SUCCEEDED` |
| Syntax checks and scoped `git diff --check` | Passed |

The browser suite exercised real forms/routes for bootstrap login, MFA,
Telegram setup/outbox, user roles/quotas, exact signed model registration,
worker WebSockets/heartbeats, jobs/retry/SSE reset/cancel, media ownership and
signed rendering, deployment canary/pause/resume/cancel, legacy profile/provider
settings, audit and session revocation. Inference/media and the Telegram Bot API
were local fixtures. No paid image/video request was issued.

The initial default-parallel Rust run passed 586 library tests and failed the
worker fixture readiness assertion in
`invalid_initial_assignment_expiries_never_start_execution`. Existing fixture
helpers mutate the process-wide `PATH`; several library tests run those helpers
concurrently. Every library test, including that test, passed on the complete
serial rerun. Production worker logic and the existing test were not changed.
Parallel fixture isolation remains a test-suite limitation.

Evidence is in `/tmp/forest-telegram-browser-20261207/`:

- `acceptance-summary.json`, `result.json`, `preview-result.json`
- `cargo-check.log`, `telegram-tests.log`, `build-ui.log`
- `browser-tests.log`, `full-rust-tests.log`, `full-rust-tests-serial.log`
- `telegram-desktop.png`, `telegram-mobile-width.png`, plus fleet/job/media images
- `initial-selector-failure.json` preserves the first browser run failure; its
  required-field label selector was corrected and the full rerun passed.

The disposable test PostgreSQL container is removed after verification. The
user-facing preview uses a different owned container and is intentionally left
running.

## Your running preview

URL: `http://127.0.0.1:20127/login`

```sh
cd /devspace/Projects/Forest
node scripts/cluster-preview.mjs credentials
```

Leave email blank and use the local login value printed in your terminal.
Fleet shows `DEMO01` and `DEMO02`. Choose `cluster/fixture-text@1` in Chat; its
fixed response is `Verified final output`. Jobs shows the real master-side
attempt and result. The workers and GPU values are synthetic.

```sh
node scripts/cluster-preview.mjs status
node scripts/cluster-preview.mjs stop
```

## Still needs your private configuration

Live Telegram verification requires a bot token, your allowed numeric account
ID, and a public HTTPS callback reaching this same master. Add them to
`~/.local/state/forest-preview/master.env` or the deployed master's private
environment, then use the setup sequence in the manual guide. No token has
been provided, so no live Telegram success is asserted. The browser inventory
at final handoff exposed the in-app browser, but no connected logged-in Chrome
extension; the local login page was opened and retained in the in-app browser.

No Azure deployment, Windows-machine run, real GPU offload test, real model
performance benchmark, production self-update rollout or live bot exchange was
performed in this local scope. Those require their actual environments and
must not be inferred from protocol fixtures.

## Review status and decisions

The requested subagent workflow was attempted. All five implementation/review
dispatches failed before execution with model-capacity errors. Implementation
and review therefore ran in the controller, backed by the verification above;
there is **no successful independent-agent review**.

Decisions recorded in the task ledger:

1. Keep the requested branch/workspace and preserve its extensive existing
   changes. Cost: review must distinguish this task from the earlier dirty
   baseline. No task commit, staging, push, or merge was performed.
2. Use local fixtures, without a new Azure trial, paid inference call or public
   tunnel. Cost: live Telegram and real-machine deployment proof remain pending.
3. Continue directly after delegated agents were rejected for capacity, rather
   than keep retrying. Cost: independent review remains unavailable.

The broader cluster project is not declared production-complete by this report.
