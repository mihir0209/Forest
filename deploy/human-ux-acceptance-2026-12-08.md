# Forest dashboard and Telegram usability acceptance

8 December 2026. The goal is to let people operate the existing 9Router cluster dashboard and Telegram bot using real persisted state, clear guidance and working navigation. The work preserves the single Rust `9r` binary and embedded dashboard.

## Delivered behavior

- Fleet shows actual counts, search and connection filters, readable timestamps/storage, connection versus inference readiness, and last-reported telemetry for disconnected workers. Enrollment is available in a disclosure and derives its control URL from the actual origin.
- Polling retains mounted forms, searches and command drafts. Refresh failure shows stale-data guidance and Retry. Keyboard focus and long identifiers remain visible on narrow layouts.
- Models & storage has compact searchable records and direct navigation to download, LAN sync, saved recipes and integration registration.
- Operations guides action, target workers, approved command profile and model selection through exact review. It explains disabled actions, invalidates approval after changes, and links actual operation history and output.
- Jobs present readable failure state before technical records. Chat explains model unavailability. Security puts normal authenticator setup first, collapses local recovery and links Telegram's ordered setup checklist.
- Telegram has readable bounded summaries, four-record pagination, Status/Workers/Models/Jobs/Help buttons, Refresh/back navigation, and useful command syntax. Private identity binding, role checks and visible-job scope remain enforced.
- Sensitive bot actions name the operation, workers and model before confirmation, support Cancel through the expiring single-use nonce, and produce a durable deployment receipt. Chat does not accept arbitrary shell commands.
- Alerts name actual workers/deployments and give recovery advice. Recovery links use the real Fleet route `/cluster`. Disconnected workers report current runtime health as unavailable and identify retained capacity and heartbeat as last reported.
- Webhook registration also provisions the private-chat slash menu. Failed menu provisioning surfaces an error. Successful readbacks verify the 13-command contract.

Impeccable was applied to the existing interface. UI/UX Pro Max was discovered and installed for Codex using `npx skills`. Implementation used separate dashboard and Telegram subagents, independent task reviews and a whole-branch review, followed by scoped correction reviews.

## Verification

| Check | Result and scope |
| --- | --- |
| Focused Node tests | 12 passed, zero failed across embedded UI staging, release workflow, CSRF and event tests. |
| Embedded UI build | `./build.sh --rebuild-ui` passed; 3,947 verified assets, nine cluster routes and 28 referenced scripts/styles. |
| Actual browser routes | 18 checks across nine routes at 1440px and 390px; no horizontal overflow or uncaught page errors. |
| Actual browser interactions | 16 passed, including poll/draft retention, search, keyboard focus, command-review invalidation, visible MFA blockers, real historical output, storage/integration navigation, network outage/recovery and owner MFA remaining unenrolled. No cluster operations submitted. |
| Actual expiry state | Both original Windows workers appeared offline after TTL expiry, with last-reported guidance and no narrow-screen overflow. |
| Design detector | Impeccable detector exited zero with no findings on nine changed UI files. |
| Full Rust suite | 720 passed, zero failed/ignored, using `cargo test --locked --manifest-path rust/app/Cargo.toml -- --test-threads=1` and a disposable PostgreSQL database. Before/after source hashes matched and the database was dropped. This run preceded the bounded final Telegram message corrections. |
| Post-correction tests | 10 passed, zero failed/ignored after the final worker-guidance and offline-projection fixes; disposable PostgreSQL database dropped. Earlier keyboard correction also passed its seven focused tests. |
| Final release build | `./build.sh` passed on final source in 3m17s; the release binary embeds the verified dashboard assets. |
| Final running preview | Six checks passed after sequential stop/start on the final binary: PostgreSQL readiness, embedded Operations at 390px, actual Telegram identity/registration probe, fresh-MFA webhook guard, owner authenticator still unenrolled, and no uncaught page errors or overflow. |
| Live Telegram provisioning | 13 private-chat commands registered and read back exactly; configured webhook matched, zero pending updates, public master ready. No owner messages sent. |
| Reviews | Independent task reviews approved; whole-branch review identified two P2s, both corrected. Final scoped re-review approved all findings addressed with no new Critical/Important breakage. |

Lint is a partial gate. Four inherited `react-hooks/set-state-in-effect` errors and three warnings remain. Focused lint has zero errors with that inherited rule disabled; no suppression was committed. A clean full lint run is not claimed.

Review identified and corrected an invalid Telegram Status keyboard row, incorrect Fleet guidance paths and misleading offline projections. Persisted outbox keyboard assertions and a stricter explicit loopback fixture cover the row/button shape and callback-size contract. Focused projection/route regressions cover online and disconnected messages.

## Try it

1. Open http://localhost:20127/login and use the existing normal dashboard login. The corrected real master is running with its private environment and PostgreSQL data.
2. Start with Fleet, Models & storage and Operations. Search the actual records, inspect operation history, and review the visible prerequisites for commands. The expired workers must be replaced or reconnected before new worker operations can run.
3. Open Security and its Telegram section. The owner's authenticator remains unenrolled; verification did not configure it or grant fresh MFA. Enroll your own authenticator before sensitive administration.
4. Open https://t.me/firstforestbot in a private chat and send `/start`. Try Status, Workers, Models, Jobs and Help. Mutating commands require fresh dashboard authorization and exact confirmation.

## Limits and remaining acceptance

- Actual human Telegram button presses and perceived chat latency were not observed. Bot API provisioning/readback, real identity checks and persisted transport tests are recorded separately from human chat acceptance.
- No inference runtime, GPU offload, generated media or paid video request was exercised in this UX pass. No new inference or boot-persistence claim is made.
- Telegram's section jump works, but its fragment does not receive separate active navigation styling/`aria-current`. Independent review classifies this as a nonblocking P3.
- The temporary HTTPS tunnel is preview infrastructure. Production needs a stable reachable HTTPS master address.
- Existing Azure group `forest-sync-win-20261208-002019` was reused and then confirmed deleted after its original 08:20:19 UTC / 13:50:19 IST TTL. This pass created no new group, VM or TTL extension.

## Source and evidence

Reviewed source commits: `acbb7533` (dashboard), `36f59536` (Telegram), `b96fd666` (keyboard correction), `bba9a277` (recovery guidance and offline projection).

Integration target is local `master` and remote `forest/master`, under the user's standing publication instruction. `origin` is not used. Publication is performed after committing this acceptance record; the final response records its result. No packaged GitHub release is claimed.

Private receipts and screenshots remain under `/home/ghostrider/.local/state/forest-ux-20261208/`. They include full/focused test receipts, browser route and interaction records, final build/smoke logs, command-menu readback and archived independent reviews. Credentials, browser authentication state and private environment files are not committed.

## Recorded scope decisions

1. Use a dedicated codex branch in the requested checkout to preserve its preview and build caches. If that isolation choice is unsuitable, the cost is branch-local rework or revert.
2. Refine the incumbent interface rather than replace its styling or begin a new product-design interview. If the visual assumptions are wrong, the cost is focused UI rework.
3. Reuse real worker state without creating Azure resources solely for UI inspection. The cost is that this pass establishes no fresh-machine boot or inference acceptance.
4. Keep existing REST/CSRF and Rust control-plane behavior when generic UI guidance suggests Next.js Server Actions. The cost is retaining client REST integration; a split backend would violate this project's architecture.
