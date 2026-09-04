# main.py State Consolidation — Audit & Progress

`STATE = RuntimeState()` is now the source of truth for all runtime fields.
Every write goes through `_set_state(**fields)`, which sets the field on `STATE`
**and** updates the module-level global mirror in one step. Reads of the globals
are unchanged, and `monkeypatch.setattr(main, "<name>", ...)` in tests continues
to work — patches replace the mirror; `STATE` is re-synced by the next `_set_state`
call. Reference-type fields (dicts, locks, deques) permanently alias the same
objects on `STATE` and as globals, so in-place mutation through either name is
equivalent.

## Batch 1 — startup / auth cluster (done)
`startup_phase`, `startup_ready`, `startup_error`, `startup_git_updated`,
`startup_auth_repair_status`, `startup_auth_repair_message`,
`auth_startup_mode_configured`, `auth_startup_mode_effective`, `auth_ready`,
`auth_degraded`, `auth_failure_reason`, `auth_features_disabled`,
`auth_manager`, `client`, `destination_peer`, `bot_destination_token`,
`bot_destination_chat_id`, `premium_emoji_map`, `web_status_server`,
`started_as_username`, `started_as_user_id`, `instance_lock_handle`
(kept as a plain global; `STATE` mirror synced at the two assignment sites),
`_shutdown_initiated`.

## Batch 2 — digest / scheduler cluster (done)
`digest_next_run_ts`, `digest_retry_backoff_seconds`,
`digest_scheduler_task`, `daily_digest_scheduler_task`,
`queue_clear_scheduler_task`, `digest_recovery_state` (aliased dict).
`digest_loop_lock` was already aliased.

## Batch 3 — breaking / delivery cluster (done)
`breaking_delivery_refs`, `breaking_story_ref_cache`,
`breaking_topic_threads` (aliased dicts/list — no scalar assignments existed;
all mutation is in-place). `breaking_topic_lock`,
`breaking_delivery_refs_lock`, `breaking_story_policy_lock` aliased.
`breaking_story_policy_lock` was moved to the module preamble so it exists
before the alias block runs.

## Batch 4 — query / pipeline cluster (done)
`query_last_request_ts`, `query_conversation_history`,
`query_bot_updates_offset`, `query_bot_poll_started_at`,
`query_allowed_bot_user_id`, `query_bot_user_id_checked`,
`query_bot_poll_task`, `dupe_detector`,
`pipeline_sentence_transformer_warm_task`, `pipeline_query_web_semaphore`,
`pipeline_worker_tasks` (aliased list), `monitored_source_chat_ids`,
`album_buffers`, `album_tasks` (aliased), `source_title_cache`,
`source_alias_cache` (aliased), `delivery_context_stats` (aliased),
`pipeline_stage_latency_seconds`, `pipeline_stage_runs` (aliased).

## Intentionally left as plain globals (not runtime state)
- `config` (module object; reassigned on env reload — `STATE.config` is synced)
- `_last_cli_status_signature`, `_last_cli_status_at` — console UX throttling
- `_runtime_*` / `_console_handler` etc. — logging bootstrap handles
- `runtime_memory_budget_bytes_cache`, `runtime_memory_warning_logged` — memory guards
- `instance_lock_handle` — kept global for the `finally` unlock path

## Completion status
All four batches are merged and green (337 tests). Remaining future work
(optional, not required for correctness): delete the module-level mirror
globals and migrate `monkeypatch.setattr(main, ...)` test usages to patch
`STATE` directly. As long as tests keep patching mirrors, keep `_set_state`
writing both — do not delete the bridge unilaterally.
