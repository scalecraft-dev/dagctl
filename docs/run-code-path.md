# `dagctl run` — In-Process Code Path

A step-by-step walkthrough of the in-process `dagctl run --once` path (the local
run method), in execution order. Each step lists the file, the symbol, and the
line to jump to. Read top to bottom.

`cli.py` is now a thin command layer: it parses flags, then delegates to the
executor/config/runtime modules and translates their exceptions into CLI errors.
The spine is `cli.py:87` (`run` command) → `runtime.py:27` (`run_pipeline`) →
`runner.py:46` (`run_once`).

> Layering: **cli** (Click) → **executor / config / runtime** (Click-free) →
> **runner / scheduler / state**. Lower layers raise `ExecutorError` /
> `ConfigError`; the CLI catches and re-raises `click.UsageError`.

---

## Entry & command setup

1. **Process entry** — `main()` calls the Click group.
   - `dagctl/src/dagctl/cli.py` — `main()` :372, group `cli()` :12

2. **The `run` command body.** Decorators/flags are :22–:86; the signature is
   :87–:104; logic begins at the lazy imports.
   - `dagctl/src/dagctl/cli.py` — `run(...)` def :87, imports :105–:109

3. **Resolve the executor plugin** (entry-point discovery → `SQLMeshExecutor`).
   - `dagctl/src/dagctl/cli.py` — call site :121
   - `dagctl/src/dagctl/executor.py` — `resolve_executor()` :24, `ExecutorError` :20
   - Registration: `dagctl-sqlmesh/pyproject.toml` `[project.entry-points."dagctl.executors"]` → `dagctl_sqlmesh.executor.SQLMeshExecutor` (`executor.py:28`)

4. **Pick the event handler** (console vs json, TTY-aware), inline in `run()`.
   - `dagctl/src/dagctl/cli.py` :112–:118
   - `dagctl/src/dagctl/events.py` — `ConsoleEventHandler` :114 / `JSONEventHandler` :80

5. **Build the config** — merge `dagctl.yaml` with CLI flags, then validate.
   - `dagctl/src/dagctl/cli.py` — call site :122
   - `dagctl/src/dagctl/config.py` — `build_config()` :52 → `validate_dispatch()` :75; `ExecutorConfig` :9 (defaults); `ConfigError` :48
   - `dagctl/src/dagctl/_config_file.py` — `load_config()` :10, `apply_config_to_kwargs()` :42

6. **Error translation seam** — `ExecutorError`/`ConfigError` from steps 3 & 5 are
   caught and re-raised as `click.UsageError`.
   - `dagctl/src/dagctl/cli.py` :138 (and :147 for the dispatcher build)

7. *(Optional)* **`--dry-run` branch** — runs `check_intervals` only and delegates
   rendering, then returns. Skip if tracing a real run.
   - `dagctl/src/dagctl/cli.py` :141–:143 → `dagctl/src/dagctl/_render.py` `render_dry_run()` :14

8. **Build the dispatcher.** Returns `None` for in-process (so the Runner uses its
   own `InProcessDispatcher`, which the `--once` path below does *not* call).
   - `dagctl/src/dagctl/cli.py` :146 → `dagctl/src/dagctl/runtime.py` `build_dispatcher()` :12 (returns `None` unless k8s)

9. **Drive the run** → `run_pipeline()`.
   - `dagctl/src/dagctl/cli.py` :152 → `dagctl/src/dagctl/runtime.py` `run_pipeline()` :27
   - Wires state + scheduler + runner: `SQLiteBackend` (`runtime.py:40`), `DependencyScheduler` (`:43`), `Runner` (`:41`); dispatch on `--once` at `:53–:56`
   - `dagctl/src/dagctl/_state/sqlite.py` — `SQLiteBackend.__init__` :9 (schema/DDL)
   - `dagctl/src/dagctl/scheduler.py` — `DependencyScheduler.__init__` :11
   - `dagctl/src/dagctl/runner.py` — `Runner.__init__` :21
   - Back in the CLI, the `idle` result prints "No missing intervals found." (`cli.py:153`)

---

## The cycle — `runner.run_once()`

Main reference: `dagctl/src/dagctl/runner.py` — `run_once()` :46

10. **Recover stale tasks** from a prior crashed run.
    - `runner.py` :49 → `scheduler.recover_stale()` :72 → `_state/sqlite.py` `recover_stale()` :293

11. **Find missing intervals** (the core query into SQLMesh).
    - `runner.py` :65 → `dagctl-sqlmesh/src/dagctl_sqlmesh/executor.py` `check_intervals()` :70
    - **Build/cache the SQLMesh Context** (loads the project's `config.py`, state connection). This is where a local run touches SQLMesh state.
      - `executor.py` `_get_or_create_context()` :33
    - **Compute the task graph.**
      - `dagctl-sqlmesh/src/dagctl_sqlmesh/graph.py` `TaskGraphBuilder.check_intervals()` :24 → `_get_raw_intervals()` :32 → `_build_task_graph()` :60
    - **SQLMesh interval/env helpers** the graph builder leans on.
      - `dagctl-sqlmesh/src/dagctl_sqlmesh/sqlmesh_compat.py` `check_intervals_for_environment()` :41, `get_environment_state()` :49

12. **Idle shortcut** — if no tasks, return `status="idle"` (CLI prints "No missing intervals found.").
    - `runner.py` :69–73 → handled in `cli.py` :153

13. **Assign `run_id`, rebuild tasks with stable IDs and remapped dependencies.**
    - `runner.py` :75–101 → `dagctl/src/dagctl/models.py` `make_task_id()` :64, `IntervalTask` :21

14. **Persist the run** (task rows + dependency edges).
    - `runner.py` :104 → `scheduler.store_run()` :14 → `_state/sqlite.py` `store_run()` :53

15. **Execution loop** (`while True:` at :121), plus surrounding emits.
    - **Emit `run.started`.**
      - `runner.py` :108 → `events.py` `EventHandler.on_event` :77 (console impl `ConsoleEventHandler.on_event` :120)
    - **Pull the next runnable task** (dependency-satisfied, PENDING). The dependency SQL is here:
      - `runner.py` :122 → `scheduler.get_runnable_tasks()` :17 → `_state/sqlite.py` `get_runnable_tasks()` :92
    - **Emit `task.started`** :128, then **heartbeat** to avoid stale-recovery mid-run :143 → `_state/sqlite.py` `heartbeat()` :273
    - **Execute the task** (in-process — calls the executor directly, *not* the dispatcher):
      - `runner.py` :146 → `dagctl-sqlmesh/src/dagctl_sqlmesh/executor.py` `execute()` :77
      - Inside: `get_environment_state` finalize check :86, `ctx.run(...)` :115, failure detection `is_execution_failure` (`sqlmesh_compat.py` :37), stats via `console.get_stats` / `get_error` (`dagctl-sqlmesh/src/dagctl_sqlmesh/console.py` :71/:74)
    - **Record the outcome:**
      - success → `runner.py` :152 → `scheduler.mark_succeeded()` :28 → `_state/sqlite.py` `transition()` :192
      - failure → `runner.py` :170 → `scheduler.mark_failed()` :39 → `transition()` :192 / `retry()` :229
    - **Completion check** :207 → `scheduler.is_run_complete()` :51
    - **Deadlock check** (only when nothing dispatched) :214 → `scheduler.is_deadlocked()` :59

16. **Summarize and emit `run.completed`**, return `RunResult`.
    - `runner.py` :234–255 → `scheduler.get_run_summary()` :66, `has_failures()` :55 → `models.py` `RunResult` :70

17. **Cleanup** — `run_pipeline`'s `finally` closes the backend.
    - `dagctl/src/dagctl/runtime.py` :58 (`backend.close()`)

---

## Two things to keep straight while reading

- **In-process `--once` bypasses the dispatcher.** Step 15 calls `executor.execute()`
  directly. `build_dispatcher()` (`runtime.py:12`) returns `None` for in-process, and
  `dagctl/src/dagctl/dispatcher.py` (`InProcessDispatcher` :37, `batch_tasks` :77) plus
  the whole `_k8s/` tree are only exercised by the **k8s** path. `run_pipeline` selects
  it: `runner.run_once_k8s()` (`runner.py:266`) vs `runner.run_once()` at
  `runtime.py:53–56`. Note `run_pipeline` calls `runner.enable()` (`runner.py:257`)
  first for the k8s one-shot — `run_once_k8s`'s poll loop is gated on the daemon's
  `_running` flag (`runner.py:343`), so without it a single k8s cycle would never run.

- **Continuous mode** (no `--once`) wraps `run_once()`/`run_once_k8s()` in a poll loop
  with health server + optional leader election: `runner.py` `run()` :467, reached from
  `runtime.run_pipeline` :57 (`runner.run()`). The per-cycle logic is identical.

---

## Quick reference — file map

| Layer | File |
|-------|------|
| CLI / command wiring | `dagctl/src/dagctl/cli.py` |
| Executor resolution (`resolve_executor`, `ExecutorError`) | `dagctl/src/dagctl/executor.py` |
| Config assembly + validation (`build_config`, `validate_dispatch`, `ConfigError`) | `dagctl/src/dagctl/config.py` |
| Pipeline wiring (`build_dispatcher`, `run_pipeline`) | `dagctl/src/dagctl/runtime.py` |
| CLI output rendering (dry-run, status, logs) | `dagctl/src/dagctl/_render.py` |
| CLI custom Click option | `dagctl/src/dagctl/_click_ext.py` |
| `dagctl.yaml` reader/merge (`load_config`, `default_k8s_namespace`) | `dagctl/src/dagctl/_config_file.py` |
| Orchestration loop | `dagctl/src/dagctl/runner.py` |
| Scheduler facade | `dagctl/src/dagctl/scheduler.py` |
| State backend (SQLite) | `dagctl/src/dagctl/_state/sqlite.py` |
| Data models | `dagctl/src/dagctl/models.py` |
| Events / console output | `dagctl/src/dagctl/events.py` |
| Dispatcher (k8s path) | `dagctl/src/dagctl/dispatcher.py`, `dagctl/src/dagctl/_k8s/` |
| Executor protocol | `dagctl/src/dagctl/executor.py` |
| SQLMesh executor | `dagctl-sqlmesh/src/dagctl_sqlmesh/executor.py` |
| SQLMesh task graph | `dagctl-sqlmesh/src/dagctl_sqlmesh/graph.py` |
| SQLMesh compat helpers | `dagctl-sqlmesh/src/dagctl_sqlmesh/sqlmesh_compat.py` |
| SQLMesh stats console | `dagctl-sqlmesh/src/dagctl_sqlmesh/console.py` |

> Line numbers reflect the source as of this writing. If a symbol has moved,
> grep for the function name — the call order is stable.
