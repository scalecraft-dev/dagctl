# `dagctl run` — In-Process Code Path

A step-by-step walkthrough of the in-process `dagctl run --once` path (the local
run method), in execution order. Each step lists the file, the symbol, and the
line to jump to. Read top to bottom.

The spine is two files: `cli.py:104` (`run` command) and `runner.py:46`
(`run_once`). Everything else hangs off the calls in step 15.

---

## Entry & command setup

1. **Process entry** — `main()` calls the Click group.
   - `dagctl/src/dagctl/cli.py` — `main()` :579, group `cli()` :14

2. **The `run` command body.** Decorators/flags are :39–:103; logic starts at the function body.
   - `dagctl/src/dagctl/cli.py` — `run(...)` def :104, body begins :121

3. **Resolve the executor plugin** (entry-point discovery → `SQLMeshExecutor`).
   - `dagctl/src/dagctl/cli.py` — `_resolve_executor()` :517
   - Plugin registration: `dagctl-sqlmesh/pyproject.toml` `[project.entry-points."dagctl.executors"]`
   - Resolves to `dagctl-sqlmesh/src/dagctl_sqlmesh/__init__.py` → `executor.py` class `SQLMeshExecutor` :28

4. **Load `dagctl.yaml` and merge with CLI flags**, then build the config object.
   - `dagctl/src/dagctl/_config_file.py` — `load_config()` :10, `apply_config_to_kwargs()` :34
   - `dagctl/src/dagctl/config.py` — `ExecutorConfig` dataclass :8 (all defaults live here)

5. **Pick the event handler** (console vs json).
   - `dagctl/src/dagctl/cli.py` :139–144
   - `dagctl/src/dagctl/events.py` — `ConsoleEventHandler` :114 / `JSONEventHandler` :80

6. *(Optional)* **`--dry-run` branch** — calls `check_intervals` only, prints the table, returns. Skip if tracing a real run.
   - `dagctl/src/dagctl/cli.py` :191–238

7. **Wire up the run**: open SQLite state, scheduler, executor instance, Runner. (`dispatcher` stays `None` here → in-process.)
   - `dagctl/src/dagctl/cli.py` :240–265
   - `dagctl/src/dagctl/_state/sqlite.py` — `SQLiteBackend.__init__` :9 (schema/DDL is here)
   - `dagctl/src/dagctl/scheduler.py` — `DependencyScheduler.__init__` :11 (thin facade over the backend)
   - `dagctl/src/dagctl/runner.py` — `Runner.__init__` :21 (note :34 — defaults to `InProcessDispatcher`, but the `--once` in-process path below does *not* use it)

8. **Dispatch on `--once`** → `run_once()`.
   - `dagctl/src/dagctl/cli.py` :268–269

---

## The cycle — `runner.run_once()`

Main reference: `dagctl/src/dagctl/runner.py` — `run_once()` :46

9. **Recover stale tasks** from a prior crashed run.
   - `runner.py` :49 → `scheduler.recover_stale()` :72 → `_state/sqlite.py` `recover_stale()` :293

10. **Find missing intervals** (the core query into SQLMesh).
    - `runner.py` :65 → `dagctl-sqlmesh/src/dagctl_sqlmesh/executor.py` `check_intervals()` :70
    - **Build/cache the SQLMesh Context** (loads the project's `config.py`, state connection). This is where a local run touches SQLMesh state.
      - `executor.py` `_get_or_create_context()` :33
    - **Compute the task graph.**
      - `dagctl-sqlmesh/src/dagctl_sqlmesh/graph.py` `TaskGraphBuilder.check_intervals()` :24 → `_get_raw_intervals()` :32 → `_build_task_graph()` :60
    - **SQLMesh interval/env helpers** the graph builder leans on.
      - `dagctl-sqlmesh/src/dagctl_sqlmesh/sqlmesh_compat.py` `check_intervals_for_environment()` :41, `get_environment_state()` :49

11. **Idle shortcut** — if no tasks, return `status="idle"`.
    - `runner.py` :69–73

12. **Assign `run_id`, rebuild tasks with stable IDs and remapped dependencies.**
    - `runner.py` :75–101 → `dagctl/src/dagctl/models.py` `make_task_id()` :64, `IntervalTask` :21

13. **Persist the run** (task rows + dependency edges).
    - `runner.py` :104 → `scheduler.store_run()` :14 → `_state/sqlite.py` `store_run()` :53

14. **Emit `run.started`.**
    - `runner.py` :108 → `events.py` `EventHandler.on_event` :77 (console impl `ConsoleEventHandler.on_event` :120)

15. **Execution loop** (`while True:` at :121).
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

17. **Back in the CLI**: handle the result (`idle` message), close the backend.
    - `dagctl/src/dagctl/cli.py` :269–275

---

## Two things to keep straight while reading

- **In-process `--once` bypasses the dispatcher.** Step 15 calls `executor.execute()`
  directly. `dagctl/src/dagctl/dispatcher.py` (`InProcessDispatcher` :37,
  `batch_tasks` :77) and the whole `_k8s/` tree are only exercised by the **k8s**
  path — `runner.py` `run_once_k8s()` :257 (reached via `cli.py` :269 when
  `dispatch_mode == "k8s"`). Read those only if you care about the K8s fan-out.

- **Continuous mode** (no `--once`) wraps `run_once()` in a poll loop with health
  server + optional leader election: `runner.py` `run()` :453. The per-cycle logic
  is identical to the above.

---

## Quick reference — file map

| Layer | File |
|-------|------|
| CLI / command wiring | `dagctl/src/dagctl/cli.py` |
| Config (defaults) | `dagctl/src/dagctl/config.py` |
| Config (`dagctl.yaml` merge) | `dagctl/src/dagctl/_config_file.py` |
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
