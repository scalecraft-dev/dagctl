"""Pipeline wiring layer for `dagctl run`.

The application seam between the CLI and the Runner: it selects a dispatcher and
wires the state backend, scheduler, and Runner together to drive a run.
Deliberately Click-free — config assembly and validation live in config.py, and
the CLI translates the exceptions raised here into user-facing errors.
"""

from .config import ConfigError, ExecutorConfig


def build_dispatcher(config: ExecutorConfig):
    """Construct the K8s dispatcher for k8s mode; return None for in-process."""
    if config.dispatch_mode != "k8s":
        return None
    try:
        # Lazy + guarded: the kubernetes client ships only with the [k8s] extra.
        from ._k8s.jobs import K8sDispatcher
    except ImportError:
        raise ConfigError(
            "K8s dispatch requires the kubernetes package.\n\n"
            "  pip install 'dagctl[k8s]'"
        )
    return K8sDispatcher(config)


def run_pipeline(config: ExecutorConfig, executor_cls, dispatcher, *, once: bool):
    """Wire up the backend/scheduler/runner and execute.

    Returns a RunResult for a single cycle (once=True), or None for the
    continuous daemon (once=False, which blocks until interrupted).
    """
    from pathlib import Path

    from ._state.sqlite import SQLiteBackend
    from .runner import Runner
    from .scheduler import DependencyScheduler

    Path(config.db_path).parent.mkdir(parents=True, exist_ok=True)
    backend = SQLiteBackend(config.db_path)
    runner = Runner(
        executor=executor_cls(),
        scheduler=DependencyScheduler(backend),
        event_handler=config.event_handler,
        config=config,
        dispatcher=dispatcher,
    )
    try:
        if once:
            if config.dispatch_mode == "k8s":
                # run_once_k8s's poll loop is gated on the daemon's _running flag
                # (so run()/SIGINT can stop it). For a one-shot we own the
                # lifecycle, so enable it here — otherwise the loop never runs.
                runner.enable()
                return runner.run_once_k8s()
            return runner.run_once()
        runner.run()
        return None
    finally:
        backend.close()
