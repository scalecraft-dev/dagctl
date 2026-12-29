"""Console/JSON rendering for CLI command output.

Keeps presentation logic out of the command handlers in cli.py. Each function
takes already-resolved data and writes to stdout via click.echo.
"""

import json

import click

from .models import IntervalTask, TaskState


def render_dry_run(tasks: list[IntervalTask]) -> None:
    """Print the models and missing intervals that a real run would execute."""
    if not tasks:
        click.echo("No missing intervals found.")
        return

    # Group intervals by model.
    model_intervals: dict[str, list[IntervalTask]] = {}
    for t in tasks:
        model_intervals.setdefault(t.model_fqn, []).append(t)

    # Map each model to the upstream models it depends on (cross-model deps only).
    task_to_model = {t.task_id: t.model_fqn for t in tasks}
    model_upstream: dict[str, set[str]] = {}
    for t in tasks:
        upstream = {
            dep_model
            for dep_tid in t.dependencies
            if (dep_model := task_to_model.get(dep_tid)) and dep_model != t.model_fqn
        }
        model_upstream.setdefault(t.model_fqn, set()).update(upstream)

    click.echo(f"\nDry run: {len(tasks)} tasks across {len(model_intervals)} models\n")
    click.echo(f"{'Model':<45} {'Missing Intervals':<20} Depends On")
    click.echo("-" * 90)

    for model_fqn in sorted(model_intervals):
        count = len(model_intervals[model_fqn])
        upstream = model_upstream.get(model_fqn, set())
        if upstream:
            dep_parts = []
            for up in sorted(upstream):
                up_count = len(model_intervals.get(up, []))
                dep_parts.append(f"{up} ({up_count} task{'s' if up_count != 1 else ''})")
            dep_str = ", ".join(dep_parts)
        else:
            dep_str = "-"
        click.echo(f"{model_fqn:<45} {count:<20} {dep_str}")

    click.echo()


def render_status(
    run_id: str,
    summary: dict[TaskState, int],
    tasks: list[IntervalTask],
    output_format: str,
) -> None:
    """Print a one-line summary of the most recent run (console or JSON)."""
    summary_dict = {state.value: count for state, count in summary.items()}
    total = sum(summary_dict.values())
    succeeded = summary_dict.get("succeeded", 0)
    failed = summary_dict.get("failed", 0)
    running = summary_dict.get("running", 0)
    pending = summary_dict.get("pending", 0)

    running_models = [t.model_fqn for t in tasks if t.state == TaskState.RUNNING]

    if output_format == "json":
        click.echo(
            json.dumps(
                {
                    "run_id": run_id,
                    "total_tasks": total,
                    "summary": summary_dict,
                    "running_models": running_models,
                },
                indent=2,
            )
        )
        return

    click.echo(f"Run {run_id[:12]}...: ", nl=False)

    if running > 0:
        models_str = ", ".join(running_models[:3])
        if len(running_models) > 3:
            models_str += f" +{len(running_models) - 3} more"
        click.echo(
            f"{succeeded}/{total} tasks complete, {running} running ({models_str}), "
            f"{failed} failed"
        )
    elif pending > 0:
        click.echo(f"{succeeded}/{total} tasks complete, {pending} pending, {failed} failed")
    else:
        status_label = "completed" if failed == 0 else "completed with failures"
        click.echo(f"{status_label}: {succeeded} succeeded, {failed} failed")


def render_task_logs(task: IntervalTask, namespace: str) -> None:
    """Print logs for a single task: pod logs for K8s, recorded state otherwise."""
    click.echo(f"--- {task.model_fqn} [{task.task_id[:12]}] state={task.state.value} ---")

    if not task.job_name:
        click.echo("  (in-process execution — no pod logs available)")
        if task.state.value == "failed" and task.error_message:
            click.echo(f"  Error: {task.error_message}")
        click.echo()
        return

    try:
        # Lazy + guarded: the kubernetes client ships only with the [k8s] extra.
        from ._k8s.logs import fetch_logs_for_job
    except ImportError:
        click.echo(f"  job_name={task.job_name} (install 'dagctl[k8s]' to fetch pod logs)")
        click.echo()
        return

    log_text = fetch_logs_for_job(task.job_name, namespace)
    if log_text:
        click.echo(log_text)
    else:
        # No pod: it was cleaned up, or the Job was never accepted by the cluster.
        click.echo("  (pod logs unavailable — the pod no longer exists or never started)")
    if task.state.value == "failed" and task.error_message:
        click.echo(f"  Error: {task.error_message}")
    click.echo()
