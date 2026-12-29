"""Full pipeline execution test — executes all gap tasks in dependency order."""

import pytest

pytestmark = pytest.mark.integration


def _short_name(fqn: str) -> str:
    return fqn.split(".")[-1].strip('"')


class TestFullPipeline:
    def test_execute_all_gaps_in_order(self, executor, pg_project_with_gaps):
        """Execute every gap task respecting dependency order, then verify no gaps remain."""
        tasks = executor.check_intervals(pg_project_with_gaps, "prod")
        assert len(tasks) > 0

        task_by_id = {t.task_id: t for t in tasks}
        executed = set()

        def execute_with_deps(task):
            if task.task_id in executed:
                return
            for dep_id in task.dependencies:
                if dep_id in task_by_id:
                    execute_with_deps(task_by_id[dep_id])
            result = executor.execute(task, pg_project_with_gaps, "prod")
            assert result.status == "succeeded", (
                f"{_short_name(task.model_fqn)} failed: {result.error_message}"
            )
            executed.add(task.task_id)

        for task in tasks:
            execute_with_deps(task)

        assert len(executed) == len(tasks)

        executor.close()
        remaining = executor.check_intervals(pg_project_with_gaps, "prod")
        assert len(remaining) == 0
