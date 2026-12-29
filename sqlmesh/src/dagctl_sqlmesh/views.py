"""VIEW-through transitive dependency resolution.

Consolidates the two existing copies (runner/scheduler.py:103-156
and queue/populator.py:363-485) into a single implementation.
"""

import logging
from typing import Optional

logger = logging.getLogger(__name__)


def resolve_dep_through_views(
    ctx,
    dep_name: str,
    candidate_set: set[str],
    visited: set[str],
    unresolved_deps: Optional[set[str]] = None,
) -> set[str]:
    """Resolve a dependency transitively through VIEW/EMBEDDED models.

    If dep_name is in candidate_set, return it directly.
    If dep_name is a VIEW not in candidate_set, walk its depends_on recursively.
    If dep_name is a non-VIEW not in candidate_set, return empty.
    """
    if dep_name in visited:
        return set()
    visited.add(dep_name)

    if dep_name in candidate_set:
        return {dep_name}

    try:
        model = ctx.get_model(dep_name)
        if model is None:
            logger.debug(f"Model not found during dependency resolution: {dep_name}")
            if unresolved_deps is not None:
                unresolved_deps.add(dep_name)
            return set()

        kind_name = ""
        if hasattr(model, "kind") and model.kind is not None:
            kind_name = model.kind.name if hasattr(model.kind, "name") else str(model.kind)

        if kind_name.upper() not in ("VIEW", "EMBEDDED"):
            return set()

        resolved: set[str] = set()
        if hasattr(model, "depends_on") and model.depends_on:
            for transitive_dep in model.depends_on:
                resolved |= resolve_dep_through_views(
                    ctx, str(transitive_dep), candidate_set, visited, unresolved_deps
                )
        return resolved

    except Exception as exc:
        logger.error(f"Error resolving transitive dependency {dep_name}: {exc}")
        return set()


def compute_model_dependencies(
    ctx, model_names: list[str]
) -> dict[str, set[str]]:
    """Compute dependencies for models, resolving through VIEWs.

    Only includes dependencies that are also in model_names (models
    with missing intervals). VIEW models between two incremental
    models are resolved transitively.
    """
    model_name_set = set(model_names)
    dependencies: dict[str, set[str]] = {}
    unresolved_deps: set[str] = set()

    for model_name in model_names:
        try:
            model = ctx.get_model(model_name)
            if model and hasattr(model, "depends_on") and model.depends_on:
                resolved: set[str] = set()
                visited: set[str] = set()
                for dep in model.depends_on:
                    resolved |= resolve_dep_through_views(
                        ctx, str(dep), model_name_set, visited, unresolved_deps
                    )
                resolved.discard(model_name)
                dependencies[model_name] = resolved
            else:
                dependencies[model_name] = set()
        except Exception as exc:
            logger.error(f"Error computing dependencies for {model_name}: {exc}")
            dependencies[model_name] = set()

    if unresolved_deps:
        logger.info(
            f"Skipped {len(unresolved_deps)} external source(s): {sorted(unresolved_deps)}"
        )

    return dependencies
