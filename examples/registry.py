"""All example activities in one registry (used by the docker-compose workers)."""

from minitemporal import ActivityRegistry

from . import bench_activities, order_workflow

registry = ActivityRegistry().include(order_workflow.registry).include(bench_activities.registry)
