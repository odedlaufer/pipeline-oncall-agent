"""orchestrator-mcp: read-only run, log and definition tools for the agent (PRD tool catalog).

rerun_task needs a signed approval token (SAFE-3) and is added with the approval flow in Phase 4.
"""

from __future__ import annotations

import os
from typing import Annotated

from mcp.server.mcpserver import MCPServer
from pydantic import Field

from mcp_servers.common.calls import CallSink, stderr_sink
from mcp_servers.common.platform import LAB_C
from mcp_servers.common.redaction import Redactor
from mcp_servers.common.tools import READ_ONLY, ToolRunner
from mcp_servers.orchestrator.adapters import (
    MAX_RUNS,
    AirflowAdapter,
    Orchestrator,
    OrchestratorError,
)

NAME = "orchestrator-mcp"
INSTRUCTIONS = (
    "Read-only access to the orchestrator (Airflow): recent runs, one run's task states, "
    "a task try's log, and the pipeline's tasks and source code. A pipeline is an Airflow DAG or a "
    "Prefect flow."
)
Pipeline = Annotated[str, Field(description="Airflow DAG id or Prefect flow name", max_length=250)]
RunId = Annotated[str, Field(description="Run id, e.g. from the alert", max_length=250)]


def build_server(
    orchestrator: Orchestrator,
    redactor: Redactor,
    sink: CallSink = stderr_sink,
    default_pipeline: str = LAB_C.pipeline,
) -> MCPServer:
    server = MCPServer(NAME, instructions=INSTRUCTIONS)
    call = ToolRunner(NAME, redactor, sink, failures=(OrchestratorError,)).call

    @server.tool(
        description="Recent runs of a pipeline, newest first, optionally only those in one state.",
        annotations=READ_ONLY,
        structured_output=False,
    )
    def list_runs(
        pipeline: Pipeline = default_pipeline,
        limit: Annotated[int, Field(description="Runs to return", ge=1, le=MAX_RUNS)] = 10,
        state: Annotated[
            str | None, Field(description="queued, running, success or failed", max_length=20)
        ] = None,
    ) -> str:
        args = {"pipeline": pipeline, "limit": limit, "state": state}
        return call("list_runs", args, lambda: orchestrator.list_runs(pipeline, limit, state))

    @server.tool(
        description=(
            "One run: its state and times, and every task's state, try number, duration and pool."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def get_run(run_id: RunId, pipeline: Pipeline = default_pipeline) -> str:
        args = {"pipeline": pipeline, "run_id": run_id}
        return call("get_run", args, lambda: orchestrator.get_run(pipeline, run_id))

    @server.tool(
        description=(
            "The log of one task try in a run, shortened (exceptions as type: value). Defaults to "
            "the task's latest try."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def get_task_log(
        run_id: RunId,
        task_id: Annotated[str, Field(description="Task id", max_length=250)],
        try_number: Annotated[int | None, Field(description="Try number", ge=1, le=100)] = None,
        pipeline: Pipeline = default_pipeline,
    ) -> str:
        args = {
            "pipeline": pipeline,
            "run_id": run_id,
            "task_id": task_id,
            "try_number": try_number,
        }
        return call(
            "get_task_log",
            args,
            lambda: orchestrator.get_task_log(pipeline, run_id, task_id, try_number),
        )

    @server.tool(
        description=(
            "The pipeline's tasks (operator, downstream tasks, retries, pool, timeout) and its "
            "source code."
        ),
        annotations=READ_ONLY,
        structured_output=False,
    )
    def get_dag_or_flow_definition(pipeline: Pipeline = default_pipeline) -> str:
        return call(
            "get_dag_or_flow_definition",
            {"pipeline": pipeline},
            lambda: orchestrator.get_definition(pipeline),
        )

    return server


def main() -> None:
    adapter = AirflowAdapter(
        url=os.environ.get("AIRFLOW_URL", "http://localhost:58080"),
        username=os.environ.get("AIRFLOW_VIEWER_USER", "oncall_viewer"),
        password=os.environ["AIRFLOW_VIEWER_PASSWORD"],
        pipelines=frozenset(os.environ.get("ORCHESTRATOR_PIPELINES", LAB_C.pipeline).split(",")),
    )
    build_server(adapter, Redactor.from_env()).run("stdio")


if __name__ == "__main__":
    main()
