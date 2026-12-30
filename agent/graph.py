"""The investigation as a LangGraph graph (PRD section 5, FR-AG1).

    triage -> gather -> hypothesise <-> test -> decide (-> repair) -> report

State is checkpointed after every node. Any node that reaches a limit (SAFE-6) sends the run
straight to report, which escalates with what was found so far.
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any, Literal, Protocol, TypedDict

import yaml
from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from pydantic import ValidationError

from agent import answers, checks, prompts
from agent.evidence import Evidence, found_nothing, label, render, shorten, shows_a_cause
from agent.schemas import Finding, Report, Usage
from agent.tools import Toolbox
from gateway.client import GatewayTimeout, PromptTooLong, Reply
from mcp_servers.common.platform import LAB_C, Platform

ROUTING = Path("gateway/routing.yaml")
MIN_CONFIDENCE = 0.5  # FR-AG4
MAX_ROUNDS = 2  # of hypothesise and test
MAX_DIFFS = 3
EVIDENCE_CHARS = 12_000  # per prompt
SHORTER = (1.0, 0.6, 0.35)  # shares of it tried in turn when the model counts too many tokens

Step = Literal["triage", "hypothesise", "test", "decide"]
STEPS: tuple[Step, ...] = ("triage", "hypothesise", "test", "decide")


class ChatModel(Protocol):
    def chat(
        self,
        model: str,
        messages: list[dict[str, str]],
        schema: dict[str, Any],
        seed: int,
        timeout_s: float | None = None,
    ) -> Reply: ...


@dataclass(frozen=True)
class Limits:
    """Per investigation (PRD section 5)."""

    tool_calls: int = 25
    seconds: float = 600
    tokens: int = 60_000


class LimitReached(RuntimeError):
    pass


class State(TypedDict, total=False):
    alert: dict[str, Any]
    seed: int
    usage: dict[str, Any]
    evidence: list[Evidence]
    symptom: str
    failed_asset: str
    hypotheses: list[dict[str, Any]]
    rounds: int
    finding: dict[str, Any] | None
    invalid: dict[str, str] | None  # the last invalid answer and what is wrong with it
    escalate: str | None
    report: dict[str, Any]


def routes(profile: str = "local", path: Path = ROUTING) -> dict[str, str]:
    """The model of every step (FR-AG6)."""
    found = yaml.safe_load(path.read_text())[profile]
    return {step: str(found[step]) for step in STEPS}


class _Work:
    """One node's calls: numbers the evidence and keeps the usage within the limits."""

    def __init__(self, agent: Investigator, state: State) -> None:
        self._agent = agent
        self.state = state
        self.evidence = list(state.get("evidence", []))
        self.usage = Usage(**state.get("usage", {}))

    def _check_limits(self) -> None:
        used, limits = self.usage, self._agent.limits
        if used.seconds >= limits.seconds:
            raise LimitReached(f"time limit of {limits.seconds:.0f} s reached")
        if used.tokens >= limits.tokens:
            raise LimitReached(f"model budget of {limits.tokens} tokens reached")

    async def tool(self, name: str, **arguments: Any) -> Evidence:
        """Calls a tool once: the same call again returns the first result."""
        for item in self.evidence:
            if (item["tool"], item["arguments"]) == (name, arguments):
                return item
        self._check_limits()
        if self.usage.tool_calls >= self._agent.limits.tool_calls:
            raise LimitReached(f"limit of {self._agent.limits.tool_calls} tool calls reached")
        start = time.monotonic()
        result = await self._agent.tools.call(name, arguments)
        self.usage.seconds += time.monotonic() - start
        self.usage.tool_calls += 1
        item = Evidence(
            id=f"E{len(self.evidence) + 1}",
            tool=name,
            arguments=arguments,
            ok=result.ok,
            empty=found_nothing(name, result),
            text=shorten(name, result),
            notes=list(result.notes),
        )
        self.evidence.append(item)
        return item

    async def ask(
        self, step: Step, task: str, schema: dict[str, Any], follow_up: list[dict[str, str]]
    ) -> Reply:
        """One model call with the evidence, cut further if the model finds it too long."""
        full = min(len(render(self.evidence, EVIDENCE_CHARS)), EVIDENCE_CHARS)
        for share in SHORTER:
            self._check_limits()
            user = "\n\n".join(
                [
                    f"## Alert\n{json.dumps(self.state['alert'], separators=(',', ':'))}",
                    f"## Tool results\n{render(self.evidence, int(full * share))}",
                    *self._so_far(),
                    f"## Task\n{task}",
                ]
            )
            messages = [
                {"role": "system", "content": prompts.system()},
                {"role": "user", "content": user},
                *follow_up,
            ]
            try:
                reply = await asyncio.to_thread(
                    self._agent.model.chat,
                    self._agent.models[step],
                    messages,
                    schema,
                    self.state["seed"],
                    self._agent.limits.seconds - self.usage.seconds,
                )
            except PromptTooLong as e:
                self.usage.model_calls += 1
                self.usage.tokens += e.tokens
                continue
            except GatewayTimeout as e:
                raise LimitReached(f"the model did not answer in time: {e}") from e
            self.usage.model_calls += 1
            self.usage.tokens += reply.prompt_tokens + reply.completion_tokens
            self.usage.seconds += reply.seconds
            self.usage.max_prompt_tokens = max(self.usage.max_prompt_tokens, reply.prompt_tokens)
            return reply
        raise LimitReached("the evidence does not fit the model's context")

    def _so_far(self) -> list[str]:
        blocks = []
        if self.state.get("symptom"):
            blocks.append(f"## Symptom\n{self.state['symptom']}")
        if self.state.get("hypotheses"):
            listed = "\n".join(answers.describe(h) for h in self.state["hypotheses"])
            blocks.append(f"## Candidate causes so far\n{listed}")
        return blocks


def _day(run: str) -> str:
    return date.fromisoformat(run[:10]).isoformat()


class Investigator:
    """The graph's nodes, with the tools, models and limits they work with."""

    def __init__(
        self,
        tools: Toolbox,
        model: ChatModel,
        models: dict[str, str] | None = None,
        limits: Limits | None = None,
        hypotheses: bool = True,
        platform: Platform = LAB_C,
    ) -> None:
        """hypotheses=False decides right after gathering, to measure what the testing adds."""
        self.hypotheses = hypotheses
        self.platform = platform
        self.tools = tools
        self.model = model
        self.models = models or routes()
        self.limits = limits or Limits()

    def _done(self, work: _Work, **update: Any) -> dict[str, Any]:
        return {"evidence": work.evidence, "usage": work.usage.model_dump(), **update}

    async def triage(self, state: State) -> dict[str, Any]:
        work = _Work(self, state)
        alert = state["alert"]
        try:
            failed = alert.get("failed_tasks") or [None]
            where = {"task_id": failed[0]} if failed[0] else {}
            await work.tool("get_error_context", run_id=alert["run_id"], **where)
            reply = await work.ask("triage", prompts.prompt("triage"), answers.TRIAGE, [])
        except LimitReached as e:
            return self._done(work, escalate=str(e))
        symptom, asset = answers.parse_triage(reply)
        return self._done(work, symptom=symptom, failed_asset=asset)

    async def gather(self, state: State) -> dict[str, Any]:
        """The PRD's fixed list: run history, recent changes, schema, quality and lineage; and
        the failed table's columns, so that a check in SQL can name them."""
        work = _Work(self, state)
        alert = state["alert"]
        day = _day(alert["logical_date"])
        try:
            runs = await work.tool("list_runs", pipeline=alert["dag_id"], limit=5)
            good = answers.last_good_run(runs["text"], before=day)
            since = {"since": good.started} if good else {}
            commits = await work.tool("recent_commits", **since)
            if commits["ok"]:
                for commit in answers.commit_ids(commits["text"])[:MAX_DIFFS]:
                    await work.tool("get_diff", commit=commit)
            if good:
                for table in self.platform.schema_history:
                    await work.tool("compare_schema", table=table, t1=good.day, t2=day)
            if self.platform.quarantine_table:
                await work.tool("get_quarantine_stats", day=day)
            if checks.arguments("get_check_results", state.get("failed_asset", "")):
                asset = state["failed_asset"]
                lineage = await work.tool("upstream", asset=asset)
                if not lineage["ok"] and (known := answers.closest_asset(asset, lineage["text"])):
                    asset = known
                    lineage = await work.tool("upstream", asset=asset)
                if lineage["ok"]:
                    await work.tool("get_check_results", asset=asset)
                    await work.tool("describe_table", table=asset)
        except LimitReached as e:
            return self._done(work, escalate=str(e))
        return self._done(work)

    async def hypothesise(self, state: State) -> dict[str, Any]:
        work = _Work(self, state)
        known = state.get("hypotheses", [])
        menu = checks.menu(self.platform)
        task = prompts.prompt("hypothesise", categories=prompts.categories(), checks=menu)
        if known:
            task += "\n\nThe candidates so far were not confirmed: list better or more exact ones."
        try:
            reply = await work.ask("hypothesise", task, answers.HYPOTHESES, [])
        except LimitReached as e:
            return self._done(work, escalate=str(e))
        new = answers.new_only(known, answers.parse_hypotheses(reply, first=len(known) + 1))
        return self._done(work, hypotheses=[*known, *new], rounds=state.get("rounds", 0) + 1)

    async def test(self, state: State) -> dict[str, Any]:
        """Runs the check of every untested hypothesis, then has all of them judged."""
        work = _Work(self, state)
        hypotheses = [dict(h) for h in state["hypotheses"]]
        try:
            for h in hypotheses:
                arguments = checks.arguments(h["check"], h["check_argument"])
                if h["verdict"] or arguments is None:
                    continue
                h["checked_by"] = (await work.tool(h["check"], **arguments))["id"]
            work.state = {**state, "hypotheses": hypotheses}
            schema = answers.verdicts([h["id"] for h in hypotheses])
            reply = await work.ask("test", prompts.prompt("test"), schema, [])
        except LimitReached as e:
            return self._done(work, hypotheses=hypotheses, escalate=str(e))
        failed = {e["id"] for e in work.evidence if not e["ok"]}
        return self._done(work, hypotheses=answers.judge(hypotheses, reply, failed))

    async def _decide(self, state: State, follow_up: list[dict[str, str]]) -> dict[str, Any]:
        """The finding for the best-supported candidate. The model writes it up or rejects it, but
        does not switch to another one that did worse in the tests."""
        work = _Work(self, state)
        top = answers.best(state.get("hypotheses", []))
        allowed = [top["category"]] if top else list(prompts.CATEGORIES)
        task = prompts.prompt(
            "decide",
            candidate=f"{top['id']}: {top['cause']}" if top else "none; use the evidence alone",
            categories=prompts.categories(allowed),
            insufficient=prompts.INSUFFICIENT,
        )
        ids = [e["id"] for e in work.evidence if e["ok"]]
        if not ids:
            return self._done(work, escalate="every lookup failed, so nothing could be checked")
        try:
            reply = await work.ask("decide", task, answers.decision(ids, allowed), follow_up)
        except LimitReached as e:
            return self._done(work, escalate=str(e))
        try:
            finding = answers.parse_decision(reply, ids, allowed)
        except (ValidationError, ValueError) as e:
            error = str(e)[:500]
            return self._done(work, invalid={"answer": reply.content, "error": error})
        return self._done(work, finding=finding.model_dump(mode="json"), invalid=None)

    async def decide(self, state: State) -> dict[str, Any]:
        return await self._decide(state, [])

    async def repair(self, state: State) -> dict[str, Any]:
        """The one repair attempt (FR-AG2)."""
        invalid = state["invalid"]
        if invalid is None:
            raise ValueError("nothing to repair")
        update = await self._decide(
            state,
            [
                {"role": "assistant", "content": invalid["answer"]},
                {"role": "user", "content": prompts.prompt("repair", error=invalid["error"])},
            ],
        )
        if update.get("invalid"):
            update["escalate"] = "the model gave no valid finding, also after one repair"
        return update

    async def report(self, state: State) -> dict[str, Any]:
        """Applies the rules on claims and abstention; no model call."""
        evidence = state.get("evidence", [])
        ids = {e["id"] for e in evidence if e["ok"]}
        solid = {e["id"] for e in evidence if shows_a_cause(e)}
        hypotheses = state.get("hypotheses", [])
        reason, dropped = state.get("escalate"), 0
        status: Literal["finding", "abstained", "escalated"]
        if reason or not state.get("finding"):
            reason = reason or "no finding was reached"
            status, finding = "escalated", answers.partial(reason, hypotheses)
        else:
            finding = Finding.model_validate(state["finding"])
            kept = answers.cited(finding.claims, ids)
            dropped = len(finding.claims) - len(kept)
            finding = finding.model_copy(update={"claims": kept})
            reason = answers.why_abstain(finding, hypotheses, solid, MIN_CONFIDENCE)
            status = "abstained" if reason else "finding"
            if reason:
                finding = finding.model_copy(
                    update={"abstain": True, "category": None, "location": None}
                )
        report = Report(
            status=status,
            reason=reason,
            finding=finding,
            checked=[label(e) for e in evidence],
            evidence={e["id"]: e["text"] for e in evidence},
            hypotheses=hypotheses,
            dropped_claims=dropped,
            usage=Usage(**state.get("usage", {})),
            prompt_version=prompts.version(),
            models=self.models,
        )
        return {"report": report.model_dump(mode="json")}


def _unless_escalated(following: str) -> Any:
    return lambda state: "report" if state.get("escalate") else following


def _after_hypotheses(state: State) -> str:
    if state.get("escalate"):
        return "report"
    # Nothing new to test, or not a single valid hypothesis: decide on what there is.
    return "test" if any(not h["verdict"] for h in state["hypotheses"]) else "decide"


def _after_test(state: State) -> str:
    if state.get("escalate"):
        return "report"
    settled = any(
        h["verdict"] == "supports" and h["confidence"] >= MIN_CONFIDENCE
        for h in state["hypotheses"]
    )
    return "decide" if settled or state["rounds"] >= MAX_ROUNDS else "hypothesise"


def _after_decision(state: State) -> str:
    return "repair" if state.get("invalid") and not state.get("escalate") else "report"


Graph = CompiledStateGraph[State, None, State, State]


def build(agent: Investigator, checkpointer: BaseCheckpointSaver[Any] | None = None) -> Graph:
    graph = StateGraph(State)
    graph.add_node("triage", agent.triage)
    graph.add_node("gather", agent.gather)
    graph.add_node("hypothesise", agent.hypothesise)
    graph.add_node("test", agent.test)
    graph.add_node("decide", agent.decide)
    graph.add_node("repair", agent.repair)
    graph.add_node("report", agent.report)
    graph.add_edge(START, "triage")
    graph.add_conditional_edges("triage", _unless_escalated("gather"), ["gather", "report"])
    after_gather = "hypothesise" if agent.hypotheses else "decide"
    graph.add_conditional_edges("gather", _unless_escalated(after_gather), [after_gather, "report"])
    graph.add_conditional_edges("hypothesise", _after_hypotheses, ["test", "decide", "report"])
    graph.add_conditional_edges("test", _after_test, ["hypothesise", "decide", "report"])
    graph.add_conditional_edges("decide", _after_decision, ["repair", "report"])
    graph.add_edge("repair", "report")
    graph.add_edge("report", END)
    return graph.compile(checkpointer=checkpointer or InMemorySaver())


async def next_step(
    agent: Investigator, thread_id: str, checkpointer: BaseCheckpointSaver[Any]
) -> str | None:
    """Where an interrupted investigation continues; None when it has not begun or is done."""
    state = await build(agent, checkpointer).aget_state({"configurable": {"thread_id": thread_id}})
    return state.next[0] if state.next else None


async def investigate(
    agent: Investigator,
    alert: dict[str, Any],
    thread_id: str,
    seed: int = 1,
    checkpointer: BaseCheckpointSaver[Any] | None = None,
) -> Report:
    """Runs the investigation, or continues it when the checkpointer already knows the thread."""
    graph = build(agent, checkpointer)
    config: RunnableConfig = {"configurable": {"thread_id": thread_id}}
    known = (await graph.aget_state(config)).values
    start: State | None = None if known else {"alert": alert, "seed": seed}
    final = await graph.ainvoke(start, config, durability="sync")
    return Report.model_validate(final["report"])
