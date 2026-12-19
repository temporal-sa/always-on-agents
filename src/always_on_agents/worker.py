"""One process runs the sample's Workflows and Activities on all three task queues.

Run ``uv run agent-worker`` for the complete sample. Each SDK Worker polls
one queue and registers both task types. ``--queue`` can restrict polling to
a subset for local experiments that share the same application data directory.
Restart the process with that directory intact to try the recovery drills.
"""

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import logging
from collections.abc import Sequence

from temporalio.client import Client
from temporalio.envconfig import ClientConfig
from temporalio.worker import Worker

from .activities.agent import AgentActivities
from .activities.assistant import AssistantActivities
from .activities.assistant_research import AssistantResearchActivities
from .activities.memory import MemoryActivities
from .activities.portfolio import PortfolioActivities
from .activities.research import ResearchActivities
from .activities.sa import SAActivities
from .activities.sa_research import SAResearchActivities
from .activities.workspace import WorkspaceActivities
from .agent.personal import RunTurn, model_turn
from .config import Settings, load_dotenv
from .llm import ModelClient, build_model, verify_model_access
from .store import AppStore
from .workflows.assistant import AssistantWorkflow
from .workflows.assistant_research import AssistantResearchWorkflow
from .workflows.briefing import BriefingTurnWorkflow, ResearchWorkflow
from .workflows.memory import MemoryConsolidationWorkflow
from .workflows.portfolio import PortfolioCheckWorkflow, PortfolioDeliveryWorkflow, PortfolioSummaryWorkflow
from .workflows.sa import WorkloadWorkflow
from .workflows.sa_research import SAResearchWorkflow
from .workflows.session import SessionWorkflow
from .workflows.workspace import WorkspaceLeaseWorkflow, WorkspacePoolWorkflow

WORKFLOWS = [
    WorkloadWorkflow,
    SAResearchWorkflow,
    AssistantWorkflow,
    AssistantResearchWorkflow,
    BriefingTurnWorkflow,
    ResearchWorkflow,
    MemoryConsolidationWorkflow,
    WorkspacePoolWorkflow,
    WorkspaceLeaseWorkflow,
    SessionWorkflow,
    PortfolioCheckWorkflow,
    PortfolioSummaryWorkflow,
    PortfolioDeliveryWorkflow,
]


async def connect() -> Client:
    """Connect using Temporal's standard env vars / TOML profile (works for Temporal Cloud too)."""
    config = ClientConfig.load_client_connect_config()
    config.setdefault("target_host", "localhost:7233")
    return await Client.connect(**config)


def build_workers(
    client: Client,
    settings: Settings,
    queues: Sequence[str],
    executor: concurrent.futures.Executor,
    *,
    model: ModelClient | None = None,
    run_turn: RunTurn | None = None,
) -> list[Worker]:
    """Workers for the given queues. ``model`` lets tests substitute a test double for the model."""
    store = AppStore(settings.data_dir)
    model = build_model(settings, store, model)
    agent = AgentActivities(store, model, client, settings)
    research = ResearchActivities(store, model)
    memory = MemoryActivities(store, model)
    workspace = WorkspaceActivities(store, client, settings.pool_workflow_id)
    portfolio = PortfolioActivities(store, model)
    personal = AssistantActivities(store, run_turn or model_turn(model))
    helper = AssistantResearchActivities(store, model, client, settings)
    accounts = SAActivities(store, client, model)
    activities = [
        accounts.answer,
        accounts.draft_follow_up,
        accounts.deliver,
        *SAResearchActivities(store, client, settings).registered(),
        *personal.registered(),
        helper.collect_evidence,
        helper.synthesize_research,
        helper.verify_research,
        helper.archive_research,
        helper.return_research,
        agent.run_briefing_turn,
        agent.call_model,
        agent.run_tool,
        agent.prepare_report_share,
        agent.deliver_message,
        agent.schedule_wakeup,
        agent.cancel_wakeup,
        agent.wake_session,
        agent.record_interaction,
        research.gather_sources,
        research.summarize_sources,
        memory.prepare_memory_batch,
        memory.publish_memory_revision,
        memory.notify_operator,
        workspace.provision_vm,
        workspace.check_vm_health,
        workspace.destroy_vm,
        workspace.recycle_vm,
        workspace.find_orphans,
        workspace.claim_vm,
        workspace.write_workspace_file,
        workspace.snapshot_workspace,
        workspace.restore_workspace,
        portfolio.prepare_portfolio_check,
        portfolio.assess_portfolio,
        portfolio.save_portfolio_finding,
        portfolio.prepare_portfolio_summary,
        portfolio.deliver_portfolio,
    ]
    # Every queue registers both task types. A caller's task queue determines
    # which Worker receives the task, and all three share the same local store.
    return [
        Worker(client, task_queue=queue, workflows=WORKFLOWS, activities=activities, activity_executor=executor)
        for queue in queues
    ]


async def run(queues: Sequence[str]) -> None:
    settings = Settings.from_env()
    model_name = await verify_model_access(settings)
    client = await connect()
    with concurrent.futures.ThreadPoolExecutor(max_workers=32) as executor:
        workers = build_workers(client, settings, queues, executor)
        logging.info("worker polling %s (model: %s, data: %s)", ", ".join(queues), model_name, settings.data_dir)
        await asyncio.gather(*(w.run() for w in workers))


def main() -> None:
    load_dotenv()
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--queue", action="append", choices=settings.all_queues, help="queue to poll (repeatable; default: all)"
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(run(args.queue or settings.all_queues))


if __name__ == "__main__":
    main()
