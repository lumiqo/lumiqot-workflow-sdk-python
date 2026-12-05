"""A root plan starts two review tasks. The complete review batch starts a summary."""

import asyncio
import logging
import os
import signal

from lumiqot_workflow import Gitea, Task, Workflow


def main():
    logging.basicConfig(level=logging.INFO)
    gitea = Gitea(
        host=os.environ["GITEA_URL"],
        login=os.environ["GITEA_LOGIN"],
        task_repo=os.environ["TASK_REPO"],
        task_repo_id=int(os.environ["TASK_REPO_ID"]),
        artifact_repo=os.environ["ARTIFACT_REPO"],
        artifact_repo_id=int(os.environ["ARTIFACT_REPO_ID"]),
        artifact_identity=os.environ["ARTIFACT_IDENTITY"],
        definition_sha=os.environ["DEFINITION_SHA"],
    )
    workflow = Workflow(
        "review-demo", database=os.environ["WORKFLOW_DB"], gitea=gitea,
        root_types={"plan"}, root_authors={int(os.environ["ROOT_AUTHOR_ID"])},
        artifact_paths={"plan": ["plan.md"], "review": ["review.md"], "summary": ["summary.md"]},
    )

    @workflow.on_artifact("plan")
    def start_reviews(ctx, plan):
        if not plan.read_text("plan.md").strip():
            raise ValueError("plan.md must contain a plan")
        ctx.create_issues("review", [
            Task("correctness", "Review correctness",
                 "Review the plan for correctness. Write review.md to the artifact directory."),
            Task("operations", "Review operations",
                 "Review operability. Write review.md to the artifact directory."),
        ], inputs=[plan])

    @workflow.on_all_artifacts("review")
    def summarize(ctx, reviews):
        ctx.create_issues("summary", [
            Task("summary", "Summarize reviews",
                 "Summarize the verified reviews. Write summary.md to the artifact directory."),
        ], inputs=reviews)

    async def serve():
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        await workflow.run(stop=stop)

    asyncio.run(serve())


if __name__ == "__main__":
    main()
