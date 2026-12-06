# /// script
# requires-python = ">=3.11"
# dependencies = ["lumiqot-workflow @ git+https://github.com/lumiqo/lumiqot-workflow-sdk-python.git@main"]
# ///

# /// lumiqot
# name = "report-demo"
# description = "Verify a report published by the Issue Worker"
# repositories = []
# root_types = ["report"]
# root_authors = [1]
# [artifacts]
# report = ["report.md"]
# ///

import asyncio
import logging
import signal

from lumiqot_workflow import script_workflow


def main():
    logging.basicConfig(level=logging.INFO)
    workflow = script_workflow()

    @workflow.on_artifact("report")
    def verify_report(_context, report):
        if not report.read_text("report.md").strip():
            raise ValueError("report.md must contain a report")
        logging.info("Verified report for Issue #%d at %s", report.issue, report.sha)

    async def serve():
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop.set)
        await workflow.run(stop=stop)

    asyncio.run(serve())


if __name__ == "__main__":
    main()
