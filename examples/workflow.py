# /// script
# requires-python = ">=3.11"
# dependencies = ["lumiqot-workflow @ git+https://github.com/lumiqo/lumiqot-workflow-sdk-python.git@main"]
# ///

# /// lumiqot
# name = "competitive-research"
# description = "Compare features of competing products"
# ///

from lumiqot_workflow import agent, parallel, workflow


@workflow
async def main(brief):
    # brief is the JSON value passed to `lumiqot workflow run competitive-research < brief.json` or `workflow submit --input ...`.
    targets = await agent(
        "Enumerate competing products from the research brief. Write one object with "
        "a name field per product. Return zero records if no products qualify.",
        inputs=[brief],
    )
    if not targets.success:
        return targets
    findings = await parallel(
        agent(f"Research the features of {target['name']}. Write one finding per record.", inputs=[target])
        for target in targets.results
    )
    failures = [item for item in findings if not item.success]
    sources = [item.results for item in findings if item.success]
    if failures and not sources:
        return {"failures": failures}
    comparison = await agent(
        "Compare the products using the findings. If there are no findings, report that. "
        "Save files/report.md and write one record with a summary and a files array naming the report.",
        inputs=[brief, *sources],
        profile="claude",  # optional: choose the Worker profile per call (default "codex")
    )
    if not comparison.success:
        return {"comparison": comparison, "failures": failures}
    # Record.read_file(path) returns the attachment as bytes, read from the published
    # repository at the exact artifact commit SHA (no checkout, never the latest branch).
    report = await comparison.results[0].read_file("files/report.md")
    return {"failures": failures,
            "summary": comparison.results[0]["summary"], "report_lines": len(report.decode("utf-8").splitlines())}


if __name__ == "__main__":
    main()
