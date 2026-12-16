# /// script
# requires-python = ">=3.11"
# dependencies = ["lumiqot-workflow @ git+https://github.com/lumiqo/lumiqot-workflow-sdk-python.git@main"]
# ///

# /// lumiqot
# name = "research-loop"
# description = "Improve, verify and promote candidates in a loop"
# repositories = ["lumiqo/jsonlf"]
# ///

from lumiqot_workflow import agent, evaluate, promote, workflow


@workflow
async def main(theme):
    history = []
    for i in range(20):
        candidate = await agent(
            f"Try to improve performance of {theme}",
            inputs=history,
            branch=f"research/trial-{i:03d}",
        )
        if not candidate.success:
            continue
        result = await evaluate(
            job_id=candidate.job_id,
            cwd_repository="lumiqo/jsonlf",
            command=["bash", "benchmark.sh"],
        )
        history.append(result)
        if result.passed:
            published = await promote(candidate_id=result.id, target_branch="main")
            if published.status != "promoted":
                return published
    return history


if __name__ == "__main__":
    main()
