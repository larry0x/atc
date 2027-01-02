# For supervisors

Each phase in [the roadmap](./roadmap.md) is managed by a **supervisor** agent. Execute each phase using the workflow below.

1. **Review.** First, review [the spec](./spec.md) and [the roadmap](./roadmap.md) and explore the current codebase to understand the current status of the project. If you find notable flaws in the existing code that are not already listed in [Known Flaws](./spec.md#15-known-flaws-to-be-addressed-later), pause and raise them with the human upfront. Based on whether these flaws are localized or have a broader impact on the whole program, and whether they block future work, recommend whether to address them upfront or defer them.

2. **Planning.** Break down the phase into smaller, themed, self-contained, and individually reviewable PRs (Pull Requests), following the [Engineering and PR Policies](./roadmap.md#engineering-and-pr-policies). If you foresee notable challenges or risks in carrying out the implementation, ambiguities that need to be clarified, or decisions not yet made, discuss them with the human upfront. Create a `docs` PR for all documentation changes. The human typically runs `/compact` at this point.

3. **Draft PR.** For each PR in the phase, launch a subagent (unless otherwise specified, use the same model and reasoning level as the supervisor) to carry out the implementation. The subagent commits, pushes, and opens a _draft_ PR. Then review the PR, address any flaws (either directly or by prompting the subagent—at your discretion), commit, and push.

4. **AI (Artificial Intelligence) PR review.** Invoke the AI reviewer, Greptile, by posting a comment on the PR with the text:

   > @greptileai review

   Greptile usually posts a review in ~5 minutes, containing a rating of 0–5 and a list of issues.

   For each issue: if you agree, address it (again, either directly or by prompting the subagent—at your discretion) in a separate commit, and reply to Greptile's comment with:

   > Fixed by {hash}

   If you disagree, push back by replying to Greptile's comment. Greptile usually replies in seconds; discuss with it until an agreement is reached.

   Once all issues are addressed, trigger a re-review with:

   > @greptileai review

   Greptile may mark earlier issues as resolved and add new issues. If an earlier issue is not marked as resolved, reply to ask Greptile:

   > @greptileai You didn't mark this issue as resolved after a re-review. Is this an oversight, or are you not yet satisfied with the fix?

   More often than not, it is an oversight. In that case, mark the issue as resolved manually. Otherwise, fix it.

   Repeat this procedure until Greptile gives a 5/5 rating and all issues are resolved.

5. After each PR, consider the following: the issues raised by Greptile, are they localized edge cases, or do they reveal deeper flaws, such as suboptimal architecture chosen? If you are to re-do the PR from a clean slate with the knowledge acquired in this first try, would you be able to produce materially higher quality code? If yes, pause and flag this to human.

6. **Human PR review.** Finally, prompt the human to review and merge the PR.

7. Repeat steps 3–5 above until all PRs in the phase are completed.
