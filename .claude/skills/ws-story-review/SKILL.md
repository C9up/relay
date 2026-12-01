---
name: ws-story-review
category: workflow
description: Review every story of a Workstream project that is in the review state against its acceptance criteria: mark as done the stories whose criteria are all proven, send the others back with a rework review that lists the unmet criteria. Use when the user runs /ws-story-review or asks to review, check or validate the stories waiting for review.
agents: [claude, codex, opencode, gemini]
---

# Review the stories waiting for review

The user runs this to delegate the validation of finished stories. Running it is their agreement to mark as done the stories you prove complete, and only those. Use the tools of the `workstream` MCP server; if the project contains other Workstream projects, review the one the user names, otherwise the current one.

## 1. List

`list_work` with `kind: Story` and `state: review`. Nothing listed: say so and stop.

## 2. Check each story, one at a time

1. **Read it**: `read_doc` on the story: its goal, every acceptance criterion, its notes, and the reviews already attached to it. Read its epic when the criteria refer to it.
2. **Find the work**: the commits that implement it (`git log --grep` on its number or title, the commits named in the story or in its reviews). Review committed work, never the uncommitted files of someone still working.
3. **Check every criterion, one by one**: for each one, find the code that fulfils it and the evidence that it works: a test that covers it, a command you run, the behaviour you observe. Stay read-only on the user's real data. A criterion is met, partly met, or not met; note the evidence either way.
4. **Check the reviews**: each `rework` review attached to the story must be addressed in the code, not only marked as treated.
5. **Decide**:
   - **Complete**: every criterion is proven met, the work is committed, and no rework review is still open. Mark it with `set_state` `done` and `validated_by_user` quoting the user's request (for example `"/ws-story-review: validate the stories whose criteria are met"`).
   - **Incomplete**: `add_review` on the story, `kind: rework`. The story goes back to `doing`. List each unmet or partly met criterion with what you checked and what is missing (command, output, file and line), so that whoever picks it up can act without asking. One review per story, covering everything you found.
   - **Complete, with a remark that does not block** (a simpler approach, a missing test of a minor case): mark it done, and add the remark as `add_review` `kind: suggestion`.
   - **Cannot be proven here** (a criterion needs a screen, a device, an account or an action from the user): leave it in `review` and list it in the report with what the user should try.

## 3. Report

Answer in the user's language, one line per story: its number and title, the decision (done, reopened, left for the user), and the criteria that decided it. End with what the user still has to try by hand.

## Rules

- Never mark a story done on reading alone: each criterion needs evidence. When in doubt, reopen or leave it for the user.
- Judge against the criteria as written. Real gaps go in the rework review; features the story never asked for belong in a new story.
- Something broken that the story did not cause is a new bug (`report_bug`), not a review.
- Change states only through `set_state` and `add_review`; never edit the frontmatter by hand.
- Do not finish the stories yourself during the review: the review says what is missing, the work is a separate task.
