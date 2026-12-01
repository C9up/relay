---
name: ws-bug-review
category: workflow
description: Review every bug of a Workstream project that is in the review state: check that the fix really works, close the bugs that are fixed, send the others back with a rework review that says what is still wrong. Use when the user runs /ws-bug-review or asks to review, check or close the bugs waiting for review.
agents: [claude, codex, opencode, gemini]
---

# Review the bugs waiting for review

The user runs this to delegate the check of fixed bugs. Running it is their agreement to close the bugs you prove fixed, and only those. Use the tools of the `workstream` MCP server; if the project contains other Workstream projects, review the one the user names, otherwise the current one.

## 1. List

`list_work` with `kind: Bug` and `state: review`. Nothing listed: say so and stop.

## 2. Check each bug, one at a time

1. **Read it**: `read_doc` on the bug: what was observed, what is expected, the steps to reproduce, the fix notes, and the reviews already attached to it.
2. **Read the fix**: `bug_commits` lists the commits of the fix. Read their diff (`git show <hash>`): review committed work, never the uncommitted files of someone still working. No commit, or a commit marked as not found: the fix cannot be checked; that is a rework.
3. **Check the cause, not only the symptom**: does the change address the cause described in the bug? Look for the same mistake elsewhere in the code, cases the fix forgets, and a test that would fail without it.
4. **Prove it**: replay the steps to reproduce, or run the tests and commands that cover the fix. Stay read-only on the user's real data. Note what you ran and what it gave.
5. **Decide**:
   - **Fixed**: the expected behaviour is observed, the fix is committed, and no rework review is still open. Close it with `set_state` `done`, `validated_by_user` quoting the user's request (for example `"/ws-bug-review: close the bugs that are really fixed"`), and the commits if some are missing.
   - **Not fixed, or only partly**: `add_review` on the bug, `kind: rework`. The bug goes back to `doing`. Write the review so that whoever picks it up can act without asking: what you checked, what fails (command, output, file and line), what is still expected. One review per bug, covering everything you found.
   - **Fixed, with a remark that does not block** (a nicer approach, a missing test of a minor case): close it, and add the remark as `add_review` `kind: suggestion`.
   - **Cannot be proven here** (needs a screen, a device, an account or an action from the user): leave it in `review` and list it in the report with what the user should try.

## 3. Report

Answer in the user's language, one line per bug: its number and title, the decision (closed, reopened, left for the user), and the evidence in a few words. End with what the user still has to try by hand.

## Rules

- Never close on reading alone: a bug is closed on evidence. When in doubt, reopen or leave it for the user.
- Report real gaps with the expected behaviour; features that were never asked for belong in a new story, not in a rework.
- Something new and unrelated that is broken is a new bug (`report_bug`), not a review.
- Change states only through `set_state` and `add_review`; never edit the frontmatter by hand.
- Do not fix the bugs yourself during the review: the review says what is wrong, the fix is a separate task.
