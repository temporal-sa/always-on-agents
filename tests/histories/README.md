# Historical replay fixtures

These histories were captured from unmodified commit `7c7118c` using the
deterministic test model and an isolated local Temporal server. They contain
synthetic test data, with no API credentials or external model calls.
Worker hostnames in metadata are replaced with `reference-test-worker`;
Workflow events, payloads, and command ordering are preserved.

- `session.json`: share approval, a joined message, approval decision, and close.
- `memory.json`: preparation and publication of the session's source interaction.
- `workspace.json`: claim, restore, local file edit, snapshot, and release.

`test_history_compatibility.py` replays these original execution records against
the current Workflow code. Keep them unchanged when modifying Workflow commands;
regenerating them with new code would stop testing compatibility with this version.
