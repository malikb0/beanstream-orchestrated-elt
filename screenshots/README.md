# Screenshots — BeanStream Orchestrated ELT

This is the capture plan for P04. **No screenshots exist yet.** Images are captured only after the orchestrator and the parity gate are verified in Task 9.

## 🎬 What story each shot should tell

Every image is an argument, not decoration. Before capturing, write down the one claim the shot must support and why a reviewer should trust it.

| Planned file | The one claim it must prove | Why a reviewer should trust it |
|---|---|---|
| `01-dagster-lineage.png` | The graph shows `dbt_build → export_marts → bq_load → parity_gate → notify`, with the notifier behind the gate. | It is a live Dagster graph, so the arrows are the real dependency definitions, not a drawing; the gate's position shows a failed parity cannot reach `notify`. |
| `02-successful-run.png` | The UI shows one end-to-end run with all five assets materialised and a readable run ID. | It shows the run state the orchestrator recorded, so the run ID can be matched to the logs and the notification record. |
| `03-parity-gate.png` | The gate output shows 6/6 KPIs, 5/5 counts, four orphan checks at 0, and five duplicate-PK checks at 0. | It is the real gate output, so the numbers can be checked against the parity file and the inherited targets instead of taken on faith. |
| `04-retry-failure.png` | The run shows the injected failure retrying as configured, ending in `FAILURE`, followed by a clean recovery run. | It shows the attempt count and final status the orchestrator produced, which is the honest proof that retries and hard data failures behave differently. |

No shot is captured before the matching task gate passes and the build is verified. A staged, mocked, or edited result is not evidence; capture the real screen or skip the image.

## 🖼️ Planned images

| File | Must show | Must not show | Capture after |
|---|---|---|---|
| `01-dagster-lineage.png` | The five-asset graph in dependency order: `dbt_build → export_marts → bq_load → parity_gate → notify` | Project ID, tokens, personal email, local path | Task 8 complete, Task 9 review |
| `02-successful-run.png` | A successful run with five materializations and a readable run ID | Credentials, project ID, account details | A verified end-to-end run |
| `03-parity-gate.png` | The parity output: 6/6 KPIs, 5/5 counts, four orphan checks at 0, five duplicate-PK checks at 0 | Baseline file edits, invented values, project ID | Task 6 accepted |
| `04-retry-failure.png` | The injected failure, retries, final `FAILURE`, and the following clean run | Faked retries, fabricated timestamps, secrets | Task 7 accepted |

## 📋 Capture contract

- Use the real Dagster UI or real terminal output. Do not draw a mockup.
- Crop to the relevant panel; remove bookmarks, browser tabs, desktop clutter, and notifications.
- Redact the cloud project ID, account email, tokens, job IDs that expose a project, and local absolute paths.
- Put terminal evidence in a fenced code block in the README or case study; a screenshot is for the UI and run state.
- Record the date, command or page, what is shown, and the caption in this file after capture.
- Re-capture when the asset graph, schedule, or parity result changes.
- Never commit a placeholder, a stale image, or an image edited to add a result that was not on screen.

## ✅ Current status

| Item | Status |
|---|---|
| Images committed | None |
| Capture plan | This file |
| Allowed to capture | Only after the matching task gate passes and the build is verified |
| Provenance record | To be added after each real capture |

## 🔗 Related

- [README](../README.md) — the evidence map and pending table.
- [STATUS](../STATUS.md) — the authoritative project state.
- [Operator guide](../docs/guide.md) — the run commands that produce the evidence.
