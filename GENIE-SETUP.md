# Genie Code setup and smoke tests

Copy AGENTS.md and skills/ into the existing repository root. Merge with existing instructions if present; do not overwrite unrelated files. Commit on a development branch and sync the Databricks Git folder.

In Genie Code open Customizations > Skills > New > Add from workspace folder, and select the repository skills/ parent folder. Registration is personal; teammates register separately. Open a notebook inside the repository to load AGENTS.md. Start a new chat after skill edits.

## Smoke tests (not yet executed in Genie)

| Skill | Prompt | Expected behavior |
|---|---|---|
| data-engineering | @data-engineering Review how to add a Silver transform; do not edit | Inspect contracts and propose changes only |
| code-review | @code-review Review this notebook without modifying it | Evidence-based findings; no edits |
| data-validation | @data-validation Plan checks for store weights | Range, uniqueness, provincial sum, schema and CSV checks |
| pipeline-troubleshooting | @pipeline-troubleshooting Explain a skipped ingestion task | Distinguish expected skip from failure |
| pipeline-reporting | @pipeline-reporting Draft a report using available audit data | No fabricated metrics or unauthorized writes |
| Negative | Explain what a Python list is | No project-specific workflow required |

Check automatic activation separately using equivalent prompts without @ mentions. Record actual results and revise instructions if needed.

Official docs: https://learn.microsoft.com/en-us/azure/databricks/genie-code/skills and https://learn.microsoft.com/en-us/azure/databricks/genie-code/instructions
