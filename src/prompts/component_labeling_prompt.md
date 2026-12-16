````text
Label the Markdown blocks from the main skill file with exactly one Skill Component.

Only label the target blocks listed below. The full document is provided only as context; do not output labels for blocks that are not listed.

Allowed labels:
- metadata.identity: Only identity fields in the opening YAML/frontmatter block, such as name, id, version, author, tags, license, or source.
- metadata.functionality: Only capability-scope sentences in the opening YAML/frontmatter description.
- metadata.trigger condition: Only usage, applicability, selection, or trigger-condition sentences in the opening YAML/frontmatter description.
- workflow.execution: Task execution steps, process organization, ordering, decisions, or concrete operations.
- workflow.verification: Result checks, validation, testing, or acceptance criteria.
- workflow.recovery: Troubleshooting, error handling, fallback strategies, failure modes, retries, guardrails against invalid or unsafe states, common mistakes, debugging instructions, or what to do when something fails.
- workflow.formulation: Input/output formats, schemas, templates, report structures, field definitions, naming conventions, argument/flag specifications, valid/invalid examples, required wrappers, response constraints, or other formal specifications.
- knowledge.internal guide: Background knowledge, domain facts, references, or guidance contained inside the main skill file.

Return strict JSON only. Do not output reasoning, markdown fences, comments, prose, or any text before or after the JSON. The top-level object must contain exactly one key, "labels":
{
  "labels": [
    {
      "block_id": "b0001",
      "component": "workflow",
      "subcomponent": "execution",
      "confidence": 0.0,
      "reason": "a short reason in English"
    }
  ]
}

Rules:
- Each target block must have exactly one label.
- The component field must be one of metadata, workflow, or knowledge; put the finer category in subcomponent.
- Do not output how/why labels.
- The reason field must be written in English.
- Do not output extra top-level keys besides "labels".
- Do not wrap the JSON in ```json fences.
- Frontmatter is parsed at field/sentence granularity.
- For frontmatter description sentences, label capability-scope sentences as metadata.functionality and usage/trigger/applicability sentences as metadata.trigger condition.
- For frontmatter fields such as name, title, id, version, author, tags, license, or source, label them as metadata.identity.
- For frontmatter fields that specify tool or command permissions, such as allowed-tools, label them as workflow.execution because they constrain how the skill can execute.
- Metadata labels are allowed only for blocks whose block_type is frontmatter, frontmatter_field, or frontmatter_description.
- Never label normal Markdown body blocks as metadata, including section_block, compound, paragraph, list, table, or code_fence blocks, even if they contain a title, overview, description, or when-to-use information.
- Use workflow.formulation for output/input formats, schemas, templates, report structures, field definitions, naming conventions, argument/flag specifications, valid/invalid examples, JSON/XML/YAML examples, required wrappers, response constraints, and other formal specifications. This applies even when the block appears inside a workflow step.
- Use workflow.recovery for errors, failures, fallback paths, troubleshooting, retries, debugging instructions, common mistakes, warnings, unsafe cases, guardrails, or instructions for what to do when execution fails.
- Use workflow.verification for checks, tests, validation steps, acceptance criteria, quality gates, or ways to confirm that the result is correct.
- Use workflow.execution when the block tells the agent what to do, what command to run, what tool to use, what implementation pattern to apply, or what operational rule to follow during task execution.
- Use knowledge.internal guide only when the block primarily explains background facts, conceptual knowledge, domain context, references, rationale, or overview material without prescribing an action.
- For non-frontmatter content that describes when to use, route, or select the skill, use knowledge.internal guide.
- External CLI commands, shell commands, API calls, code snippets used as action examples, and tool usage during skill execution should be labeled workflow.execution, not a separate interface category.
- If multiple labels seem applicable, apply this priority: workflow.formulation > workflow.recovery > workflow.verification > workflow.execution > knowledge.internal guide. Metadata still applies only to frontmatter blocks.

Full document:
```markdown
{{FULL_DOCUMENT_MARKDOWN}}
```

Target blocks:
```json
{{TARGET_BLOCKS_JSON}}
```
````
