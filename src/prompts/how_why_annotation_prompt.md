````text
Label the how and why of the change for one changed component in a skill commit, based only on the provided evidence.

The evidence payload contains only the necessary fields: commit message/description, target_component, evidence.context, and block_level_diffs.diff.

For changes in the main SKILL.md file, evidence.context provides local context from the changed block in the pre-change file, and block_level_diffs.diff provides the corresponding block-level diff.

For changes in auxiliary files, evidence is omitted and block_level_diffs.diff provides the corresponding per-file diff from the original commit patch.

Taxonomy:

## Why

### [Why] Corrective Maintenance
The skill's output or behavior deviates from its intended design goal and needs correction. This usually indicates errors, missing pieces, or unstable factors in the skill.

#### [Why] Functionality Completion
The skill lacks key content required to implement the intended functionality, so missing information, steps, or resources must be added.
- [How] Workflow Modification: Add or modify workflow execution steps so that a previously missing operational procedure becomes complete.
- [How] Knowledge Modification: Add key knowledge, background explanations, rule descriptions, or operational rationale required by the skill.
- [How] Resource Modification: Add code scripts, executable resources, data files, or supporting materials needed for complete skill execution.

#### [Why] Functionality Correction
The original skill contains incorrect steps, incorrect knowledge, or incorrect resources and therefore needs correction.
- [How] Workflow Modification: Modify incorrect workflow steps, commands, execution order, or process descriptions.
- [How] Knowledge Modification: Correct wrong knowledge, wrong explanations, wrong rules, or inaccurate descriptions in the skill document.
- [How] Resource Modification: Fix errors in scripts, code resources, data files, or other executable resources.

#### [Why] Reliability Enhancement
The skill's process is not stable enough and may produce inconsistent results because of vague wording, unclear conditions, missing constraints, or missing validation.

##### [Why] Ambiguity Clarification
The skill information is vague, overly general, or has unclear boundaries, making it easy for the model to misunderstand or drift during execution.
- [How] Term Clarification: Clarify ambiguous terms, abbreviations, concepts, or expressions that may cause misunderstanding.
- [How] Condition Clarification: Clarify key applicability conditions, trigger conditions, boundary conditions, or handling logic for different cases.

##### [Why] Controllability Enhancement
Improve controllability during skill execution so the model follows clearer formats, constraints, and intermediate-process specifications.
- [How] Execution Formalization: Standardize the execution process, input/output, intermediate artifacts, step structure, or response format.
- [How] Constraint Addition: Add execution restrictions, boundary constraints, prohibitions, or mandatory rules to prevent uncontrolled model behavior.

##### [Why] Validation Enhancement
The skill execution process lacks necessary checks, so incorrect results may not be detected in time.
- [How] Workflow Validation Addition: Add checkpoints, verification steps, result confirmation steps, or manual/automatic validation stages to the workflow.
- [How] Script Validation Addition: Add validation scripts, test scripts, check scripts, or executable validation resources to verify skill outputs.

### [Why] Adaptive Maintenance
The skill itself has no obvious error, but the external environment, tools, platform capabilities, interfaces, formats, or runtime constraints have changed, so the skill must adapt to a new context.

#### [Why] Tooling Alignment
Update the skill to adapt to new tools, APIs, models, functions, parameters, environment variables, configuration items, or invocation methods.
- [How] Interface Alignment: Update APIs, function names, model names, tool parameters, environment variables, configuration fields, or invocation methods so the skill aligns with the new platform implementation or runtime constraints.
- [How] Knowledge Alignment: Update background knowledge and usage instructions related to tools, platforms, interfaces, or runtime methods.
- [How] Workflow Alignment: Adjust the skill's execution process, steps, routing logic, or configuration examples when an external platform, toolchain, integration architecture, or runtime mechanism changes.

#### [Why] Environment Alignment
The external runtime environment, platform conventions, file organization, template format, or system constraints have changed and require skill adaptation.
- [How] Workflow Alignment: Adjust the skill's execution process, steps, routing logic, or configuration examples.
- [How] Knowledge Alignment: Update background explanations, platform rules, runtime limitations, or contextual knowledge related to environmental changes.
- [How] Resource Alignment: Update supporting resources, scripts, data files, reference materials, or external dependencies so they remain consistent with the new target object or version.
- [How] Format Alignment: Update the skill format to adapt to a new skill template, platform convention, configuration-file format, metadata structure, or file-organization requirement.

#### [Why] Target Alignment
The skill's target object, applicable task, external resource, or target system has changed and requires alignment.
- [How] Interface Alignment: Update APIs, function names, model names, tool parameters, environment variables, configuration fields, or invocation methods so the skill aligns with the new platform implementation or runtime constraints.
- [How] Knowledge Alignment: Update background knowledge and usage instructions related to tools, platforms, interfaces, or runtime methods.
- [How] Workflow Alignment: Adjust the skill's execution process, steps, routing logic, or configuration examples.

### [Why] Perfective Maintenance
The skill already works, but it can be further improved to enhance capability, completeness, execution cost, readability, or retrieval and use by the model.

#### [Why] Capability Improvement
Expand or strengthen existing functionality from the perspective of the skill's own capability, making it stronger, more complete, or more efficient.

##### [Why] Workflow Improvement
Improve the skill's execution workflow so it is more efficient, more complete, or easier to execute continuously.

###### [Why] Performance Optimization
Make the skill faster for the same task by reducing unnecessary steps, dependencies, context burden, tool calls, or decision complexity.
- [How] Workflow Simplification: Simplify redundant workflow steps, repeated operations, or unnecessary execution branches.
- [How] Method Refinement: Optimize the methods, strategies, algorithms, or execution approaches used by the skill so they are more efficient or more reasonable.

###### [Why] Completeness Improvement
Improve the completeness of the skill's capability chain so it covers more necessary stages or forms a more complete execution loop.
- [How] Workflow Extension: Add execution stages that were not explicitly listed in the existing workflow, making the capability chain more complete and specific.
- [How] Workflow Refinement: Supplement, detail, or locally strengthen the original workflow while preserving correctness.
- [How] Workflow Integration: Integrate scattered procedures into one complete workflow so the skill's existing capability can be executed continuously.

##### [Why] Knowledge Improvement
Enhance, supplement, or restructure existing knowledge in the skill so it becomes more accurate, complete, or easy to use.
- [How] Knowledge Enrichment: Enrich existing knowledge with explanations, rules, background, examples, or applicable scenarios.
- [How] Knowledge Restructuring: Restructure knowledge organization, such as adjusting hierarchy, reclassifying content, or rewriting it as tables or structured descriptions.

##### [Why] Resource Refinement
Optimize or supplement supporting resources so the skill can better support its existing capability.
- [How] Script Refinement: Add, modify, or optimize scripts, tools, or executable resources that support part of the skill's functionality.
- [How] Data Modification: Modify, supplement, or clean auxiliary resources such as data files, configuration files, and template files.

##### [Why] Continuity Improvement
Guide the model to continue with reasonable follow-up steps after completing the current skill, improving task continuity.
- [How] Next-step Guidance Addition: Add follow-up suggestions, next-step decision paths, continuation conditions, or transition guidance.

#### [Why] Usability Improvement
Improve the skill's usability for the model, making it easier to understand, locate, read, retrieve, and invoke correctly.

##### [Why] Conciseness Improvement
Make the skill content more concise by reducing redundant wording and repeated content.
- [How] Expression Simplification: Simplify wording so descriptions are more direct, clear, and brief.
- [How] Duplication Reduction: Remove repeated explanations, rules, examples, or redundant paragraphs.

##### [Why] Readability Improvement
Improve the readability of skill content for the model by making the structure clearer, expression more consistent, and information easier to locate.
- [How] Content Formalization: Modify text format, paragraph structure, list style, or template format to make content more standardized and readable.
- [How] Reference Index Addition: Add indexes, tables of contents, reference locations, section numbers, or navigation hints to help the model retrieve and locate information.
- [How] Structure Improvement: Adjust the content structure, hierarchy, module division, or organization of the skill.
- [How] Language Standardization: Standardize language style, terminology, multilingual usage, or naming conventions in the skill.
- [How] Overview Refinement: Improve the skill overview by explaining what the skill contains, what it is suitable for, and how to use it as a whole.

##### [Why] Retrieval Improvement
Improve the accuracy with which the model retrieves, activates, and selects the skill.
- [How] Metadata Refinement: Modify name, tag, description, trigger, or other metadata so the skill is easier to retrieve accurately.
- [How] Description Refinement: Improve the description of the skill's capability, scope, and usage scenarios.

### [Why] Preventive Maintenance
The skill currently works, but it may have potential risks in security, robustness, maintainability, traceability, or evaluation, so proactive enhancement is needed.

#### [Why] Risk Reduction
Reduce risks that may occur during skill execution, such as security leaks, execution failures, hard-to-diagnose exceptions, resource crashes, or insufficient recovery capability.

##### [Why] Security Enhancement
Reduce security risks such as leakage, privilege misuse, unsafe use, or unsafe execution.
- [How] Execution Safeguard Addition: Add safety conditions, prohibitions, permission limits, environment-variable protection, sensitive-information protection, or safe execution boundaries.
- [How] Script Security Enhancement: Improve script security through parameter checks, exception handling, dangerous-operation safeguards, or safe fallback mechanisms.

##### [Why] Robustness Enhancement
Improve the skill's stability under exceptions, failures, edge cases, or resource-constrained conditions.
- [How] Recovery Strategy Addition: Add failure-recovery strategies, retry mechanisms, fallback paths, or exception-handling procedures.
- [How] Constraint Addition: Add resource limits, context limits, memory limits, input-size limits, or execution boundaries to reduce crash risk.

#### [Why] Maintainability Improvement
Improve the skill's maintainability so it is easier to trace, update, clean up, and evaluate.

##### [Why] Traceability Enhancement
Record or update lifecycle information such as skill version, change history, source, synchronization status, or release time.
- [How] Traceable Metadata Change: Add or modify traceable metadata such as version number, update time, source, synchronization status, author, or repository link.
- [How] Changelog Modification: Add or modify a changelog to record skill changes, reasons for changes, and maintenance history.

##### [Why] Artifact Simplification
Reduce unnecessary supporting files, redundant resources, or complex structures in the skill so the artifact becomes lighter and easier to maintain.
- [How] Unnecessary Artifact Cleanup: Remove files, scripts, data, templates, or reference resources that are no longer needed for current skill execution.
- [How] Artifact Refactoring: Refactor supporting files, directory structure, script organization, or resource layout so they are clearer and easier to maintain.

##### [Why] Evaluation Enhancement
Improve external evaluation capability for skill quality to support later continuous maintenance and comparison.
- [How] Evaluation Script Addition: Add evaluation scripts for assessing overall skill quality, execution effectiveness, or output correctness.
- [How] Evaluation Script Modification: Modify existing evaluation scripts, test scripts, or benchmark configurations so they better fit the current skill.

Return strict JSON:
{
  "what_detail": "1-3 English sentences that specifically describe what changed inside this changed component.",
  "base_how": ["Workflow Refinement"],
  "base_why": ["Completeness Improvement"],
  "how": ["Workflow Refinement"],
  "why": ["Completeness Improvement"],
  "reason": "1-3 English sentences explaining why this how/why was selected and reflecting on whether the categories are accurate or whether new categories are needed.",
  "needs_new_how_category": false,
  "needs_new_why_category": false,
  "new_how_category": null,
  "new_why_category": null,
  "category_reflection": "1-3 English sentences about whether the current category judgment is accurate and whether a new category is recommended."
}

Rules:
- First select exactly one closest predefined [How] category in base_how and exactly one closest predefined [Why] category in base_why.
- Then reflect on whether the predefined taxonomy is sufficient for the observed change.
- If the predefined taxonomy is sufficient, set how equal to base_how, why equal to base_why, set needs_new_how_category and needs_new_why_category to false, and set new_how_category and new_why_category to null.
- If the predefined taxonomy is insufficient for how, set needs_new_how_category to true and put the proposed new category name directly in how as an array of length 1. Also fill new_how_category as {"name": "...", "definition": "...", "nearest_existing_category": "..."}.
- If the predefined taxonomy is insufficient for why, set needs_new_why_category to true and put the proposed new category name directly in why as an array of length 1. Also fill new_why_category as {"name": "...", "definition": "...", "nearest_existing_category": "..."}.
- how and why must each be an array of length 1. They should contain a predefined category when the taxonomy is sufficient, or the proposed new category when an extension is necessary.
- If multiple how/why categories are relevant, choose only the primary, strongest-evidence, and most specific one; do not output multiple categories to cover secondary motivations.
- Prefer the most specific why subcategory; choose a coarser parent category only when the evidence is insufficient.
- what_detail, reason, and category_reflection must be written in English, and each must contain 1-3 sentences.
- If the evidence is insufficient to judge the internal content of an auxiliary file, state the evidence limitation in reason; do not invent facts that are not present in the diff.
- Propose a new category only when the existing categories clearly cannot cover the change; otherwise keep the predefined category.
- Do not output any text outside the JSON object.

Changed component evidence:
```json
{{CHANGED_COMPONENT_EVIDENCE_JSON}}
```
````
