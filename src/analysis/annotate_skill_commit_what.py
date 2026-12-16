#!/usr/bin/env python3

from __future__ import annotations

import argparse
import concurrent.futures as futures
import difflib
import hashlib
import json
import os
import re
import sqlite3
import threading
import time
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from openai import OpenAI
from rich.console import Console
from rich.progress import (
    BarColumn,
    DownloadColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_VERSIONS_INPUT = (
    DATA_ROOT
    / "filtered-skill-commit-file-versions"
    / "filtered_skill_dir_commit_file_versions.jsonl"
)
DEFAULT_CACHE_DB = (
    DATA_ROOT
    / "filtered-skill-commit-file-versions"
    / "skill_commit_what_annotation_cache.sqlite"
)
DEFAULT_OUTPUT = (
    DATA_ROOT
    / "filtered-skill-commit-file-versions"
    / "filtered_skill_dir_commit_what_annotations.jsonl"
)
DEFAULT_STATS_OUTPUT = DEFAULT_OUTPUT.with_suffix(".stats.json")
DEFAULT_RAW_PATCHES_INPUT = DATA_ROOT / "skill_dir_commit_patches.jsonl"
DEFAULT_AUX_PATCH_CACHE_DB = (
    DATA_ROOT
    / "filtered-skill-commit-file-versions"
    / "skill_commit_auxiliary_patch_cache.sqlite"
)
DEFAULT_MODEL = "minimax-m2.5"
DEFAULT_BASE_URL = "http://localhost:26060/v1"
DEFAULT_MAX_DOC_CHARS = 500_000
DEFAULT_MAX_BLOCK_CHARS = None
DEFAULT_MAX_PATCH_CHARS = 20_000
DEFAULT_MAX_AUX_PATCH_TOTAL_CHARS = 60_000
DEFAULT_MAX_BLOCK_DIFF_CHARS = 12_000
DEFAULT_SKILL_SNIPPET_CHARS = 1_000
DEFAULT_MAX_BATCH_BLOCKS = 40
DEFAULT_MAX_WORKERS = 4
DEFAULT_WRITE_BATCH_SIZE = 20
BLOCK_LABEL_PROMPT_VERSION = "block_label_en_v9_minimax_boundaries"
HOW_WHY_PROMPT_VERSION = "single_how_why_en_v9"
THREAD_LOCAL = threading.local()
CACHE_WRITE_LOCK = threading.Lock()
TOKEN_USAGE_STAGES = ("what_block_label", "how_why")
TOKEN_USAGE_FIELDS = (
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "reasoning_tokens",
)
EXCLUDED_MAIN_STATUS_PAIRS = {
    ("not_found", "not_found"),
    ("no_parent", "ok"),
    ("no_parent", "not_found"),
}

try:
    from classify_skill_commit_changes import DEFAULT_API_KEY as LEGACY_DEFAULT_API_KEY
except Exception:
    LEGACY_DEFAULT_API_KEY = ""


def is_local_base_url(base_url: str) -> bool:
    normalized = base_url.lower()
    return "localhost" in normalized or "127.0.0.1" in normalized


def is_deepseek_base_url(base_url: str) -> bool:
    return "api.deepseek.com" in base_url.lower()


def default_api_key_for_base_url(base_url: str) -> str:
    shared_key = os.environ.get("OPENAI_API_KEY") or os.environ.get("VLLM_API_KEY")
    if shared_key:
        return shared_key
    if is_local_base_url(base_url):
        return "EMPTY"
    if is_deepseek_base_url(base_url):
        return os.environ.get("DEEPSEEK_API_KEY") or LEGACY_DEFAULT_API_KEY or "EMPTY"
    return os.environ.get("DEEPSEEK_API_KEY") or LEGACY_DEFAULT_API_KEY or "EMPTY"


DEFAULT_API_KEY = default_api_key_for_base_url(DEFAULT_BASE_URL)

SKILL_COMPONENTS = {
    "metadata": {
        "subcomponents": ["identity", "functionality", "trigger condition"],
        "description": "Metadata in the main skill file, such as name, capability description, and trigger/routing conditions.",
    },
    "workflow": {
        "subcomponents": ["execution", "verification", "recovery", "formulation"],
        "description": "Task procedures, verification, recovery, input/output specifications, and templates in the main skill file.",
    },
    "knowledge": {
        "subcomponents": ["internal guide"],
        "description": "Facts, domain knowledge, background information, or internal guidance in the main skill file.",
    },
}

COMPONENT_TAXONOMY = {
    **SKILL_COMPONENTS,
    "knowledge": {
        "subcomponents": ["internal guide", "complement guide"],
        "description": "Knowledge in the main skill file or supplementary guide documents referenced by the skill.",
    },
    "resources": {
        "subcomponents": ["code script", "data file"],
        "description": "Auxiliary scripts, executable resources, data files, configuration, templates, schemas, or supporting artifacts.",
    },
    "others": {
        "subcomponents": [None],
        "description": "Auxiliary files that are not code scripts, data files, or complement guides.",
    },
}

AUX_MARKDOWN_EXTENSIONS = {".md", ".mdx", ".rst", ".adoc"}
CODE_EXTENSIONS = {
    ".py",
    ".js",
    ".jsx",
    ".ts",
    ".tsx",
    ".mjs",
    ".cjs",
    ".sh",
    ".bash",
    ".zsh",
    ".fish",
    ".rb",
    ".go",
    ".rs",
    ".java",
    ".kt",
    ".kts",
    ".cs",
    ".cpp",
    ".cc",
    ".c",
    ".h",
    ".hpp",
    ".php",
    ".swift",
    ".scala",
    ".r",
    ".pl",
    ".lua",
    ".sql",
    ".ipynb",
}
DATA_EXTENSIONS = {
    ".json",
    ".jsonl",
    ".yaml",
    ".yml",
    ".toml",
    ".ini",
    ".cfg",
    ".conf",
    ".csv",
    ".tsv",
    ".xml",
    ".html",
    ".css",
    ".scss",
    ".less",
    ".txt",
    ".jinja",
    ".j2",
    ".tmpl",
    ".template",
    ".schema",
    ".lock",
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".svg",
    ".webp",
    ".pdf",
    ".parquet",
    ".sqlite",
    ".db",
}

HOW_CATEGORIES = [
    "Workflow Modification",
    "Knowledge Modification",
    "Resource Modification",
    "Term Clarification",
    "Condition Clarification",
    "Execution Formalization",
    "Constraint Addition",
    "Workflow Validation Addition",
    "Script Validation Addition",
    "Interface Alignment",
    "Knowledge Alignment",
    "Workflow Alignment",
    "Resource Alignment",
    "Format Alignment",
    "Workflow Simplification",
    "Method Refinement",
    "Workflow Extension",
    "Workflow Refinement",
    "Workflow Integration",
    "Knowledge Enrichment",
    "Knowledge Restructuring",
    "Script Refinement",
    "Data Modification",
    "Next-step Guidance Addition",
    "Expression Simplification",
    "Duplication Reduction",
    "Content Formalization",
    "Reference Index Addition",
    "Structure Improvement",
    "Language Standardization",
    "Overview Refinement",
    "Metadata Refinement",
    "Description Refinement",
    "Execution Safeguard Addition",
    "Script Security Enhancement",
    "Recovery Strategy Addition",
    "Traceable Metadata Change",
    "Changelog Modification",
    "Unnecessary Artifact Cleanup",
    "Artifact Refactoring",
    "Evaluation Script Addition",
    "Evaluation Script Modification",
]

WHY_CATEGORIES = [
    "Corrective Maintenance",
    "Functionality Completion",
    "Functionality Correction",
    "Reliability Enhancement",
    "Ambiguity Clarification",
    "Controllability Enhancement",
    "Validation Enhancement",
    "Adaptive Maintenance",
    "Tooling Alignment",
    "Environment Alignment",
    "Target Alignment",
    "Perfective Maintenance",
    "Capability Improvement",
    "Workflow Improvement",
    "Performance Optimization",
    "Completeness Improvement",
    "Knowledge Improvement",
    "Resource Refinement",
    "Continuity Improvement",
    "Usability Improvement",
    "Conciseness Improvement",
    "Readability Improvement",
    "Retrieval Improvement",
    "Preventive Maintenance",
    "Risk Reduction",
    "Security Enhancement",
    "Robustness Enhancement",
    "Maintainability Improvement",
    "Traceability Enhancement",
    "Artifact Simplification",
    "Evaluation Enhancement",
]

HOW_CATEGORY_SET = set(HOW_CATEGORIES)
WHY_CATEGORY_SET = set(WHY_CATEGORIES)
HOW_CATEGORY_ALIASES = {category.casefold(): category for category in HOW_CATEGORIES}
WHY_CATEGORY_ALIASES = {category.casefold(): category for category in WHY_CATEGORIES}

HOW_WHY_TAXONOMY_PROMPT = """## Why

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
"""


@dataclass(frozen=True)
class Block:
    block_id: str
    block_type: str
    line_start: int
    line_end: int
    heading_path: tuple[str, ...]
    text: str


@dataclass(frozen=True)
class BlockLabel:
    component: str
    subcomponent: str | None
    confidence: float | None = None
    reason: str | None = None


@dataclass(frozen=True)
class AuxPatchKey:
    repo_name: str
    default_branch: str
    skill_dir_path: str
    commit_sha: str
    filename: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Annotate which Skill Components changed for filtered skill-dir commits. "
            "This stage labels what changed, not how/why."
        )
    )
    parser.add_argument(
        "--versions-input",
        type=Path,
        default=DEFAULT_VERSIONS_INPUT,
        help=f"JSONL from collect_filtered_skill_commit_file_versions.py. Default: {DEFAULT_VERSIONS_INPUT}.",
    )
    parser.add_argument(
        "--target-skill-dirs-input",
        type=Path,
        help=(
            "Optional JSONL whitelist of skill directories to annotate. Rows must contain "
            "repo_name or github_full_name plus skill_dir_path; default_branch is used when present."
        ),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"What annotation JSONL output. Existing rows are used as cache. Default: {DEFAULT_OUTPUT}.",
    )
    parser.add_argument(
        "--cache-db",
        type=Path,
        default=DEFAULT_CACHE_DB,
        help=f"SQLite cache for block labels. Default: {DEFAULT_CACHE_DB}.",
    )
    parser.add_argument(
        "--stats-output",
        type=Path,
        default=DEFAULT_STATS_OUTPUT,
        help=f"Stats JSON output. Default: {DEFAULT_STATS_OUTPUT}.",
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help=f"Model name for block component labeling. Default: {DEFAULT_MODEL}.",
    )
    parser.add_argument(
        "--base-url",
        default=os.environ.get("OPENAI_BASE_URL", DEFAULT_BASE_URL),
        help=f"OpenAI-compatible base URL. Default: {DEFAULT_BASE_URL}.",
    )
    parser.add_argument(
        "--api-key",
        default=None,
        help=(
            "API key. Defaults to OPENAI_API_KEY, VLLM_API_KEY, DEEPSEEK_API_KEY, "
            "the legacy analysis script key, or EMPTY for local OpenAI-compatible servers."
        ),
    )
    parser.add_argument(
        "--label-mode",
        choices=("model", "heuristic"),
        default="model",
        help="Use model labels or deterministic heading heuristics. Default: model.",
    )
    parser.add_argument(
        "--max-doc-chars",
        type=int,
        default=DEFAULT_MAX_DOC_CHARS,
        help=f"Maximum full document chars included in each block-label prompt. Default: {DEFAULT_MAX_DOC_CHARS}.",
    )
    parser.add_argument(
        "--max-block-chars",
        type=int,
        default=DEFAULT_MAX_BLOCK_CHARS,
        help="Maximum chars per block included in model prompt. Default: unlimited.",
    )
    parser.add_argument(
        "--max-batch-blocks",
        type=int,
        default=DEFAULT_MAX_BATCH_BLOCKS,
        help=f"Maximum target blocks per model prompt. Default: {DEFAULT_MAX_BATCH_BLOCKS}.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        help="Optional input row scan limit for testing.",
    )
    parser.add_argument(
        "--limit-skill-dirs",
        type=int,
        help=(
            "Optional number of distinct skill_dir entries to run. "
            "Selection is deterministic in input order after exclusion filters."
        ),
    )
    parser.add_argument(
        "--limit-commits-per-skill",
        type=int,
        help="Optional maximum commit rows to annotate per selected skill_dir.",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=DEFAULT_MAX_WORKERS,
        help=f"Concurrent commit workers. Default: {DEFAULT_MAX_WORKERS}.",
    )
    parser.add_argument(
        "--write-batch-size",
        type=int,
        default=DEFAULT_WRITE_BATCH_SIZE,
        help=f"Main-thread output append batch size. Default: {DEFAULT_WRITE_BATCH_SIZE}.",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=0.0,
        help="Optional sleep seconds after model calls. Default: 0.",
    )
    parser.add_argument(
        "--request-timeout",
        type=float,
        default=120.0,
        help="Per-request model timeout in seconds. Default: 120.",
    )
    parser.add_argument(
        "--annotate-how-why",
        action="store_true",
        help="Also annotate maintenance how/why for each changed component.",
    )
    parser.add_argument(
        "--how-why-mode",
        choices=("model", "heuristic"),
        default="model",
        help="Use model or deterministic fallback for how/why annotation. Default: model.",
    )
    parser.add_argument(
        "--raw-patches-input",
        type=Path,
        default=DEFAULT_RAW_PATCHES_INPUT,
        help=f"Raw skill_dir_commit_patches.jsonl used to extract auxiliary diffs. Default: {DEFAULT_RAW_PATCHES_INPUT}.",
    )
    parser.add_argument(
        "--aux-patch-cache-db",
        type=Path,
        default=DEFAULT_AUX_PATCH_CACHE_DB,
        help=f"SQLite cache for auxiliary per-file patches. Default: {DEFAULT_AUX_PATCH_CACHE_DB}.",
    )
    parser.add_argument(
        "--skip-aux-patch-cache-build",
        action="store_true",
        help="Do not scan raw patches to populate the auxiliary patch cache before how/why annotation.",
    )
    parser.add_argument(
        "--max-patch-chars",
        type=int,
        default=DEFAULT_MAX_PATCH_CHARS,
        help=f"Maximum chars from each auxiliary diff included in how/why prompts. Default: {DEFAULT_MAX_PATCH_CHARS}.",
    )
    parser.add_argument(
        "--max-aux-patch-total-chars",
        type=int,
        default=DEFAULT_MAX_AUX_PATCH_TOTAL_CHARS,
        help=(
            "Maximum total chars from all auxiliary diffs included in one how/why prompt. "
            f"Default: {DEFAULT_MAX_AUX_PATCH_TOTAL_CHARS}."
        ),
    )
    parser.add_argument(
        "--max-block-diff-chars",
        type=int,
        default=DEFAULT_MAX_BLOCK_DIFF_CHARS,
        help=(
            "Maximum chars from each SKILL.md block-level diff "
            f"included in how/why prompts. Default: {DEFAULT_MAX_BLOCK_DIFF_CHARS}."
        ),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ignore existing output rows and re-annotate selected commits.",
    )
    parser.add_argument(
        "--overwrite-output",
        action="store_true",
        help="Delete output and stats files before running. The label cache DB is kept.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Load rows and report counts without processing annotations.",
    )
    parser.add_argument(
        "--no-progress",
        action="store_true",
        help="Disable rich progress bars.",
    )
    args = parser.parse_args()
    if args.api_key is None:
        args.api_key = default_api_key_for_base_url(args.base_url)
    return args


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def run_id_from_iso(value: str) -> str:
    return (
        value.replace("+00:00", "Z")
        .replace(":", "")
        .replace("-", "")
        .replace(".", "_")
    )


def read_jsonl(path: Path) -> Iterable[dict[str, Any]]:
    if not path.exists():
        raise SystemExit(f"Input JSONL does not exist: {path}")
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                raise SystemExit(f"{path}:{line_number}: invalid JSON: {exc}") from exc
            if not isinstance(payload, dict):
                raise SystemExit(f"{path}:{line_number}: expected JSON object")
            yield payload


def append_jsonl_many(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True))
            handle.write("\n")


def write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    with temp_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")
    temp_path.replace(path)


def commit_key(row: dict[str, Any]) -> str:
    repo_name = str(row.get("repo_name") or row.get("github_full_name") or "")
    default_branch = str(row.get("default_branch") or "")
    skill_dir_path = str(row.get("skill_dir_path") or "")
    commit_sha = str(row.get("commit_sha") or "")
    if not repo_name or not commit_sha:
        return ""
    return "\t".join((repo_name, default_branch, skill_dir_path, commit_sha))


def skill_dir_key_from_commit_key(key: str) -> tuple[str, str, str] | None:
    parts = key.split("\t")
    if len(parts) != 4:
        return None
    repo_name, default_branch, skill_dir_path, _commit_sha = parts
    if not repo_name:
        return None
    return repo_name, default_branch, skill_dir_path


def skill_dir_key(row: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(row.get("repo_name") or row.get("github_full_name") or ""),
        str(row.get("default_branch") or ""),
        str(row.get("skill_dir_path") or ""),
    )


def load_target_skill_dir_filter(path: Path | None) -> dict[str, Any] | None:
    if path is None:
        return None
    exact_keys: set[tuple[str, str, str]] = set()
    branchless_keys: set[tuple[str, str]] = set()
    for row in read_jsonl(path):
        repo_name = str(row.get("repo_name") or row.get("github_full_name") or "")
        if not repo_name:
            continue
        default_branch = str(row.get("default_branch") or "")
        skill_dir_path = str(row.get("skill_dir_path") or "")
        if default_branch:
            exact_keys.add((repo_name, default_branch, skill_dir_path))
        branchless_keys.add((repo_name, skill_dir_path))
    return {
        "path": str(path),
        "exact_keys": exact_keys,
        "branchless_keys": branchless_keys,
        "target_skill_dirs": len(branchless_keys),
    }


def matches_target_skill_dir_filter(
    row: dict[str, Any],
    target_filter: dict[str, Any] | None,
) -> bool:
    if target_filter is None:
        return True
    repo_name, default_branch, skill_dir_path = skill_dir_key(row)
    if (repo_name, default_branch, skill_dir_path) in target_filter["exact_keys"]:
        return True
    return (repo_name, skill_dir_path) in target_filter["branchless_keys"]


def existing_output_keys(path: Path) -> set[str]:
    if not path.exists():
        return set()
    keys: set[str] = set()
    for row in read_jsonl(path):
        key = commit_key(row)
        if key:
            keys.add(key)
    return keys


RETRYABLE_STATUS_VALUES = {"error", "missing", "error_fallback"}


def normalized_status(value: Any) -> str:
    text = str(value or "missing").strip().lower()
    return text or "missing"


def existing_row_needs_retry(row: dict[str, Any], *, annotate_how_why: bool) -> bool:
    if normalized_status(row.get("what_status")) in RETRYABLE_STATUS_VALUES:
        return True
    if not annotate_how_why:
        return False

    if normalized_status(row.get("how_why_status")) in RETRYABLE_STATUS_VALUES:
        return True

    for component in row.get("changed_components") or []:
        if not isinstance(component, dict):
            continue
        if (
            "how_why_status" in component
            and normalized_status(component.get("how_why_status")) in RETRYABLE_STATUS_VALUES
        ):
            return True
        if not component.get("how") or not component.get("why"):
            return True
    return False


def prepare_existing_output_for_resume(
    path: Path,
    *,
    annotate_how_why: bool,
    dry_run: bool,
) -> tuple[set[str], dict[str, Any]]:
    stats = {
        "existing_output_rows": 0,
        "existing_completed_rows": 0,
        "existing_completed_keys": 0,
        "retryable_existing_rows": 0,
        "retryable_existing_keys": 0,
        "existing_rows_without_key": 0,
        "retryable_backup": None,
        "output_compacted_for_retry": False,
    }
    if not path.exists():
        return set(), stats

    skip_keys: set[str] = set()
    retryable_keys: set[str] = set()
    temp_path = path.with_suffix(path.suffix + ".retry-tmp")
    retryable_path = path.with_suffix(path.suffix + f".retryable.{run_id_from_iso(iso_now())}.jsonl")

    for row in read_jsonl(path):
        stats["existing_output_rows"] += 1
        key = commit_key(row)
        if not key:
            stats["existing_rows_without_key"] += 1

        if existing_row_needs_retry(row, annotate_how_why=annotate_how_why):
            stats["retryable_existing_rows"] += 1
            if key:
                retryable_keys.add(key)
            continue

        stats["existing_completed_rows"] += 1
        if key:
            skip_keys.add(key)

    stats["existing_completed_keys"] = len(skip_keys)
    stats["retryable_existing_keys"] = len(retryable_keys)

    if stats["retryable_existing_rows"] and not dry_run:
        path.parent.mkdir(parents=True, exist_ok=True)
        with temp_path.open("w", encoding="utf-8") as handle:
            with retryable_path.open("w", encoding="utf-8") as retryable_handle:
                for row in read_jsonl(path):
                    target = (
                        retryable_handle
                        if existing_row_needs_retry(row, annotate_how_why=annotate_how_why)
                        else handle
                    )
                    target.write(json.dumps(row, ensure_ascii=False, sort_keys=True))
                    target.write("\n")
        temp_path.replace(path)
        stats["retryable_backup"] = str(retryable_path)
        stats["output_compacted_for_retry"] = True

    return skip_keys, stats


def count_jsonl_rows(path: Path, *, limit: int | None = None) -> int:
    count = 0
    with path.open("rb") as handle:
        for count, _ in enumerate(handle, start=1):
            if limit is not None and count >= limit:
                break
    return count


def truncate_text(text: str, max_chars: int) -> str:
    if len(text) <= max_chars:
        return text
    marker = "\n\n[... truncated ...]\n\n"
    if max_chars <= len(marker):
        return marker[:max_chars]
    content_chars = max_chars - len(marker)
    head_chars = content_chars // 2
    tail_chars = content_chars - head_chars
    return text[:head_chars] + marker + text[-tail_chars:]


def snippet(text: str, max_chars: int = 500) -> str:
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) <= max_chars:
        return text
    return text[: max_chars - 3] + "..."


def content_hash(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def json_hash(payload: object) -> str:
    data = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return content_hash(data)


def _object_value(obj: Any, key: str) -> Any:
    if obj is None:
        return None
    if isinstance(obj, dict):
        return obj.get(key)
    return getattr(obj, key, None)


def _int_token(value: Any) -> int:
    if isinstance(value, bool):
        return 0
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value)
    return 0


def token_usage_from_response(response: Any) -> dict[str, int]:
    usage = _object_value(response, "usage")
    input_tokens = _int_token(_object_value(usage, "prompt_tokens"))
    if not input_tokens:
        input_tokens = _int_token(_object_value(usage, "input_tokens"))
    output_tokens = _int_token(_object_value(usage, "completion_tokens"))
    if not output_tokens:
        output_tokens = _int_token(_object_value(usage, "output_tokens"))
    total_tokens = _int_token(_object_value(usage, "total_tokens"))
    if not total_tokens:
        total_tokens = input_tokens + output_tokens

    completion_details = _object_value(usage, "completion_tokens_details")
    output_details = _object_value(usage, "output_tokens_details")
    reasoning_tokens = _int_token(_object_value(completion_details, "reasoning_tokens"))
    if not reasoning_tokens:
        reasoning_tokens = _int_token(_object_value(output_details, "reasoning_tokens"))

    return {
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "total_tokens": total_tokens,
        "reasoning_tokens": reasoning_tokens,
    }


def new_stage_token_usage() -> dict[str, Any]:
    usage: dict[str, Any] = {field: 0 for field in TOKEN_USAGE_FIELDS}
    usage["model_calls"] = 0
    usage["cached_items"] = 0
    return usage


def new_token_usage() -> dict[str, Any]:
    usage: dict[str, Any] = {field: 0 for field in TOKEN_USAGE_FIELDS}
    usage["model_calls"] = 0
    usage["cached_items"] = 0
    usage["by_stage"] = {stage: new_stage_token_usage() for stage in TOKEN_USAGE_STAGES}
    return usage


def add_model_token_usage(total: dict[str, Any], stage: str, usage: dict[str, int]) -> None:
    stage_usage = total["by_stage"].setdefault(stage, new_stage_token_usage())
    for field in TOKEN_USAGE_FIELDS:
        value = _int_token(usage.get(field))
        total[field] += value
        stage_usage[field] += value
    total["model_calls"] += 1
    stage_usage["model_calls"] += 1


def add_cached_token_item(total: dict[str, Any], stage: str, count: int = 1) -> None:
    if count <= 0:
        return
    stage_usage = total["by_stage"].setdefault(stage, new_stage_token_usage())
    total["cached_items"] += count
    stage_usage["cached_items"] += count


def merge_token_usage(total: dict[str, Any], other: dict[str, Any] | None) -> None:
    if not isinstance(other, dict):
        return
    for field in (*TOKEN_USAGE_FIELDS, "model_calls", "cached_items"):
        total[field] += _int_token(other.get(field))
    by_stage = other.get("by_stage")
    if not isinstance(by_stage, dict):
        return
    for stage, stage_other in by_stage.items():
        if not isinstance(stage_other, dict):
            continue
        stage_total = total["by_stage"].setdefault(stage, new_stage_token_usage())
        for field in (*TOKEN_USAGE_FIELDS, "model_calls", "cached_items"):
            stage_total[field] += _int_token(stage_other.get(field))


def normalize_path(value: Any) -> str:
    path = str(value or "").strip().strip("/")
    return "" if path == "." else path


def open_cache_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS block_labels (
            content_sha256 TEXT NOT NULL,
            block_id TEXT NOT NULL,
            component TEXT NOT NULL,
            subcomponent TEXT,
            confidence REAL,
            reason TEXT,
            raw_json TEXT NOT NULL,
            labeled_at TEXT NOT NULL,
            PRIMARY KEY (content_sha256, block_id)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS how_why_annotations (
            input_sha256 TEXT PRIMARY KEY,
            annotation_json TEXT NOT NULL,
            raw_json TEXT NOT NULL,
            annotated_at TEXT NOT NULL
        )
        """
    )
    conn.commit()
    return conn


def cache_get_labels(conn: sqlite3.Connection, content_sha: str) -> dict[str, BlockLabel]:
    labels: dict[str, BlockLabel] = {}
    cursor = conn.execute(
        """
        SELECT block_id, component, subcomponent, confidence, reason
        FROM block_labels
        WHERE content_sha256 = ?
        """,
        (content_sha,),
    )
    for row in cursor:
        labels[row["block_id"]] = BlockLabel(
            component=row["component"],
            subcomponent=row["subcomponent"],
            confidence=row["confidence"],
            reason=row["reason"],
        )
    return labels


def cache_put_labels(
    conn: sqlite3.Connection,
    content_sha: str,
    labels: dict[str, BlockLabel],
    raw_by_block: dict[str, dict[str, Any]],
) -> None:
    rows = []
    now = iso_now()
    for block_id, label in labels.items():
        rows.append(
            (
                content_sha,
                block_id,
                label.component,
                label.subcomponent,
                label.confidence,
                label.reason,
                json.dumps(raw_by_block.get(block_id, {}), ensure_ascii=False, sort_keys=True),
                now,
            )
        )
    with CACHE_WRITE_LOCK:
        conn.executemany(
            """
            INSERT INTO block_labels (
                content_sha256, block_id, component, subcomponent, confidence,
                reason, raw_json, labeled_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(content_sha256, block_id) DO UPDATE SET
                component = excluded.component,
                subcomponent = excluded.subcomponent,
                confidence = excluded.confidence,
                reason = excluded.reason,
                raw_json = excluded.raw_json,
                labeled_at = excluded.labeled_at
            """,
            rows,
        )
        conn.commit()


def cache_get_how_why(conn: sqlite3.Connection, input_sha: str) -> dict[str, Any] | None:
    row = conn.execute(
        """
        SELECT annotation_json
        FROM how_why_annotations
        WHERE input_sha256 = ?
        """,
        (input_sha,),
    ).fetchone()
    if row is None:
        return None
    try:
        payload = json.loads(row["annotation_json"])
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


def cache_put_how_why(
    conn: sqlite3.Connection,
    input_sha: str,
    annotation: dict[str, Any],
    raw_payload: dict[str, Any],
) -> None:
    with CACHE_WRITE_LOCK:
        conn.execute(
            """
            INSERT INTO how_why_annotations (
                input_sha256, annotation_json, raw_json, annotated_at
            )
            VALUES (?, ?, ?, ?)
            ON CONFLICT(input_sha256) DO UPDATE SET
                annotation_json = excluded.annotation_json,
                raw_json = excluded.raw_json,
                annotated_at = excluded.annotated_at
            """,
            (
                input_sha,
                json.dumps(annotation, ensure_ascii=False, sort_keys=True),
                json.dumps(raw_payload, ensure_ascii=False, sort_keys=True),
                iso_now(),
            ),
        )
        conn.commit()


def open_aux_patch_cache_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS aux_file_patches (
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            skill_dir_path TEXT NOT NULL,
            commit_sha TEXT NOT NULL,
            filename TEXT NOT NULL,
            status TEXT,
            additions INTEGER,
            deletions INTEGER,
            changes INTEGER,
            patch_present INTEGER NOT NULL,
            patch_missing_reason TEXT,
            patch_format TEXT,
            patch TEXT,
            patch_sha256 TEXT,
            patch_truncated INTEGER NOT NULL DEFAULT 0,
            source TEXT NOT NULL,
            cached_at TEXT NOT NULL,
            PRIMARY KEY (
                repo_name, default_branch, skill_dir_path, commit_sha, filename
            )
        )
        """
    )
    conn.commit()
    return conn


def aux_patch_cache_get(conn: sqlite3.Connection, key: AuxPatchKey) -> dict[str, Any] | None:
    row = conn.execute(
        """
        SELECT *
        FROM aux_file_patches
        WHERE repo_name = ?
          AND default_branch = ?
          AND skill_dir_path = ?
          AND commit_sha = ?
          AND filename = ?
        """,
        (
            key.repo_name,
            key.default_branch,
            key.skill_dir_path,
            key.commit_sha,
            key.filename,
        ),
    ).fetchone()
    if row is None:
        return None
    return {
        "status": row["status"],
        "additions": row["additions"],
        "deletions": row["deletions"],
        "changes": row["changes"],
        "patch_present": bool(row["patch_present"]),
        "patch_missing_reason": row["patch_missing_reason"],
        "patch_format": row["patch_format"],
        "patch": row["patch"],
        "patch_sha256": row["patch_sha256"],
        "patch_truncated": bool(row["patch_truncated"]),
        "source": row["source"],
    }


def aux_patch_cache_put_many(
    conn: sqlite3.Connection,
    rows: list[tuple[AuxPatchKey, dict[str, Any]]],
) -> None:
    if not rows:
        return
    now = iso_now()
    conn.executemany(
        """
        INSERT INTO aux_file_patches (
            repo_name, default_branch, skill_dir_path, commit_sha, filename,
            status, additions, deletions, changes, patch_present,
            patch_missing_reason, patch_format, patch, patch_sha256,
            patch_truncated, source, cached_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name, default_branch, skill_dir_path, commit_sha, filename)
        DO UPDATE SET
            status = excluded.status,
            additions = excluded.additions,
            deletions = excluded.deletions,
            changes = excluded.changes,
            patch_present = excluded.patch_present,
            patch_missing_reason = excluded.patch_missing_reason,
            patch_format = excluded.patch_format,
            patch = excluded.patch,
            patch_sha256 = excluded.patch_sha256,
            patch_truncated = excluded.patch_truncated,
            source = excluded.source,
            cached_at = excluded.cached_at
        """,
        [
            (
                key.repo_name,
                key.default_branch,
                key.skill_dir_path,
                key.commit_sha,
                key.filename,
                patch_row.get("status"),
                patch_row.get("additions"),
                patch_row.get("deletions"),
                patch_row.get("changes"),
                1 if patch_row.get("patch_present") else 0,
                patch_row.get("patch_missing_reason"),
                patch_row.get("patch_format"),
                patch_row.get("patch"),
                patch_row.get("patch_sha256"),
                1 if patch_row.get("patch_truncated") else 0,
                patch_row.get("source") or "raw_patch_jsonl",
                now,
            )
            for key, patch_row in rows
        ],
    )
    conn.commit()


def aux_patch_key_from_row(row: dict[str, Any], filename: str) -> AuxPatchKey:
    return AuxPatchKey(
        repo_name=str(row.get("repo_name") or row.get("github_full_name") or ""),
        default_branch=str(row.get("default_branch") or ""),
        skill_dir_path=str(row.get("skill_dir_path") or ""),
        commit_sha=str(row.get("commit_sha") or ""),
        filename=normalize_path(filename),
    )


def collect_wanted_aux_patch_keys(rows: list[dict[str, Any]]) -> set[AuxPatchKey]:
    wanted: set[AuxPatchKey] = set()
    for row in rows:
        for file_record in row.get("changed_aux_files") or []:
            if not isinstance(file_record, dict):
                continue
            filename = normalize_path(
                file_record.get("filename") or file_record.get("previous_filename")
            )
            if filename:
                wanted.add(aux_patch_key_from_row(row, filename))
    return wanted


def truncate_patch_for_cache(patch: str | None, max_chars: int) -> tuple[str | None, str | None, bool]:
    if not isinstance(patch, str):
        return None, None, False
    patch_sha = content_hash(patch)
    if len(patch) <= max_chars:
        return patch, patch_sha, False
    return truncate_text(patch, max_chars), patch_sha, True


def split_combined_diff_by_file(patch: str) -> dict[str, str]:
    result: dict[str, str] = {}
    current_paths: list[str] = []
    current_lines: list[str] = []
    diff_re = re.compile(r"^diff --git a/(.*?) b/(.*?)\s*$")

    def flush() -> None:
        if not current_paths or not current_lines:
            return
        text = "".join(current_lines)
        for path in current_paths:
            if path and path not in result:
                result[path] = text

    for line in patch.splitlines(keepends=True):
        match = diff_re.match(line.rstrip("\n"))
        if match:
            flush()
            old_path = normalize_path(match.group(1))
            new_path = normalize_path(match.group(2))
            current_paths = [old_path, new_path]
            current_lines = [line]
        elif current_lines:
            current_lines.append(line)
    flush()
    return result


def patch_row_from_file_record(
    *,
    key: AuxPatchKey,
    file_record: dict[str, Any],
    row_patch_format: str | None,
    combined_patches: dict[str, str],
    max_patch_chars: int,
) -> tuple[AuxPatchKey, dict[str, Any]]:
    patch = file_record.get("patch")
    patch_source = "changed_files.patch"
    if not isinstance(patch, str) or not patch:
        patch = combined_patches.get(key.filename)
        patch_source = "combined_dir_diff" if patch else "missing"
    cached_patch, patch_sha, patch_truncated = truncate_patch_for_cache(patch, max_patch_chars)
    patch_present = bool(cached_patch)
    missing_reason = file_record.get("patch_missing_reason")
    if not patch_present and not missing_reason:
        missing_reason = "patch_not_found_in_raw_patch_jsonl"
    return key, {
        "status": file_record.get("status"),
        "additions": file_record.get("additions"),
        "deletions": file_record.get("deletions"),
        "changes": file_record.get("changes"),
        "patch_present": patch_present,
        "patch_missing_reason": missing_reason,
        "patch_format": row_patch_format,
        "patch": cached_patch,
        "patch_sha256": patch_sha,
        "patch_truncated": patch_truncated,
        "source": patch_source,
    }


def build_aux_patch_cache(
    *,
    args: argparse.Namespace,
    rows: list[dict[str, Any]],
    console: Console,
    progress_disabled: bool,
) -> dict[str, int]:
    wanted = collect_wanted_aux_patch_keys(rows)
    stats = {
        "wanted_aux_file_patches": len(wanted),
        "matched_aux_file_patches": 0,
        "missing_aux_file_patches": 0,
        "scanned_raw_patch_rows": 0,
    }
    if not wanted:
        return stats
    if args.skip_aux_patch_cache_build:
        console.log("Skipping auxiliary patch cache build by request")
        return stats
    if not args.raw_patches_input.exists():
        raise SystemExit(f"--raw-patches-input does not exist: {args.raw_patches_input}")

    wanted_by_commit: dict[tuple[str, str, str, str], set[str]] = defaultdict(set)
    for key in wanted:
        wanted_by_commit[
            (key.repo_name, key.default_branch, key.skill_dir_path, key.commit_sha)
        ].add(key.filename)

    conn = open_aux_patch_cache_db(args.aux_patch_cache_db)
    found: set[AuxPatchKey] = set()
    buffer: list[tuple[AuxPatchKey, dict[str, Any]]] = []
    progress = make_progress(disabled=progress_disabled)
    with progress:
        task = progress.add_task(
            f"Build aux patch cache - 0 rows, found 0/{len(wanted):,}",
            total=None,
        )
        for raw_row in read_jsonl(args.raw_patches_input):
            stats["scanned_raw_patch_rows"] += 1
            commit_tuple = (
                str(raw_row.get("repo_name") or raw_row.get("github_full_name") or ""),
                str(raw_row.get("default_branch") or ""),
                str(raw_row.get("skill_dir_path") or ""),
                str(raw_row.get("commit_sha") or ""),
            )
            filenames = wanted_by_commit.get(commit_tuple)
            if not filenames:
                if stats["scanned_raw_patch_rows"] % 100_000 == 0:
                    progress.update(
                        task,
                        description=(
                            "Build aux patch cache - "
                            f"scanned {stats['scanned_raw_patch_rows']:,}, "
                            f"found {len(found):,}/{len(wanted):,}"
                        ),
                    )
                continue

            row_patch_format = str(raw_row.get("patch_format") or "")
            row_patch = raw_row.get("patch")
            combined_patches = (
                split_combined_diff_by_file(row_patch)
                if isinstance(row_patch, str) and row_patch
                else {}
            )
            for file_record in raw_row.get("changed_files") or []:
                if not isinstance(file_record, dict):
                    continue
                candidate_names = {
                    normalize_path(file_record.get("filename")),
                    normalize_path(file_record.get("previous_filename")),
                }
                for filename in candidate_names.intersection(filenames):
                    if not filename:
                        continue
                    key = AuxPatchKey(*commit_tuple, filename)
                    if key in found:
                        continue
                    buffer.append(
                        patch_row_from_file_record(
                            key=key,
                            file_record=file_record,
                            row_patch_format=row_patch_format,
                            combined_patches=combined_patches,
                            max_patch_chars=args.max_patch_chars,
                        )
                    )
                    found.add(key)
            if len(buffer) >= 1000:
                aux_patch_cache_put_many(conn, buffer)
                buffer = []
            progress.update(
                task,
                description=(
                    "Build aux patch cache - "
                    f"scanned {stats['scanned_raw_patch_rows']:,}, "
                    f"found {len(found):,}/{len(wanted):,}"
                ),
            )
            if len(found) >= len(wanted):
                break
        if buffer:
            aux_patch_cache_put_many(conn, buffer)
        progress.update(
            task,
            description=(
                "Build aux patch cache - done, "
                f"scanned {stats['scanned_raw_patch_rows']:,}, "
                f"found {len(found):,}/{len(wanted):,}"
            ),
        )
    conn.close()
    stats["matched_aux_file_patches"] = len(found)
    stats["missing_aux_file_patches"] = max(len(wanted) - len(found), 0)
    return stats


FRONTMATTER_FIELD_RE = re.compile(r"^([A-Za-z0-9_-]+):\s*(.*)$")
FRONTMATTER_BLOCK_TYPES = {"frontmatter", "frontmatter_field", "frontmatter_description"}
ATTACH_TO_PREVIOUS_BLOCK_TYPES = {"list", "table", "code_fence"}


def split_description_sentences(text: str) -> list[str]:
    text = re.sub(r"\s+", " ", text).strip()
    if not text:
        return []
    parts = re.split(r"(?<=[.!?])\s+(?=[A-Z0-9\"'`(])", text)
    return [part.strip() for part in parts if part.strip()]


def frontmatter_field_value(field_lines: list[str]) -> tuple[str, str]:
    if not field_lines:
        return "", ""
    match = FRONTMATTER_FIELD_RE.match(field_lines[0])
    if not match:
        return "", "\n".join(field_lines).strip()
    key = match.group(1).strip()
    first_value = match.group(2).strip()
    continuation = [line.strip() for line in field_lines[1:] if line.strip()]
    if first_value in {"|", "|-", "|+", ">", ">-", ">+"}:
        value = " ".join(continuation)
    else:
        value = " ".join([part for part in [first_value, *continuation] if part])
    return key, value.strip()


def parse_frontmatter_blocks(
    lines: list[str],
    *,
    start_line: int,
    end_line: int,
    start_block_index: int,
) -> list[Block]:
    blocks: list[Block] = []
    field_start_idx: int | None = None
    field_lines: list[str] = []

    def append_block(
        block_type: str,
        line_start: int,
        line_end: int,
        text: str,
    ) -> None:
        if not text.strip():
            return
        blocks.append(
            Block(
                block_id=f"b{start_block_index + len(blocks):04d}",
                block_type=block_type,
                line_start=line_start,
                line_end=line_end,
                heading_path=(),
                text=text.strip("\n"),
            )
        )

    def flush_field() -> None:
        nonlocal field_start_idx, field_lines
        if field_start_idx is None or not field_lines:
            return
        field_start_line = field_start_idx + 1
        field_end_line = field_start_line + len(field_lines) - 1
        key, value = frontmatter_field_value(field_lines)
        raw_text = "\n".join(field_lines).strip("\n")
        if key.lower() == "description":
            sentences = split_description_sentences(value)
            if not sentences and value:
                sentences = [value]
            for sentence in sentences:
                append_block(
                    "frontmatter_description",
                    field_start_line,
                    field_end_line,
                    f"description: {sentence}",
                )
        else:
            append_block("frontmatter_field", field_start_line, field_end_line, raw_text)
        field_start_idx = None
        field_lines = []

    for idx in range(start_line, end_line - 1):
        line = lines[idx]
        if FRONTMATTER_FIELD_RE.match(line) and not line.startswith((" ", "\t")):
            flush_field()
            field_start_idx = idx
            field_lines = [line]
        elif field_start_idx is not None:
            field_lines.append(line)
    flush_field()

    if not blocks:
        append_block(
            "frontmatter",
            start_line + 1,
            end_line,
            "\n".join(lines[start_line:end_line]).strip("\n"),
        )
    return blocks


def make_markdown_block(
    *,
    block_id: str,
    block_type: str,
    line_start: int,
    line_end: int,
    heading_path: tuple[str, ...],
    lines: list[str],
) -> Block:
    return Block(
        block_id=block_id,
        block_type=block_type,
        line_start=line_start,
        line_end=line_end,
        heading_path=heading_path,
        text="\n".join(lines[line_start - 1 : line_end]).strip("\n"),
    )


def heading_level(block: Block) -> int:
    match = re.match(r"^(#{1,6})\s+", block.text.strip())
    return len(match.group(1)) if match else 0


def renumber_blocks(blocks: list[Block]) -> list[Block]:
    return [
        Block(
            block_id=f"b{index:04d}",
            block_type=block.block_type,
            line_start=block.line_start,
            line_end=block.line_end,
            heading_path=block.heading_path,
            text=block.text,
        )
        for index, block in enumerate(blocks, start=1)
    ]


def merge_markdown_semantic_blocks(blocks: list[Block], lines: list[str]) -> list[Block]:
    merged: list[Block] = []
    pending_heading: Block | None = None
    pending_heading_level = 0

    def build_block(
        block_type: str,
        start: int,
        end: int,
        heading_path: tuple[str, ...],
    ) -> Block:
        return make_markdown_block(
            block_id="",
            block_type=block_type,
            line_start=start,
            line_end=end,
            heading_path=heading_path,
            lines=lines,
        )

    def flush_pending_heading() -> None:
        nonlocal pending_heading, pending_heading_level
        if pending_heading is not None:
            merged.append(pending_heading)
            pending_heading = None
            pending_heading_level = 0

    for block in blocks:
        if block.block_type in FRONTMATTER_BLOCK_TYPES:
            flush_pending_heading()
            merged.append(block)
            continue

        if block.block_type == "heading":
            level = heading_level(block)
            if pending_heading is not None:
                if level > pending_heading_level:
                    pending_heading = build_block(
                        "heading",
                        pending_heading.line_start,
                        block.line_end,
                        block.heading_path,
                    )
                else:
                    flush_pending_heading()
                    pending_heading = block
            else:
                pending_heading = block
            pending_heading_level = level
            continue

        merged_with_heading = pending_heading is not None
        current = block
        if pending_heading is not None:
            current = build_block(
                "section_block",
                pending_heading.line_start,
                block.line_end,
                block.heading_path,
            )
            pending_heading = None
            pending_heading_level = 0

        if (
            block.block_type in ATTACH_TO_PREVIOUS_BLOCK_TYPES
            and not merged_with_heading
            and merged
            and merged[-1].block_type not in FRONTMATTER_BLOCK_TYPES
        ):
            previous = merged.pop()
            current = build_block(
                "compound",
                previous.line_start,
                current.line_end,
                current.heading_path or previous.heading_path,
            )
        merged.append(current)

    flush_pending_heading()
    return renumber_blocks(merged)


def parse_markdown_blocks(content: str) -> list[Block]:
    lines = content.splitlines()
    blocks: list[Block] = []
    heading_stack: list[tuple[int, str]] = []
    i = 0

    def current_heading_path() -> tuple[str, ...]:
        return tuple(title for _, title in heading_stack)

    def add_block(block_type: str, start: int, end: int, heading_path: tuple[str, ...]) -> None:
        if start > end:
            return
        text = "\n".join(lines[start - 1 : end]).strip("\n")
        if not text.strip():
            return
        blocks.append(
            Block(
                block_id=f"b{len(blocks) + 1:04d}",
                block_type=block_type,
                line_start=start,
                line_end=end,
                heading_path=heading_path,
                text=text,
            )
        )

    if lines and lines[0].strip() == "---":
        end = None
        for idx in range(1, len(lines)):
            if lines[idx].strip() == "---":
                end = idx + 1
                break
        if end is not None:
            blocks.extend(
                parse_frontmatter_blocks(
                    lines,
                    start_line=1,
                    end_line=end,
                    start_block_index=len(blocks) + 1,
                )
            )
            i = end

    fence_re = re.compile(r"^\s*(```|~~~)")
    heading_re = re.compile(r"^(#{1,6})\s+(.+?)\s*$")
    list_re = re.compile(r"^\s*(?:[-*+]\s+|\d+[.)]\s+)")

    while i < len(lines):
        line = lines[i]
        if not line.strip():
            i += 1
            continue

        heading_match = heading_re.match(line)
        if heading_match:
            level = len(heading_match.group(1))
            title = heading_match.group(2).strip()
            heading_stack = [(lvl, text) for lvl, text in heading_stack if lvl < level]
            heading_stack.append((level, title))
            add_block("heading", i + 1, i + 1, current_heading_path())
            i += 1
            continue

        if fence_re.match(line):
            start = i + 1
            fence = fence_re.match(line).group(1)
            i += 1
            while i < len(lines):
                if lines[i].lstrip().startswith(fence):
                    i += 1
                    break
                i += 1
            add_block("code_fence", start, i, current_heading_path())
            continue

        start = i + 1
        block_type = "paragraph"
        if "|" in line:
            block_type = "table"
            i += 1
            while i < len(lines) and lines[i].strip() and "|" in lines[i]:
                i += 1
        elif list_re.match(line):
            block_type = "list"
            i += 1
            while i < len(lines) and (not lines[i].strip() or list_re.match(lines[i]) or lines[i].startswith((" ", "\t"))):
                i += 1
                if i < len(lines) and heading_re.match(lines[i]):
                    break
        else:
            i += 1
            while i < len(lines) and lines[i].strip() and not heading_re.match(lines[i]) and not fence_re.match(lines[i]):
                i += 1
        add_block(block_type, start, i, current_heading_path())

    return merge_markdown_semantic_blocks(blocks, lines)


def line_to_block_map(blocks: list[Block]) -> dict[int, list[str]]:
    mapping: dict[int, list[str]] = {}
    for block in blocks:
        for line_no in range(block.line_start, block.line_end + 1):
            mapping.setdefault(line_no, []).append(block.block_id)
    return mapping


def normalize_label(component: Any, subcomponent: Any) -> BlockLabel:
    comp = str(component or "").strip().lower().replace("_", " ")
    sub = str(subcomponent or "").strip().lower().replace("_", " ") or None

    if "." in comp:
        prefix, suffix = comp.split(".", 1)
        if prefix in SKILL_COMPONENTS and not sub:
            comp = prefix
            sub = suffix.strip() or None

    if comp.startswith("metadata "):
        _, _, suffix = comp.partition(" ")
        comp, sub = "metadata", suffix.strip() or sub
    if comp.startswith("workflow "):
        _, _, suffix = comp.partition(" ")
        comp, sub = "workflow", suffix.strip() or sub
    if comp.startswith("knowledge "):
        comp, sub = "knowledge", "internal guide"
    if comp in {"trigger", "trigger condition", "routing", "route"}:
        comp, sub = "metadata", "trigger condition"
    if comp in {"description", "function", "functionality"}:
        comp, sub = "metadata", "functionality"
    if comp in {"execution", "verification", "recovery", "formulation"}:
        sub = comp
        comp = "workflow"
    if comp in {"internal guide", "knowledge internal guide"}:
        comp, sub = "knowledge", "internal guide"

    if comp not in SKILL_COMPONENTS:
        raise ValueError(f"invalid component label: {component!r}")

    allowed = SKILL_COMPONENTS[comp]["subcomponents"]
    if sub not in allowed:
        original_sub = subcomponent
        if comp == "metadata":
            if sub in {"name", "title", "id", "version", "author", "tag", "tags", "license", "source"}:
                sub = "identity"
            elif sub in {"description", "capability", "capabilities"}:
                sub = "functionality"
            elif sub in {"trigger", "triggers", "trigger condition", "routing", "route", "when", "use when", "applies to"}:
                sub = "trigger condition"
        elif comp == "workflow":
            if sub in {"validate", "validation", "check", "checks", "test", "testing"}:
                sub = "verification"
            elif sub in {"fallback", "error handling", "failure handling", "troubleshooting", "troubleshoot", "retry", "retries"}:
                sub = "recovery"
            elif sub in {"format", "template", "output", "input", "schema", "argument", "arguments", "flag", "flags", "parameter", "parameters"}:
                sub = "formulation"
        elif comp == "knowledge":
            if sub in {None, "", "guide", "internal", "background", "reference"}:
                sub = "internal guide"
        if sub not in allowed:
            raise ValueError(f"invalid subcomponent label for {comp}: {original_sub!r}")
    return BlockLabel(comp, sub)


def heuristic_label(block: Block) -> BlockLabel:
    haystack = " ".join(block.heading_path).lower() + "\n" + block.text[:800].lower()
    if block.block_type in {"frontmatter", "frontmatter_description", "frontmatter_field"}:
        if block.block_type == "frontmatter_description":
            if any(word in haystack for word in ("use when", "use this skill when", "trigger", "when the user", "requests to")):
                return BlockLabel("metadata", "trigger condition", reason="frontmatter_description")
            return BlockLabel("metadata", "functionality", reason="frontmatter_description")
        if any(word in haystack for word in ("allowed-tools", "allowed tools", "bash(")):
            return BlockLabel("workflow", "execution", reason="frontmatter_field")
        if "description" in haystack:
            return BlockLabel("metadata", "trigger condition", reason="frontmatter")
        return BlockLabel("metadata", "identity", reason="frontmatter")
    if any(word in haystack for word in ("format", "output", "template", "schema", "json", "report", "argument", "flag", "parameter")):
        return BlockLabel("workflow", "formulation", reason="heuristic")
    if any(word in haystack for word in ("usage", "command", "invoke", "call", "cli", "bash", "run")):
        return BlockLabel("workflow", "execution", reason="heuristic")
    if any(word in haystack for word in ("verify", "validation", "check", "test", "quality")):
        return BlockLabel("workflow", "verification", reason="heuristic")
    if any(word in haystack for word in ("recover", "fallback", "error", "failure", "troubleshoot")):
        return BlockLabel("workflow", "recovery", reason="heuristic")
    if any(word in haystack for word in ("background", "knowledge", "reference", "context", "facts")):
        return BlockLabel("knowledge", "internal guide", reason="heuristic")
    if any(word in haystack for word in ("when to use", "trigger", "route", "select this skill", "use this skill")):
        return BlockLabel("knowledge", "internal guide", reason="heuristic")
    return BlockLabel("workflow", "execution", reason="heuristic")


def metadata_allowed_for_block(block: Block) -> bool:
    return block.block_type in {"frontmatter", "frontmatter_description", "frontmatter_field"}


def remap_non_frontmatter_metadata(label: BlockLabel, block: Block) -> BlockLabel:
    if label.component != "metadata" or metadata_allowed_for_block(block):
        return label
    haystack = " ".join(block.heading_path).lower() + "\n" + block.text[:1000].lower()
    if any(word in haystack for word in ("format", "output", "template", "schema", "json", "input", "argument", "flag", "parameter")):
        return BlockLabel("workflow", "formulation", label.confidence, "metadata_not_allowed_outside_frontmatter")
    if any(word in haystack for word in ("command", "usage", "invoke", "call", "cli", "bash", "run")):
        return BlockLabel("workflow", "execution", label.confidence, "metadata_not_allowed_outside_frontmatter")
    if any(word in haystack for word in ("use this skill", "when to use", "trigger", "route", "select this skill")):
        return BlockLabel("knowledge", "internal guide", label.confidence, "metadata_not_allowed_outside_frontmatter")
    if any(word in haystack for word in ("verify", "validation", "check", "test", "quality")):
        return BlockLabel("workflow", "verification", label.confidence, "metadata_not_allowed_outside_frontmatter")
    if any(word in haystack for word in ("recover", "fallback", "error", "failure", "troubleshoot")):
        return BlockLabel("workflow", "recovery", label.confidence, "metadata_not_allowed_outside_frontmatter")
    if block.block_type == "heading" and any(word in haystack for word in ("workflow", "steps", "process", "procedure", "patterns")):
        return BlockLabel("workflow", "execution", label.confidence, "metadata_not_allowed_outside_frontmatter")
    return BlockLabel("knowledge", "internal guide", label.confidence, "metadata_not_allowed_outside_frontmatter")


def strip_model_thinking(text: str) -> str:
    text = text.strip()
    while True:
        start = text.lower().find("<think>")
        if start < 0:
            return text.strip()
        end = text.lower().find("</think>", start)
        if end >= 0:
            text = text[:start] + text[end + len("</think>") :]
            continue
        json_start = text.find("{", start)
        fence_start = text.find("```", start)
        candidates = [pos for pos in (json_start, fence_start) if pos >= 0]
        if candidates:
            keep_from = min(candidates)
            text = text[:start] + text[keep_from:]
        else:
            text = text[:start]


def response_content_without_thinking(response: Any) -> str:
    message = response.choices[0].message
    return strip_model_thinking(message.content or "")


def parse_model_json(text: str) -> dict[str, Any]:
    text = strip_model_thinking(text)
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        decoder = json.JSONDecoder()
        payload = None
        for match in re.finditer(r"\{", text):
            try:
                candidate, _ = decoder.raw_decode(text[match.start() :])
            except json.JSONDecodeError:
                continue
            if isinstance(candidate, dict):
                payload = candidate
                break
        if payload is None:
            raise
    if not isinstance(payload, dict):
        raise ValueError("model output is not a JSON object")
    return payload


def build_block_label_prompt(
    *,
    full_document: str,
    blocks: list[Block],
    max_doc_chars: int,
    max_block_chars: int | None,
) -> str:
    doc = truncate_text(full_document, max_doc_chars)
    block_payload = [
        {
            "block_id": block.block_id,
            "block_type": block.block_type,
            "line_start": block.line_start,
            "line_end": block.line_end,
            "heading_path": list(block.heading_path),
            "text": block.text if max_block_chars is None else truncate_text(block.text, max_block_chars),
        }
        for block in blocks
    ]
    return f"""Label the Markdown blocks from the main skill file with exactly one Skill Component.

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
{{
  "labels": [
    {{
      "block_id": "b0001",
      "component": "workflow",
      "subcomponent": "execution",
      "confidence": 0.0,
      "reason": "a short reason in English"
    }}
  ]
}}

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
{doc}
```

Target blocks:
```json
{json.dumps(block_payload, ensure_ascii=False, indent=2)}
```
"""


def worker_client(*, base_url: str, api_key: str) -> OpenAI:
    clients = getattr(THREAD_LOCAL, "openai_clients", None)
    if clients is None:
        clients = {}
        THREAD_LOCAL.openai_clients = clients
    key = (base_url, api_key)
    if key not in clients:
        clients[key] = OpenAI(base_url=base_url, api_key=api_key)
    return clients[key]


def chat_completion_provider_kwargs(
    *,
    base_url: str,
    request_timeout: float,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {"timeout": request_timeout}
    if is_deepseek_base_url(base_url):
        kwargs["reasoning_effort"] = "high"
        kwargs["extra_body"] = {"thinking": {"type": "enabled"}}
    else:
        kwargs["extra_body"] = {"reasoning_split": True}
    return kwargs


def label_blocks_with_model(
    *,
    client: OpenAI,
    model: str,
    base_url: str,
    full_document: str,
    blocks: list[Block],
    max_doc_chars: int,
    max_block_chars: int | None,
    request_timeout: float,
    sleep: float,
) -> tuple[dict[str, BlockLabel], dict[str, dict[str, Any]], dict[str, int]]:
    prompt = build_block_label_prompt(
        full_document=full_document,
        blocks=blocks,
        max_doc_chars=max_doc_chars,
        max_block_chars=max_block_chars,
    )
    response = client.chat.completions.create(
        model=model,
        messages=[
            {
                "role": "system",
                "content": (
                    "You are a precise component-labeling assistant. "
                    "Return only one valid JSON object with exactly one top-level key: labels. "
                    "Do not output reasoning, markdown fences, comments, or prose."
                ),
            },
            {"role": "user", "content": prompt},
        ],
        stream=False,
        temperature=0,
        **chat_completion_provider_kwargs(
            base_url=base_url,
            request_timeout=request_timeout,
        ),
    )
    if sleep > 0:
        time.sleep(sleep)
    token_usage = token_usage_from_response(response)
    content = response_content_without_thinking(response)
    payload = parse_model_json(content)
    labels_payload = payload.get("labels")
    if not isinstance(labels_payload, list):
        raise ValueError("model output missing labels list")
    wanted = {block.block_id for block in blocks}
    block_by_id = {block.block_id: block for block in blocks}
    labels: dict[str, BlockLabel] = {}
    raw_by_block: dict[str, dict[str, Any]] = {}
    for item in labels_payload:
        if not isinstance(item, dict):
            continue
        block_id = str(item.get("block_id") or "")
        if block_id not in wanted:
            continue
        normalized = normalize_label(item.get("component"), item.get("subcomponent"))
        normalized = remap_non_frontmatter_metadata(normalized, block_by_id[block_id])
        labels[block_id] = BlockLabel(
            normalized.component,
            normalized.subcomponent,
            confidence=float(item["confidence"]) if isinstance(item.get("confidence"), (int, float)) else None,
            reason=str(item.get("reason") or "").strip() or None,
        )
        raw_by_block[block_id] = item
    missing = wanted - set(labels)
    for block_id in missing:
        labels[block_id] = BlockLabel("workflow", "execution", reason="model_missing_default")
        raw_by_block[block_id] = {"block_id": block_id, "reason": "model_missing_default"}
    return labels, raw_by_block, token_usage


def labels_for_content(
    *,
    conn: sqlite3.Connection,
    args: argparse.Namespace,
    content: str,
    blocks: list[Block],
    token_usage: dict[str, Any],
) -> dict[str, BlockLabel]:
    if not blocks:
        return {}
    content_sha = content_hash(
        "\n".join(
            (
                BLOCK_LABEL_PROMPT_VERSION,
                f"label_mode={args.label_mode}",
                f"model={args.model if args.label_mode == 'model' else ''}",
                content,
            )
        )
    )
    cached = cache_get_labels(conn, content_sha)
    wanted = {block.block_id for block in blocks}
    add_cached_token_item(token_usage, "what_block_label", len(wanted.intersection(cached)))
    if wanted.issubset(cached):
        return {block_id: cached[block_id] for block_id in wanted}

    missing_blocks = [block for block in blocks if block.block_id not in cached]
    if args.label_mode == "heuristic":
        new_labels = {block.block_id: heuristic_label(block) for block in missing_blocks}
        raw = {
            block.block_id: {
                "block_id": block.block_id,
                "component": label.component,
                "subcomponent": label.subcomponent,
                "reason": label.reason,
            }
            for block in missing_blocks
            for label in [new_labels[block.block_id]]
        }
        cache_put_labels(conn, content_sha, new_labels, raw)
        cached.update(new_labels)
        return {block_id: cached[block_id] for block_id in wanted if block_id in cached}

    if not args.api_key:
        raise SystemExit(
            "--api-key, OPENAI_API_KEY, VLLM_API_KEY, DEEPSEEK_API_KEY, or EMPTY is required for --label-mode model"
        )
    client = worker_client(base_url=args.base_url, api_key=args.api_key)
    for start in range(0, len(missing_blocks), args.max_batch_blocks):
        batch = missing_blocks[start : start + args.max_batch_blocks]
        batch_labels, raw, call_token_usage = label_blocks_with_model(
            client=client,
            model=args.model,
            base_url=args.base_url,
            full_document=content,
            blocks=batch,
            max_doc_chars=args.max_doc_chars,
            max_block_chars=args.max_block_chars,
            request_timeout=args.request_timeout,
            sleep=args.sleep,
        )
        add_model_token_usage(token_usage, "what_block_label", call_token_usage)
        cache_put_labels(conn, content_sha, batch_labels, raw)
        cached.update(batch_labels)
    return {block_id: cached[block_id] for block_id in wanted if block_id in cached}


def diff_changed_lines(before: str, after: str) -> tuple[dict[int, int], dict[int, int]]:
    before_lines = before.splitlines()
    after_lines = after.splitlines()
    before_changed: dict[int, int] = {}
    after_changed: dict[int, int] = {}
    matcher = difflib.SequenceMatcher(None, before_lines, after_lines, autojunk=False)
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "equal":
            continue
        if tag in {"replace", "delete"}:
            for line_no in range(i1 + 1, i2 + 1):
                before_changed[line_no] = before_changed.get(line_no, 0) + 1
        if tag in {"replace", "insert"}:
            for line_no in range(j1 + 1, j2 + 1):
                after_changed[line_no] = after_changed.get(line_no, 0) + 1
    return before_changed, after_changed


def component_key(label: BlockLabel, file_scope: str) -> tuple[str, str | None, str]:
    return label.component, label.subcomponent, file_scope


def heading_text(block: Block) -> str:
    return " > ".join(block.heading_path)


def add_skill_evidence(
    aggregates: dict[tuple[str, str | None, str], dict[str, Any]],
    *,
    label: BlockLabel,
    file_path: str,
    side: str,
    block: Block,
    changed_line_count: int,
) -> None:
    key = component_key(label, "skill_main")
    item = aggregates.setdefault(
        key,
        {
            "component": label.component,
            "subcomponent": label.subcomponent,
            "file_scope": "skill_main",
            "what": "",
            "changed_lines": {"before_deleted": 0, "after_added": 0, "total": 0},
            "files": set(),
            "evidence": [],
        },
    )
    item["files"].add(file_path)
    if side == "before":
        item["changed_lines"]["before_deleted"] += changed_line_count
    else:
        item["changed_lines"]["after_added"] += changed_line_count
    item["changed_lines"]["total"] += changed_line_count
    if len(item["evidence"]) < 6:
        item["evidence"].append(
            {
                "file_path": file_path,
                "side": side,
                "block_id": block.block_id,
                "block_type": block.block_type,
                "line_start": block.line_start,
                "line_end": block.line_end,
                "heading_path": list(block.heading_path),
                "changed_line_count": changed_line_count,
                "snippet": snippet(block.text, DEFAULT_SKILL_SNIPPET_CHARS),
                "_block_text": block.text,
            }
        )


def classify_aux_file(filename: str) -> tuple[str, str | None]:
    path = filename.lower()
    suffix = Path(path).suffix
    parts = set(Path(path).parts)
    basename = Path(path).name
    if suffix in AUX_MARKDOWN_EXTENSIONS or basename in {"readme", "readme.md"}:
        return "knowledge", "complement guide"
    if suffix in CODE_EXTENSIONS or parts.intersection({"scripts", "src", "bin", "tools"}):
        return "resources", "code script"
    if suffix in DATA_EXTENSIONS or parts.intersection({"data", "assets", "fixtures", "templates", "schema", "schemas", "config", "configs"}):
        return "resources", "data file"
    return "others", None


def add_aux_evidence(
    aggregates: dict[tuple[str, str | None, str], dict[str, Any]],
    file_record: dict[str, Any],
) -> None:
    filename = str(file_record.get("filename") or file_record.get("previous_filename") or "")
    component, subcomponent = classify_aux_file(filename)
    key = (component, subcomponent, "auxiliary")
    item = aggregates.setdefault(
        key,
        {
            "component": component,
            "subcomponent": subcomponent,
            "file_scope": "auxiliary",
            "what": "",
            "changed_lines": {"before_deleted": 0, "after_added": 0, "total": 0},
            "files": set(),
            "evidence": [],
        },
    )
    item["files"].add(filename)
    additions = int(file_record.get("additions") or 0)
    deletions = int(file_record.get("deletions") or 0)
    changes = int(file_record.get("changes") or additions + deletions or 1)
    item["changed_lines"]["before_deleted"] += deletions
    item["changed_lines"]["after_added"] += additions
    item["changed_lines"]["total"] += changes
    if len(item["evidence"]) < 10:
        item["evidence"].append(
            {
                "file_path": filename,
                "previous_filename": file_record.get("previous_filename"),
                "status": file_record.get("status"),
                "additions": file_record.get("additions"),
                "deletions": file_record.get("deletions"),
                "changes": file_record.get("changes"),
                "patch_present": file_record.get("patch_present"),
                "patch_missing_reason": file_record.get("patch_missing_reason"),
            }
        )


def finalize_changed_components(aggregates: dict[tuple[str, str | None, str], dict[str, Any]]) -> list[dict[str, Any]]:
    results = []
    for item in aggregates.values():
        files = sorted(item.pop("files"))
        item["files"] = files
        if item["file_scope"] == "skill_main":
            headings = [
                " > ".join(ev.get("heading_path") or [])
                for ev in item["evidence"]
                if ev.get("heading_path")
            ]
            location = f" (e.g., {headings[0]})" if headings else ""
            item["what"] = (
                f"Changed {item['component']}"
                f"{'.' + item['subcomponent'] if item.get('subcomponent') else ''} content "
                f"in the main skill file{location}, involving "
                f"{item['changed_lines']['total']} changed lines."
            )
        else:
            item["what"] = (
                f"Changed auxiliary file(s) {', '.join(files[:3])}"
                f"{' and others' if len(files) > 3 else ''}, classified by file path and type as "
                f"{item['component']}"
                f"{'.' + item['subcomponent'] if item.get('subcomponent') else ''}, involving "
                f"{item['changed_lines']['total']} changed lines."
            )
        results.append(item)
    results.sort(
        key=lambda row: (
            0 if row["file_scope"] == "skill_main" else 1,
            row["component"],
            row.get("subcomponent") or "",
        )
    )
    return results


def normalize_category_list(values: Any, allowed: set[str], aliases: dict[str, str]) -> list[str]:
    if isinstance(values, str):
        raw_values = [values]
    elif isinstance(values, list):
        raw_values = values
    else:
        raw_values = []
    normalized: list[str] = []
    for value in raw_values:
        label = str(value or "").strip()
        if not label:
            continue
        canonical = aliases.get(label.casefold())
        if canonical is None and label in allowed:
            canonical = label
        if canonical is not None and canonical not in normalized:
            normalized.append(canonical)
    return normalized[:1]


def first_raw_category(values: Any) -> str | None:
    if isinstance(values, str):
        raw_values = [values]
    elif isinstance(values, list):
        raw_values = values
    else:
        raw_values = []
    for value in raw_values:
        label = re.sub(r"\s+", " ", str(value or "")).strip()
        if label:
            return label[:120]
    return None


def normalize_new_category(
    raw_category: Any,
    raw_values: Any,
    allowed: set[str],
    aliases: dict[str, str],
) -> dict[str, Any] | None:
    if isinstance(raw_category, dict):
        name = str(raw_category.get("name") or "").strip()
        definition = str(raw_category.get("definition") or "").strip()
        nearest = str(
            raw_category.get("nearest_existing_category")
            or raw_category.get("nearest_predefined_category")
            or raw_category.get("parent")
            or ""
        ).strip()
    elif isinstance(raw_category, str):
        name = raw_category.strip()
        definition = ""
        nearest = ""
    else:
        name = ""
        definition = ""
        nearest = ""

    if not name:
        raw_name = first_raw_category(raw_values)
        if raw_name and aliases.get(raw_name.casefold()) is None and raw_name not in allowed:
            name = raw_name
    name = re.sub(r"\s+", " ", name).strip()[:120]
    if not name:
        return None
    if aliases.get(name.casefold()) is not None or name in allowed:
        return None
    return {
        "name": name,
        "definition": re.sub(r"\s+", " ", definition).strip()[:500] or None,
        "nearest_existing_category": re.sub(r"\s+", " ", nearest).strip()[:120] or None,
    }


def heuristic_how_why(component: dict[str, Any]) -> dict[str, Any]:
    file_scope = component.get("file_scope")
    comp = component.get("component")
    sub = component.get("subcomponent")
    evidence = component.get("evidence") or []
    statuses = {str(ev.get("status") or "") for ev in evidence if isinstance(ev, dict)}

    if file_scope == "auxiliary":
        if comp == "resources" and sub == "code script":
            how = ["Script Refinement"]
            why = ["Resource Refinement"]
        elif comp == "resources" and sub == "data file":
            how = ["Data Modification"]
            why = ["Resource Refinement"]
        elif comp == "knowledge":
            how = ["Knowledge Enrichment"]
            why = ["Knowledge Improvement"]
        else:
            how = ["Artifact Refactoring"]
            why = ["Maintainability Improvement"]
        if "added" in statuses:
            why = ["Functionality Completion"] if comp == "resources" else why
        if "removed" in statuses:
            how = ["Unnecessary Artifact Cleanup"]
            why = ["Artifact Simplification"]
    elif comp == "metadata":
        if sub == "identity":
            how = ["Traceable Metadata Change"]
            why = ["Traceability Enhancement"]
        elif sub == "trigger condition":
            how = ["Description Refinement"]
            why = ["Retrieval Improvement"]
        else:
            how = ["Overview Refinement"]
            why = ["Retrieval Improvement"]
    elif comp == "workflow":
        if sub == "verification":
            how = ["Workflow Validation Addition"]
            why = ["Validation Enhancement"]
        elif sub == "recovery":
            how = ["Recovery Strategy Addition"]
            why = ["Robustness Enhancement"]
        elif sub == "formulation":
            how = ["Execution Formalization"]
            why = ["Controllability Enhancement"]
        else:
            how = ["Workflow Refinement"]
            why = ["Completeness Improvement"]
    elif comp == "knowledge":
        how = ["Knowledge Enrichment"]
        why = ["Knowledge Improvement"]
    else:
        how = ["Content Formalization"]
        why = ["Readability Improvement"]

    return {
        "base_how": how,
        "base_why": why,
        "how": how,
        "why": why,
        "what_detail": str(component.get("what") or ""),
        "reason": "The classification is assigned conservatively based on the changed component, file type, and evidence shape; the existing categories cover this change, so no new category is needed.",
        "needs_new_how_category": False,
        "needs_new_why_category": False,
        "new_how_category": None,
        "new_why_category": None,
        "category_reflection": "The existing how/why categories adequately describe the maintenance action and motivation for this change.",
        "how_why_status": "heuristic",
    }


def aux_patch_key_for_evidence(row: dict[str, Any], evidence: dict[str, Any]) -> AuxPatchKey:
    return AuxPatchKey(
        repo_name=str(row.get("repo_name") or row.get("github_full_name") or ""),
        default_branch=str(row.get("default_branch") or ""),
        skill_dir_path=str(row.get("skill_dir_path") or ""),
        commit_sha=str(row.get("commit_sha") or ""),
        filename=normalize_path(evidence.get("file_path") or evidence.get("previous_filename")),
    )


def public_evidence(evidence: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in evidence.items() if not str(key).startswith("_")}


def public_component(component: dict[str, Any]) -> dict[str, Any]:
    result = {key: value for key, value in component.items() if not str(key).startswith("_")}
    evidence = result.get("evidence")
    if isinstance(evidence, list):
        result["evidence"] = [
            public_evidence(item) if isinstance(item, dict) else item
            for item in evidence
        ]
    return result


def block_pair_key(evidence: dict[str, Any]) -> tuple[str, tuple[str, ...], str]:
    return (
        str(evidence.get("file_path") or ""),
        tuple(str(part) for part in evidence.get("heading_path") or []),
        str(evidence.get("block_type") or ""),
    )


def block_line_range(evidence: dict[str, Any] | None) -> list[int | None]:
    if not evidence:
        return [None, None]
    return [evidence.get("line_start"), evidence.get("line_end")]


def build_unified_block_diff(
    *,
    before_text: str,
    after_text: str,
    before_label: str,
    after_label: str,
    max_chars: int,
) -> dict[str, Any]:
    diff_lines = list(
        difflib.unified_diff(
            before_text.splitlines(),
            after_text.splitlines(),
            fromfile=before_label,
            tofile=after_label,
            lineterm="",
        )
    )
    diff_text = "\n".join(diff_lines)
    return {
        "diff": truncate_text(diff_text, max_chars),
    }


def build_block_level_diffs(component: dict[str, Any], *, max_chars: int) -> list[dict[str, Any]]:
    if component.get("file_scope") != "skill_main":
        return []

    before_by_key: dict[tuple[str, tuple[str, ...], str], list[dict[str, Any]]] = defaultdict(list)
    after_by_key: dict[tuple[str, tuple[str, ...], str], list[dict[str, Any]]] = defaultdict(list)
    for evidence in component.get("evidence") or []:
        if not isinstance(evidence, dict):
            continue
        if evidence.get("side") == "before":
            before_by_key[block_pair_key(evidence)].append(evidence)
        elif evidence.get("side") == "after":
            after_by_key[block_pair_key(evidence)].append(evidence)

    results: list[dict[str, Any]] = []
    for key in sorted(set(before_by_key) | set(after_by_key)):
        before_items = before_by_key.get(key, [])
        after_items = after_by_key.get(key, [])
        pair_count = max(len(before_items), len(after_items))
        for index in range(pair_count):
            before_ev = before_items[index] if index < len(before_items) else None
            after_ev = after_items[index] if index < len(after_items) else None
            before_text = str((before_ev or {}).get("_block_text") or "")
            after_text = str((after_ev or {}).get("_block_text") or "")
            if not before_text and not after_text:
                continue
            file_path, heading_path, block_type = key
            before_label = f"before/{file_path}:{block_line_range(before_ev)}"
            after_label = f"after/{file_path}:{block_line_range(after_ev)}"
            diff_payload = build_unified_block_diff(
                before_text=before_text,
                after_text=after_text,
                before_label=before_label,
                after_label=after_label,
                max_chars=max_chars,
            )
            results.append(diff_payload)
    return results


def build_auxiliary_file_diffs(
    *,
    row: dict[str, Any],
    component: dict[str, Any],
    aux_conn: sqlite3.Connection | None,
    max_chars: int,
    max_total_chars: int,
) -> list[dict[str, Any]]:
    if component.get("file_scope") != "auxiliary" or aux_conn is None:
        return []
    results: list[dict[str, Any]] = []
    used_chars = 0
    for evidence in component.get("evidence") or []:
        if not isinstance(evidence, dict):
            continue
        remaining_chars = max_total_chars - used_chars
        if remaining_chars <= 0:
            break
        key = aux_patch_key_for_evidence(row, evidence)
        patch_row = aux_patch_cache_get(aux_conn, key)
        if patch_row is None:
            diff_text = truncate_text("diff_status: missing_cache", remaining_chars)
            results.append({"diff": diff_text})
            used_chars += len(diff_text)
            continue
        patch = patch_row.get("patch")
        if isinstance(patch, str) and patch:
            diff_text = truncate_text(patch, min(max_chars, remaining_chars))
        else:
            missing_reason = patch_row.get("patch_missing_reason")
            diff_text = truncate_text(f"diff_status: missing ({missing_reason})", remaining_chars)
        results.append({"diff": diff_text})
        used_chars += len(diff_text)
    return results


def evidence_for_how_why(
    *,
    row: dict[str, Any],
    component: dict[str, Any],
    aux_conn: sqlite3.Connection | None,
    max_patch_chars: int,
    max_block_diff_chars: int,
) -> list[dict[str, Any]]:
    output: list[dict[str, Any]] = []
    for evidence in component.get("evidence") or []:
        if not isinstance(evidence, dict):
            continue
        if component.get("file_scope") == "skill_main":
            if evidence.get("side") != "before":
                continue
            context_parts = [
                f"block_type: {evidence.get('block_type')}",
                f"heading_path: {' > '.join(str(part) for part in evidence.get('heading_path') or [])}",
                f"line_range: [{evidence.get('line_start')}, {evidence.get('line_end')}]",
                f"context: {truncate_text(str(evidence.get('snippet') or ''), DEFAULT_SKILL_SNIPPET_CHARS)}",
            ]
            output.append({"context": "\n".join(context_parts)})
            continue
    return output


def build_how_why_input(
    *,
    row: dict[str, Any],
    component: dict[str, Any],
    aux_conn: sqlite3.Connection | None,
    args: argparse.Namespace,
) -> dict[str, Any]:
    evidence = evidence_for_how_why(
        row=row,
        component=component,
        aux_conn=aux_conn,
        max_patch_chars=args.max_patch_chars,
        max_block_diff_chars=args.max_block_diff_chars,
    )
    if component.get("file_scope") == "auxiliary":
        block_level_diffs = build_auxiliary_file_diffs(
            row=row,
            component=component,
            aux_conn=aux_conn,
            max_chars=args.max_patch_chars,
            max_total_chars=args.max_aux_patch_total_chars,
        )
    else:
        block_level_diffs = build_block_level_diffs(
            component,
            max_chars=args.max_block_diff_chars,
        )
    return {
        "commit": {
            "message": row.get("message"),
            "description": row.get("description")
            or row.get("commit_description")
            or row.get("message"),
        },
        "target_component": {
            "file_scope": component.get("file_scope"),
            "component": component.get("component"),
            "subcomponent": component.get("subcomponent"),
            "what": component.get("what"),
            "files": component.get("files"),
        },
        "evidence": evidence,
        "block_level_diffs": block_level_diffs,
    }


def build_how_why_prompt(payload: dict[str, Any]) -> str:
    return f"""Label the how and why of the change for one changed component in a skill commit, based only on the provided evidence.

The evidence payload contains only the necessary fields: commit message/description, target_component, evidence.context, and block_level_diffs.diff.

For changes in the main SKILL.md file, evidence.context provides local context from the changed block in the pre-change file, and block_level_diffs.diff provides the corresponding block-level diff.

For changes in auxiliary files, evidence is omitted and block_level_diffs.diff provides the corresponding per-file diff from the original commit patch.

Taxonomy:

{HOW_WHY_TAXONOMY_PROMPT}

Return strict JSON:
{{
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
}}

Rules:
- First select exactly one closest predefined [How] category in base_how and exactly one closest predefined [Why] category in base_why.
- Then reflect on whether the predefined taxonomy is sufficient for the observed change.
- If the predefined taxonomy is sufficient, set how equal to base_how, why equal to base_why, set needs_new_how_category and needs_new_why_category to false, and set new_how_category and new_why_category to null.
- If the predefined taxonomy is insufficient for how, set needs_new_how_category to true and put the proposed new category name directly in how as an array of length 1. Also fill new_how_category as {{"name": "...", "definition": "...", "nearest_existing_category": "..."}}.
- If the predefined taxonomy is insufficient for why, set needs_new_why_category to true and put the proposed new category name directly in why as an array of length 1. Also fill new_why_category as {{"name": "...", "definition": "...", "nearest_existing_category": "..."}}.
- how and why must each be an array of length 1. They should contain a predefined category when the taxonomy is sufficient, or the proposed new category when an extension is necessary.
- If multiple how/why categories are relevant, choose only the primary, strongest-evidence, and most specific one; do not output multiple categories to cover secondary motivations.
- Prefer the most specific why subcategory; choose a coarser parent category only when the evidence is insufficient.
- what_detail, reason, and category_reflection must be written in English, and each must contain 1-3 sentences.
- If the evidence is insufficient to judge the internal content of an auxiliary file, state the evidence limitation in reason; do not invent facts that are not present in the diff.
- Propose a new category only when the existing categories clearly cannot cover the change; otherwise keep the predefined category.
- Do not output any text outside the JSON object.

Changed component evidence:
```json
{json.dumps(payload, ensure_ascii=False, indent=2)}
```
"""


def annotate_how_why_with_model(
    *,
    args: argparse.Namespace,
    payload: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, int]]:
    if not args.api_key:
        raise SystemExit(
            "--api-key, OPENAI_API_KEY, VLLM_API_KEY, DEEPSEEK_API_KEY, or EMPTY is required for --annotate-how-why"
        )
    client = worker_client(base_url=args.base_url, api_key=args.api_key)
    response = client.chat.completions.create(
        model=args.model,
        messages=[
            {
                "role": "system",
                "content": "You are a precise maintenance-taxonomy labeling assistant. Return only valid JSON.",
            },
            {"role": "user", "content": build_how_why_prompt(payload)},
        ],
        stream=False,
        temperature=0,
        **chat_completion_provider_kwargs(
            base_url=args.base_url,
            request_timeout=args.request_timeout,
        ),
    )
    if args.sleep > 0:
        time.sleep(args.sleep)
    token_usage = token_usage_from_response(response)
    content = response_content_without_thinking(response)
    return parse_model_json(content), token_usage


def normalize_how_why_annotation(
    raw: dict[str, Any],
    component: dict[str, Any],
    *,
    allow_heuristic_fallback: bool = True,
) -> dict[str, Any]:
    fallback = heuristic_how_why(component) if allow_heuristic_fallback else {}
    needs_new_how = bool(raw.get("needs_new_how_category"))
    needs_new_why = bool(raw.get("needs_new_why_category"))

    base_how = normalize_category_list(
        raw.get("base_how") or raw.get("closest_existing_how") or raw.get("predefined_how"),
        HOW_CATEGORY_SET,
        HOW_CATEGORY_ALIASES,
    )
    base_why = normalize_category_list(
        raw.get("base_why") or raw.get("closest_existing_why") or raw.get("predefined_why"),
        WHY_CATEGORY_SET,
        WHY_CATEGORY_ALIASES,
    )
    raw_how_as_predefined = normalize_category_list(raw.get("how"), HOW_CATEGORY_SET, HOW_CATEGORY_ALIASES)
    raw_why_as_predefined = normalize_category_list(raw.get("why"), WHY_CATEGORY_SET, WHY_CATEGORY_ALIASES)

    if not base_how:
        base_how = raw_how_as_predefined or fallback.get("base_how", [])
    if not base_why:
        base_why = raw_why_as_predefined or fallback.get("base_why", [])

    new_how_category = (
        normalize_new_category(
            raw.get("new_how_category"),
            raw.get("how"),
            HOW_CATEGORY_SET,
            HOW_CATEGORY_ALIASES,
        )
        if needs_new_how
        else None
    )
    new_why_category = (
        normalize_new_category(
            raw.get("new_why_category"),
            raw.get("why"),
            WHY_CATEGORY_SET,
            WHY_CATEGORY_ALIASES,
        )
        if needs_new_why
        else None
    )

    how = [new_how_category["name"]] if new_how_category else raw_how_as_predefined
    why = [new_why_category["name"]] if new_why_category else raw_why_as_predefined
    if not how:
        how = base_how or fallback.get("how", [])
    if not why:
        why = base_why or fallback.get("why", [])
    if not how or not why:
        raise ValueError("model how/why annotation did not contain valid how and why categories")
    return {
        "base_how": base_how,
        "base_why": base_why,
        "how": how,
        "why": why,
        "what_detail": str(raw.get("what_detail") or raw.get("what") or component.get("what") or "").strip(),
        "reason": str(raw.get("reason") or fallback.get("reason", "")).strip(),
        "needs_new_how_category": bool(new_how_category),
        "needs_new_why_category": bool(new_why_category),
        "new_how_category": new_how_category,
        "new_why_category": new_why_category,
        "category_reflection": str(
            raw.get("category_reflection") or fallback.get("category_reflection", "")
        ).strip(),
        "how_why_status": "ok",
    }


def annotate_component_how_why(
    *,
    conn: sqlite3.Connection,
    aux_conn: sqlite3.Connection | None,
    args: argparse.Namespace,
    row: dict[str, Any],
    component: dict[str, Any],
    token_usage: dict[str, Any],
) -> dict[str, Any]:
    component_token_usage = new_stage_token_usage()
    payload = build_how_why_input(row=row, component=component, aux_conn=aux_conn, args=args)
    input_sha = json_hash(
        {
            "how_why_prompt_version": HOW_WHY_PROMPT_VERSION,
            "how_why_mode": args.how_why_mode,
            "model": args.model if args.how_why_mode == "model" else None,
            "payload": payload,
        }
    )
    cached = cache_get_how_why(conn, input_sha)
    if cached is not None:
        add_cached_token_item(token_usage, "how_why")
        component_token_usage["cached_items"] = 1
        result = public_component(component)
        result["evidence"] = payload.get("evidence", [])
        result["block_level_diffs"] = payload.get("block_level_diffs", [])
        cached = normalize_how_why_annotation(
            cached,
            component,
            allow_heuristic_fallback=args.how_why_mode == "heuristic",
        )
        cached["how_why_input_sha256"] = input_sha
        result.update(cached)
        result["how_why_cache_hit"] = True
        result["how_why_token_usage"] = component_token_usage
        return result

    if args.how_why_mode == "heuristic":
        annotation = heuristic_how_why(component)
        raw = annotation
    else:
        raw, call_token_usage = annotate_how_why_with_model(args=args, payload=payload)
        add_model_token_usage(token_usage, "how_why", call_token_usage)
        for field in TOKEN_USAGE_FIELDS:
            component_token_usage[field] = _int_token(call_token_usage.get(field))
        component_token_usage["model_calls"] = 1
        annotation = normalize_how_why_annotation(
            raw,
            component,
            allow_heuristic_fallback=False,
        )
    annotation["how_why_input_sha256"] = input_sha
    cache_put_how_why(conn, input_sha, annotation, raw if isinstance(raw, dict) else {})
    result = public_component(component)
    result["evidence"] = payload.get("evidence", [])
    result["block_level_diffs"] = payload.get("block_level_diffs", [])
    result.update(annotation)
    result["how_why_cache_hit"] = False
    result["how_why_token_usage"] = component_token_usage
    return result


def annotate_components_how_why(
    *,
    conn: sqlite3.Connection,
    aux_conn: sqlite3.Connection | None,
    args: argparse.Namespace,
    row: dict[str, Any],
    components: list[dict[str, Any]],
    token_usage: dict[str, Any],
) -> list[dict[str, Any]]:
    results = []
    for component in components:
        try:
            result = annotate_component_how_why(
                conn=conn,
                aux_conn=aux_conn,
                args=args,
                row=row,
                component=component,
                token_usage=token_usage,
            )
            results.append(result)
        except Exception as exc:
            failed = public_component(component)
            failed["evidence"] = evidence_for_how_why(
                row=row,
                component=component,
                aux_conn=aux_conn,
                max_patch_chars=args.max_patch_chars,
                max_block_diff_chars=args.max_block_diff_chars,
            )
            if component.get("file_scope") == "auxiliary":
                failed["block_level_diffs"] = build_auxiliary_file_diffs(
                    row=row,
                    component=component,
                    aux_conn=aux_conn,
                    max_chars=args.max_patch_chars,
                    max_total_chars=args.max_aux_patch_total_chars,
                )
            else:
                failed["block_level_diffs"] = build_block_level_diffs(
                    component,
                    max_chars=args.max_block_diff_chars,
                )
            failed.update(
                {
                    "base_how": [],
                    "base_why": [],
                    "how": [],
                    "why": [],
                    "what_detail": str(component.get("what") or ""),
                    "reason": "",
                    "needs_new_how_category": False,
                    "needs_new_why_category": False,
                    "new_how_category": None,
                    "new_why_category": None,
                    "category_reflection": "",
                    "how_why_status": "error",
                    "how_why_error": f"{type(exc).__name__}: {exc}"[:1000],
                    "how_why_token_usage": new_stage_token_usage(),
                }
            )
            results.append(failed)
    return results


def annotate_skill_file_version(
    *,
    conn: sqlite3.Connection,
    args: argparse.Namespace,
    file_version: dict[str, Any],
    aggregates: dict[tuple[str, str | None, str], dict[str, Any]],
    token_usage: dict[str, Any],
) -> dict[str, Any]:
    before = file_version.get("before") if isinstance(file_version.get("before"), dict) else {}
    after = file_version.get("after") if isinstance(file_version.get("after"), dict) else {}
    before_content = before.get("content")
    after_content = after.get("content")
    file_path = str(file_version.get("skill_file_path") or after.get("path") or before.get("path") or "")
    status = {
        "skill_file_path": file_path,
        "before_status": before.get("status"),
        "after_status": after.get("status"),
        "component_mapping_status": "skipped",
    }
    if not isinstance(before_content, str) or not isinstance(after_content, str):
        status["component_mapping_status"] = "missing_before_or_after_content"
        return status

    before_blocks = parse_markdown_blocks(before_content)
    after_blocks = parse_markdown_blocks(after_content)
    before_line_to_block = line_to_block_map(before_blocks)
    after_line_to_block = line_to_block_map(after_blocks)
    before_blocks_by_id = {block.block_id: block for block in before_blocks}
    after_blocks_by_id = {block.block_id: block for block in after_blocks}
    before_changed, after_changed = diff_changed_lines(before_content, after_content)

    before_count_by_block: dict[str, int] = defaultdict(int)
    for line_no in before_changed:
        for block_id in before_line_to_block.get(line_no, []):
            before_count_by_block[block_id] += 1
    after_count_by_block: dict[str, int] = defaultdict(int)
    for line_no in after_changed:
        for block_id in after_line_to_block.get(line_no, []):
            after_count_by_block[block_id] += 1

    before_changed_blocks = [
        before_blocks_by_id[block_id]
        for block_id in before_count_by_block
        if block_id in before_blocks_by_id
    ]
    after_changed_blocks = [
        after_blocks_by_id[block_id]
        for block_id in after_count_by_block
        if block_id in after_blocks_by_id
    ]
    before_labels = labels_for_content(
        conn=conn,
        args=args,
        content=before_content,
        blocks=before_changed_blocks,
        token_usage=token_usage,
    )
    after_labels = labels_for_content(
        conn=conn,
        args=args,
        content=after_content,
        blocks=after_changed_blocks,
        token_usage=token_usage,
    )

    for block_id, count in before_count_by_block.items():
        label = before_labels.get(block_id)
        block = before_blocks_by_id.get(block_id)
        if label and block:
            add_skill_evidence(
                aggregates,
                label=label,
                file_path=file_path,
                side="before",
                block=block,
                changed_line_count=count,
            )
    for block_id, count in after_count_by_block.items():
        label = after_labels.get(block_id)
        block = after_blocks_by_id.get(block_id)
        if label and block:
            add_skill_evidence(
                aggregates,
                label=label,
                file_path=file_path,
                side="after",
                block=block,
                changed_line_count=count,
            )

    status.update(
        {
            "component_mapping_status": "ok",
            "before_block_count": len(before_blocks),
            "after_block_count": len(after_blocks),
            "before_changed_lines": len(before_changed),
            "after_changed_lines": len(after_changed),
        }
    )
    return status


def annotate_commit(row: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    conn = open_cache_db(args.cache_db)
    aux_conn = open_aux_patch_cache_db(args.aux_patch_cache_db) if args.annotate_how_why else None
    token_usage = new_token_usage()
    aggregates: dict[tuple[str, str | None, str], dict[str, Any]] = {}
    file_statuses = []
    try:
        for file_version in row.get("skill_file_versions") or []:
            if not isinstance(file_version, dict):
                continue
            file_statuses.append(
                annotate_skill_file_version(
                    conn=conn,
                    args=args,
                    file_version=file_version,
                    aggregates=aggregates,
                    token_usage=token_usage,
                )
            )
        for file_record in row.get("changed_aux_files") or []:
            if isinstance(file_record, dict):
                add_aux_evidence(aggregates, file_record)
        changed_components = finalize_changed_components(aggregates)
        if args.annotate_how_why:
            changed_components = annotate_components_how_why(
                conn=conn,
                aux_conn=aux_conn,
                args=args,
                row=row,
                components=changed_components,
                token_usage=token_usage,
            )
        status = "ok"
        if any(item.get("component_mapping_status") != "ok" for item in file_statuses):
            status = "partial"
        how_why_status = None
        if args.annotate_how_why:
            how_why_status = (
                "partial"
                if any(item.get("how_why_status") == "error" for item in changed_components)
                else "ok"
            )
        return {
            "repo_name": row.get("repo_name"),
            "default_branch": row.get("default_branch"),
            "skill_dir_path": row.get("skill_dir_path"),
            "commit_sha": row.get("commit_sha"),
            "parent_sha": row.get("parent_sha"),
            "committed_at": row.get("committed_at"),
            "message": row.get("message"),
            "what_status": status,
            "how_why_status": how_why_status,
            "skill_file_statuses": file_statuses,
            "changed_components": changed_components,
            "component_count": len(changed_components),
            "token_usage": token_usage,
            "annotated_at": iso_now(),
        }
    finally:
        if aux_conn is not None:
            aux_conn.close()
        conn.close()


def make_progress(*, disabled: bool) -> Progress:
    return Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=Console(stderr=True),
        disable=disabled,
    )


def make_file_progress(*, disabled: bool) -> Progress:
    return Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        TextColumn("{task.percentage:>3.0f}%"),
        BarColumn(),
        DownloadColumn(),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=Console(stderr=True),
        disable=disabled,
    )


def skill_file_status_pair(file_version: dict[str, Any]) -> tuple[str | None, str | None]:
    before = file_version.get("before") if isinstance(file_version.get("before"), dict) else {}
    after = file_version.get("after") if isinstance(file_version.get("after"), dict) else {}
    return before.get("status"), after.get("status")


def is_excluded_skill_file_version(file_version: dict[str, Any]) -> bool:
    return skill_file_status_pair(file_version) in EXCLUDED_MAIN_STATUS_PAIRS


def filter_excluded_input_row(row: dict[str, Any]) -> tuple[dict[str, Any] | None, int]:
    file_versions = [
        file_version
        for file_version in row.get("skill_file_versions") or []
        if isinstance(file_version, dict)
    ]
    if not file_versions:
        return row, 0

    included_versions = [
        file_version
        for file_version in file_versions
        if not is_excluded_skill_file_version(file_version)
    ]
    excluded_count = len(file_versions) - len(included_versions)
    if not included_versions:
        return None, excluded_count
    if excluded_count == 0:
        return row, 0

    filtered = dict(row)
    filtered["skill_file_versions"] = included_versions
    return filtered, excluded_count


def summarize_selected_skills(rows: list[dict[str, Any]], *, max_items: int = 30) -> dict[str, Any]:
    commit_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    for row in rows:
        commit_counts[skill_dir_key(row)] += 1
    examples = [
        {
            "repo_name": key[0],
            "default_branch": key[1],
            "skill_dir_path": key[2],
            "commit_rows": count,
        }
        for key, count in list(commit_counts.items())[:max_items]
    ]
    return {
        "candidate_skill_dirs": len(commit_counts),
        "selected_skill_dir_examples": examples,
    }


def load_candidate_rows(
    args: argparse.Namespace,
    skip_keys: set[str],
    *,
    progress_disabled: bool,
) -> tuple[list[dict[str, Any]], int, int, int, int, int | None]:
    rows: list[dict[str, Any]] = []
    scanned = 0
    skipped_by_target_filter = 0
    excluded_rows = 0
    excluded_file_versions = 0
    selected_skill_dirs: set[tuple[str, str, str]] = set()
    commits_per_skill: dict[tuple[str, str, str], int] = defaultdict(int)
    target_filter = load_target_skill_dir_filter(args.target_skill_dirs_input)
    target_skill_dir_count = (
        int(target_filter["target_skill_dirs"]) if target_filter is not None else None
    )
    total_bytes = args.versions_input.stat().st_size
    progress = make_file_progress(disabled=progress_disabled)
    with progress, args.versions_input.open("r", encoding="utf-8") as handle:
        task = progress.add_task(
            "Load candidate rows - scanned 0, kept 0, target-skipped 0, excluded 0, skills 0",
            total=total_bytes,
        )
        last_update_pos = 0
        line_number = 0
        while True:
            line = handle.readline()
            if not line:
                break
            line_number += 1
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise SystemExit(f"{args.versions_input}:{line_number}: invalid JSON: {exc}") from exc
            if args.limit is not None and scanned >= args.limit:
                break
            scanned += 1
            if not matches_target_skill_dir_filter(row, target_filter):
                skipped_by_target_filter += 1
                current_pos = handle.tell()
                if current_pos - last_update_pos >= 50_000_000 or scanned % 10_000 == 0:
                    progress.update(
                        task,
                        completed=min(current_pos, total_bytes),
                        description=(
                            "Load candidate rows - "
                            f"scanned {scanned:,}, kept {len(rows):,}, "
                            f"target-skipped {skipped_by_target_filter:,}, "
                            f"excluded {excluded_rows:,}, skills {len(selected_skill_dirs):,}"
                        ),
                    )
                    last_update_pos = current_pos
                continue
            key = commit_key(row)
            if not key:
                continue
            if key in skip_keys:
                continue
            filtered_row, row_excluded_file_versions = filter_excluded_input_row(row)
            excluded_file_versions += row_excluded_file_versions
            if filtered_row is None:
                excluded_rows += 1
                continue
            skill_key = skill_dir_key(filtered_row)
            if args.limit_skill_dirs is not None and skill_key not in selected_skill_dirs:
                if len(selected_skill_dirs) >= args.limit_skill_dirs:
                    break
            selected_skill_dirs.add(skill_key)
            if (
                args.limit_commits_per_skill is not None
                and commits_per_skill[skill_key] >= args.limit_commits_per_skill
            ):
                continue
            rows.append(filtered_row)
            commits_per_skill[skill_key] += 1

            current_pos = handle.tell()
            if current_pos - last_update_pos >= 50_000_000 or scanned % 10_000 == 0:
                progress.update(
                    task,
                    completed=min(current_pos, total_bytes),
                    description=(
                        "Load candidate rows - "
                        f"scanned {scanned:,}, kept {len(rows):,}, "
                        f"target-skipped {skipped_by_target_filter:,}, "
                        f"excluded {excluded_rows:,}, skills {len(selected_skill_dirs):,}"
                    ),
                )
                last_update_pos = current_pos
        progress.update(
            task,
            completed=min(handle.tell(), total_bytes),
            description=(
                "Load candidate rows - done, "
                f"scanned {scanned:,}, kept {len(rows):,}, "
                f"target-skipped {skipped_by_target_filter:,}, "
                f"excluded {excluded_rows:,}, skills {len(selected_skill_dirs):,}"
            ),
        )
    return (
        rows,
        scanned,
        excluded_rows,
        excluded_file_versions,
        skipped_by_target_filter,
        target_skill_dir_count,
    )


def process_rows(
    args: argparse.Namespace,
    rows: list[dict[str, Any]],
    progress: Progress,
    skill_task: TaskID,
    commit_task: TaskID,
    initial_completed_rows_per_skill: dict[tuple[str, str, str], int],
    initial_completed_commit_count: int,
    total_commit_count: int,
) -> tuple[int, int, dict[str, Any]]:
    success = 0
    failed = 0
    total_token_usage = new_token_usage()
    buffer: list[dict[str, Any]] = []
    rows_per_skill: dict[tuple[str, str, str], int] = defaultdict(int)
    completed_rows_per_skill: dict[tuple[str, str, str], int] = defaultdict(int)
    for skill_key, count in initial_completed_rows_per_skill.items():
        rows_per_skill[skill_key] += count
        completed_rows_per_skill[skill_key] += count
    for item in rows:
        rows_per_skill[skill_dir_key(item)] += 1
    total_skills = len(rows_per_skill)
    completed_skills = sum(
        1
        for skill_key, total_count in rows_per_skill.items()
        if completed_rows_per_skill[skill_key] >= total_count
    )

    def flush() -> None:
        nonlocal buffer
        append_jsonl_many(args.output, buffer)
        buffer = []

    with futures.ThreadPoolExecutor(max_workers=args.max_workers) as executor:
        future_to_row = {executor.submit(annotate_commit, row, args): row for row in rows}
        for future in futures.as_completed(future_to_row):
            row = future_to_row[future]
            try:
                result = future.result()
                buffer.append(result)
                merge_token_usage(total_token_usage, result.get("token_usage"))
                success += 1
            except Exception as exc:
                failed += 1
                error_type = type(exc).__name__
                error_message = str(exc)[:2000]
                buffer.append(
                    {
                        "repo_name": row.get("repo_name"),
                        "default_branch": row.get("default_branch"),
                        "skill_dir_path": row.get("skill_dir_path"),
                        "commit_sha": row.get("commit_sha"),
                        "what_status": "error",
                        "how_why_status": None,
                        "what_error": {
                            "type": error_type,
                            "message": error_message,
                            "stage": "commit_component_annotation",
                        },
                        "error_type": error_type,
                        "error_message": error_message,
                        "error_stage": "commit_component_annotation",
                        "error": f"{error_type}: {exc}"[:1000],
                        "changed_components": [],
                        "component_count": 0,
                        "token_usage": new_token_usage(),
                        "annotated_at": iso_now(),
                    }
                )
            if len(buffer) >= args.write_batch_size:
                flush()
            processed = success + failed
            row_skill_key = skill_dir_key(row)
            completed_rows_per_skill[row_skill_key] += 1
            skill_advance = 0
            if completed_rows_per_skill[row_skill_key] == rows_per_skill[row_skill_key]:
                completed_skills += 1
                skill_advance = 1
            remaining_skills = total_skills - completed_skills
            progress.update(
                skill_task,
                advance=skill_advance,
                description=(
                    f"Skills - done {completed_skills:,}/{total_skills:,}, "
                    f"left {remaining_skills:,}"
                ),
            )
            progress.update(
                commit_task,
                advance=1,
                description=(
                    f"Skill commits - done {initial_completed_commit_count + processed:,}/{total_commit_count:,}, "
                    f"left {total_commit_count - initial_completed_commit_count - processed:,}, "
                    f"previous {initial_completed_commit_count:,}, "
                    f"ok {success:,}, err {failed:,}"
                ),
            )
    flush()
    return success, failed, total_token_usage


def validate_args(args: argparse.Namespace) -> None:
    if not args.versions_input.exists():
        raise SystemExit(f"--versions-input does not exist: {args.versions_input}")
    if args.target_skill_dirs_input is not None and not args.target_skill_dirs_input.exists():
        raise SystemExit(f"--target-skill-dirs-input does not exist: {args.target_skill_dirs_input}")
    if args.max_workers < 1:
        raise SystemExit("--max-workers must be at least 1")
    if args.max_batch_blocks < 1:
        raise SystemExit("--max-batch-blocks must be at least 1")
    if args.max_doc_chars < 1:
        raise SystemExit("--max-doc-chars must be at least 1")
    if args.max_block_chars is not None and args.max_block_chars < 1:
        raise SystemExit("--max-block-chars must be at least 1")
    if args.sleep < 0:
        raise SystemExit("--sleep cannot be negative")
    if args.request_timeout <= 0:
        raise SystemExit("--request-timeout must be positive")
    if args.max_patch_chars < 1:
        raise SystemExit("--max-patch-chars must be at least 1")
    if args.max_aux_patch_total_chars < 1:
        raise SystemExit("--max-aux-patch-total-chars must be at least 1")
    if args.max_block_diff_chars < 1:
        raise SystemExit("--max-block-diff-chars must be at least 1")
    if args.limit is not None and args.limit < 1:
        raise SystemExit("--limit must be at least 1")
    if args.limit_skill_dirs is not None and args.limit_skill_dirs < 1:
        raise SystemExit("--limit-skill-dirs must be at least 1")
    if args.limit_commits_per_skill is not None and args.limit_commits_per_skill < 1:
        raise SystemExit("--limit-commits-per-skill must be at least 1")
    if (
        args.annotate_how_why
        and args.how_why_mode == "model"
        and not args.skip_aux_patch_cache_build
        and not args.dry_run
        and not args.raw_patches_input.exists()
    ):
        raise SystemExit(f"--raw-patches-input does not exist: {args.raw_patches_input}")


def main() -> None:
    args = parse_args()
    validate_args(args)
    console = Console()
    console.log(f"Versions input: {args.versions_input}")
    if args.target_skill_dirs_input is not None:
        console.log(f"Target skill dirs input: {args.target_skill_dirs_input}")
    console.log(f"Output: {args.output}")
    console.log(f"Cache DB: {args.cache_db}")
    console.log(f"Label mode: {args.label_mode}")
    if args.label_mode == "model":
        console.log(f"Model: {args.model} ({args.base_url})")
    if args.annotate_how_why:
        console.log(f"How/why mode: {args.how_why_mode}")
        console.log(f"Aux patch cache DB: {args.aux_patch_cache_db}")

    if args.overwrite_output and not args.dry_run:
        for path in (args.output, args.stats_output):
            if path.exists():
                path.unlink()

    existing_output_stats = {
        "existing_output_rows": 0,
        "existing_completed_rows": 0,
        "existing_completed_keys": 0,
        "retryable_existing_rows": 0,
        "retryable_existing_keys": 0,
        "existing_rows_without_key": 0,
        "retryable_backup": None,
        "output_compacted_for_retry": False,
    }
    if args.force:
        skip_keys = set()
    else:
        skip_keys, existing_output_stats = prepare_existing_output_for_resume(
            args.output,
            annotate_how_why=args.annotate_how_why,
            dry_run=args.dry_run,
        )
        if existing_output_stats["retryable_existing_rows"]:
            action = "would retry" if args.dry_run else "will retry"
            console.log(
                f"Existing output has {existing_output_stats['retryable_existing_rows']:,} "
                f"retryable rows across {existing_output_stats['retryable_existing_keys']:,} keys; "
                f"{action} them instead of skipping."
            )
            if existing_output_stats["retryable_backup"]:
                console.log(f"Retryable old rows backed up to {existing_output_stats['retryable_backup']}")
    (
        rows,
        scanned,
        excluded_rows,
        excluded_file_versions,
        skipped_by_target_filter,
        target_skill_dir_count,
    ) = load_candidate_rows(
        args,
        skip_keys,
        progress_disabled=args.no_progress,
    )
    selected_summary = summarize_selected_skills(rows)
    aux_patch_stats = (
        {"wanted_aux_file_patches": len(collect_wanted_aux_patch_keys(rows))}
        if args.annotate_how_why
        else {}
    )
    if args.dry_run:
        console.print(
            json.dumps(
                {
                    "versions_input": str(args.versions_input),
                    "target_skill_dirs_input": (
                        str(args.target_skill_dirs_input)
                        if args.target_skill_dirs_input is not None
                        else None
                    ),
                    "target_skill_dir_count": target_skill_dir_count,
                    "scanned_rows": scanned,
                    "skipped_by_target_skill_dir_filter": skipped_by_target_filter,
                    **existing_output_stats,
                    "excluded_input_rows": excluded_rows,
                    "excluded_skill_file_versions": excluded_file_versions,
                    "candidate_rows": len(rows),
                    "limit_skill_dirs": args.limit_skill_dirs,
                    "limit_commits_per_skill": args.limit_commits_per_skill,
                    **selected_summary,
                    "annotate_how_why": args.annotate_how_why,
                    "how_why_mode": args.how_why_mode if args.annotate_how_why else None,
                    **aux_patch_stats,
                    "label_mode": args.label_mode,
                },
                ensure_ascii=False,
                indent=2,
            )
        )
        return

    if args.annotate_how_why and args.how_why_mode == "model":
        aux_patch_stats = build_aux_patch_cache(
            args=args,
            rows=rows,
            console=console,
            progress_disabled=args.no_progress,
        )

    progress = make_progress(disabled=args.no_progress)
    with progress:
        initial_completed_rows_per_skill: dict[tuple[str, str, str], int] = defaultdict(int)
        for key in skip_keys:
            skill_key = skill_dir_key_from_commit_key(key)
            if skill_key is not None:
                initial_completed_rows_per_skill[skill_key] += 1
        pending_skill_keys = {skill_dir_key(row) for row in rows}
        total_skill_keys = set(initial_completed_rows_per_skill) | pending_skill_keys
        initial_completed_skill_count = len(set(initial_completed_rows_per_skill) - pending_skill_keys)
        total_skills = len(total_skill_keys)
        initial_completed_commit_count = len(skip_keys)
        total_commit_count = initial_completed_commit_count + len(rows)
        skill_task = progress.add_task(
            (
                f"Skills - done {initial_completed_skill_count:,}/{total_skills:,}, "
                f"left {total_skills - initial_completed_skill_count:,}"
            ),
            total=total_skills,
            completed=initial_completed_skill_count,
        )
        commit_task = progress.add_task(
            (
                f"Skill commits - done {initial_completed_commit_count:,}/{total_commit_count:,}, "
                f"left {len(rows):,}, previous {initial_completed_commit_count:,}, ok 0, err 0"
            ),
            total=total_commit_count,
            completed=initial_completed_commit_count,
        )
        success, failed, total_token_usage = process_rows(
            args,
            rows,
            progress,
            skill_task,
            commit_task,
            dict(initial_completed_rows_per_skill),
            initial_completed_commit_count,
            total_commit_count,
        )
        progress.update(
            skill_task,
            description=(
                f"Skills - done {total_skills:,}/{total_skills:,}, "
                "left 0"
            ),
        )
        progress.update(
            commit_task,
            description=(
                f"Skill commits - done {initial_completed_commit_count + success + failed:,}/{total_commit_count:,}, "
                "left 0, "
                f"previous {initial_completed_commit_count:,}, "
                f"ok {success:,}, err {failed:,}"
            ),
        )

    write_json(
        args.stats_output,
        {
            "generated_at": iso_now(),
            "versions_input": str(args.versions_input),
            "target_skill_dirs_input": (
                str(args.target_skill_dirs_input)
                if args.target_skill_dirs_input is not None
                else None
            ),
            "target_skill_dir_count": target_skill_dir_count,
            "output": str(args.output),
            "cache_db": str(args.cache_db),
            "label_mode": args.label_mode,
            "model": args.model if args.label_mode == "model" else None,
            "base_url": args.base_url if args.label_mode == "model" else None,
            "block_label_prompt_version": BLOCK_LABEL_PROMPT_VERSION,
            "how_why_prompt_version": HOW_WHY_PROMPT_VERSION if args.annotate_how_why else None,
            "max_patch_chars": args.max_patch_chars,
            "max_aux_patch_total_chars": args.max_aux_patch_total_chars,
            "max_block_diff_chars": args.max_block_diff_chars,
            "skill_components": SKILL_COMPONENTS,
            "component_taxonomy": COMPONENT_TAXONOMY,
            "scanned_rows": scanned,
            "skipped_by_target_skill_dir_filter": skipped_by_target_filter,
            "skipped_existing_rows": len(skip_keys),
            **existing_output_stats,
            "excluded_input_rows": excluded_rows,
            "excluded_skill_file_versions": excluded_file_versions,
            "candidate_rows": len(rows),
            "limit_skill_dirs": args.limit_skill_dirs,
            "limit_commits_per_skill": args.limit_commits_per_skill,
            **selected_summary,
            "annotate_how_why": args.annotate_how_why,
            "how_why_mode": args.how_why_mode if args.annotate_how_why else None,
            "raw_patches_input": str(args.raw_patches_input) if args.annotate_how_why else None,
            "aux_patch_cache_db": str(args.aux_patch_cache_db) if args.annotate_how_why else None,
            **aux_patch_stats,
            "success_rows": success,
            "failed_rows": failed,
            "token_usage": total_token_usage,
        },
    )
    console.print(
        (
            f"Wrote what annotations to {args.output}; "
            f"success {success:,}, failed {failed:,}, "
            f"excluded input {excluded_rows:,}, skipped existing {len(skip_keys):,}"
        ),
        style="bold green",
    )


if __name__ == "__main__":
    main()
