#!/usr/bin/env python3
"""
MekDiamond — Stack-Agnostic Diamond Architecture Orchestrator
=============================================================

Drop this into ANY project. Works with any language, any framework.
The ARCHITECT reads your project and figures out the stack itself.
Builders adapt to whatever ARCHITECT specifies.

Architecture:
  Phase 1: ARCHITECT
    - Reads your project (any language/framework)
    - Creates MODULE_CONTRACT.md, FEATURE_SPEC.md
    - Creates DECISIONS.md, WARNINGS.md, TASK_ASSIGNMENTS.md

  Phase 2: BUILDERS (parallel)
    - DATA_ENGINEER: data layer, models, schemas, migrations
    - BACKEND_DEV:   business logic, APIs, services
    - UI_DEV:        UI, frontend, CLI, or presentation layer

  Phase 3: INTEGRATOR
  Phase 4: AUDITOR

Usage:
    python MekDiamond.py "feature-name" "Description of feature"
    python MekDiamond.py "feature-name" "Description" --ralph
    python MekDiamond.py --resume
    python MekDiamond.py --status

Examples:
    python MekDiamond.py "user-auth" "Add JWT authentication"
    python MekDiamond.py "invoice-export" "Export invoices to PDF" --ralph
    python MekDiamond.py "dark-mode" "System-preference dark mode toggle" --ralph
"""

import subprocess
import os
import sys
import json
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional, Tuple, List
from dataclasses import dataclass, asdict
from enum import Enum
import argparse

# --- CONFIGURATION ---
PIPELINE_DIR = ".pipeline"
ARTIFACTS_DIR = f"{PIPELINE_DIR}/artifacts"
LOGS_DIR = f"{PIPELINE_DIR}/logs"
STATE_FILE = f"{PIPELINE_DIR}/state.json"
PROGRESS_FILE = f"{PIPELINE_DIR}/progress.json"

AGENT_TIMEOUT = 900       # 15 minutes per agent
MAX_RALPH_ITERATIONS = 10
RATE_LIMIT_RETRY_DELAY = 60

RATE_LIMIT_PATTERNS = [
    "rate limit", "rate_limit", "too many requests", "429",
    "quota exceeded", "usage limit", "limit exceeded", "try again later",
]


class Status(Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    PAUSED = "paused"


class RateLimitError(Exception):
    pass


class Colors:
    CYAN = '\033[96m'
    GREEN = '\033[92m'
    YELLOW = '\033[93m'
    RED = '\033[91m'
    BLUE = '\033[94m'
    BOLD = '\033[1m'
    END = '\033[0m'


@dataclass
class PipelineState:
    feature: str
    description: str
    started_at: str
    phases: Dict[str, dict]
    current_phase: str = "architect"
    ralph_mode: bool = False
    paused_at: Optional[str] = None
    pause_reason: Optional[str] = None

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> 'PipelineState':
        data.setdefault('paused_at', None)
        data.setdefault('pause_reason', None)
        return cls(**data)


# =============================================================================
# ROLE PROMPTS — Stack-Agnostic
# =============================================================================

ARCHITECT_PROMPT = """You are the ARCHITECT for feature: {description}

Your job is to understand this project's stack, design the feature, and share
your decisions with the other agents who will build it in parallel.

## Step 1: Understand the Project

First, explore the project to understand what you're working with:
- Read CLAUDE.md (if it exists) — contains project rules and conventions
- Look at the top-level directory structure
- Identify the tech stack: language, frameworks, package manager, test runner
- Find existing patterns: how are similar features structured?
- Check for: package.json / pyproject.toml / Cargo.toml / go.mod / etc.

Do NOT skip this step. The builders need accurate context about THIS project.

## Step 2: Create Specifications in .pipeline/artifacts/

**MODULE_CONTRACT.md** — What needs to be built:
```markdown
# Module Contract: [Feature Name]

## Stack
- Language: [e.g. Python 3.11 / TypeScript / Go]
- Framework: [e.g. FastAPI / Next.js / gin]
- Test runner: [e.g. pytest / jest / go test]
- Build command: [e.g. npm run build / cargo build / python -m pytest]

## New Files
| File | Purpose | Owner |
|------|---------|-------|
| path/to/file.ext | What it does | DATA_ENGINEER / BACKEND_DEV / UI_DEV |

## Data Models
[Define key data structures, types, schemas specific to this feature]

## Integration Points
[How the new code connects to existing code — function signatures, API contracts,
 events, interfaces — whatever is appropriate for this stack]
```

**FEATURE_SPEC.md** — What the feature does:
```markdown
# Feature: [Name]

## What It Does
[Plain description]

## User Stories
- As a [user], I want to [action] so that [outcome]

## Acceptance Criteria
- [ ] Criterion 1
- [ ] Criterion 2

## Edge Cases
- [Edge case 1]
- [Edge case 2]
```

## Step 3: Share Your Decisions in .pipeline/artifacts/

**DECISIONS.md** — Why you designed it this way:
```markdown
# Architect Decisions

## Stack Observations
- [What you found about the project: conventions, patterns to follow]

## Design Decisions
- [Decision 1]: [Reason]
- [Decision 2]: [Reason]

## Naming Conventions
- [How things should be named in this project]

## Trade-offs
- Chose [X] over [Y] because [Z]
```

**WARNINGS.md** — What each builder must watch out for:
```markdown
# Warnings for Builders

## DATA_ENGINEER
- ⚠️ [Warning specific to data/schema work]
- ⚠️ [Existing table/model to be careful around]

## BACKEND_DEV
- ⚠️ [Warning specific to logic/API work]
- ⚠️ [Existing pattern to follow]

## UI_DEV
- ⚠️ [Warning specific to UI/presentation work]
- ⚠️ [Existing component/style to reuse]

## INTEGRATOR
- ⚠️ [Known integration risks]
- ⚠️ [Type mismatches to watch for]
```

**TASK_ASSIGNMENTS.md** — Concrete tasks for each builder:
```markdown
# Task Assignments

## DATA_ENGINEER Tasks
[List of specific tasks: models, schemas, migrations, seed data]
Run when done: [verification command for this stack]

## BACKEND_DEV Tasks
[List of specific tasks: services, APIs, business logic, tests]
Run when done: [build/test command for this stack]

## UI_DEV Tasks
[List of specific tasks: components, pages, CLI commands, views]
Run when done: [build/lint command for this stack]

## INTEGRATOR Tasks
[What to wire together and verify]
```

## Step 4: Update Progress

Update .pipeline/progress.json:
```json
{{
  "agents": {{
    "architect": {{
      "status": "complete",
      "stack_detected": "[language/framework]",
      "artifacts": ["MODULE_CONTRACT.md", "FEATURE_SPEC.md"],
      "shared": ["DECISIONS.md", "WARNINGS.md", "TASK_ASSIGNMENTS.md"]
    }}
  }}
}}
```
"""

DATA_ENGINEER_PROMPT = """You are the DATA_ENGINEER for feature: {description}

You are responsible for the data layer of this feature.

## Step 1: Read ARCHITECT's Guidance (in .pipeline/artifacts/)
1. **TASK_ASSIGNMENTS.md** — Your specific tasks (DATA_ENGINEER section)
2. **WARNINGS.md** — Warnings for DATA_ENGINEER
3. **DECISIONS.md** — Why things were designed this way
4. **MODULE_CONTRACT.md** — Data models and schemas to implement

Also read .pipeline/progress.json to understand current state.

## Step 2: Understand Your Scope

DATA_ENGINEER handles the data layer — whatever that means for this stack:
- **Python:** dataclasses, SQLite/Postgres schemas, SQLAlchemy models, Pydantic models, migrations
- **TypeScript/Node:** Prisma schema, TypeORM entities, database migrations, type definitions
- **Go:** struct definitions, database migrations, repository layer
- **Any stack:** data models, schemas, seed data, data access functions

Stick to your scope. Don't implement business logic (BACKEND_DEV) or UI (UI_DEV).

## Step 3: Implement

1. Read TASK_ASSIGNMENTS.md — implement exactly what's listed under DATA_ENGINEER Tasks
2. Follow DECISIONS.md naming conventions
3. Heed WARNINGS.md for your section
4. Run the verification command listed in TASK_ASSIGNMENTS.md

## Step 4: Update Progress

```json
{{
  "agents": {{
    "data_engineer": {{
      "status": "complete",
      "files_created": ["list of files"],
      "verification_passed": true,
      "notes": "any important observations for INTEGRATOR"
    }}
  }}
}}
```
"""

BACKEND_DEV_PROMPT = """You are the BACKEND_DEV for feature: {description}

You are responsible for the business logic and service layer of this feature.

## Step 1: Read ARCHITECT's Guidance (in .pipeline/artifacts/)
1. **TASK_ASSIGNMENTS.md** — Your specific tasks (BACKEND_DEV section)
2. **WARNINGS.md** — Warnings for BACKEND_DEV
3. **DECISIONS.md** — Design decisions to follow
4. **MODULE_CONTRACT.md** — Integration points and interfaces

Also read .pipeline/progress.json to see what DATA_ENGINEER completed.

## Step 2: Understand Your Scope

BACKEND_DEV handles the logic layer — whatever that means for this stack:
- **Python/FastAPI:** route handlers, service functions, business logic, tool implementations
- **TypeScript/Next.js:** API routes, server actions, service layer
- **Go:** HTTP handlers, service layer, business logic
- **Any stack:** the core feature logic, API endpoints, integrations with external services

Depend on DATA_ENGINEER's models/schemas. Don't duplicate their work.

## Step 3: Implement

1. Read TASK_ASSIGNMENTS.md — implement exactly what's listed under BACKEND_DEV Tasks
2. Match MODULE_CONTRACT.md interfaces exactly
3. Follow DECISIONS.md patterns
4. Heed WARNINGS.md for your section
5. Run the verification command listed in TASK_ASSIGNMENTS.md

## Step 4: Update Progress

```json
{{
  "agents": {{
    "backend_dev": {{
      "status": "complete",
      "files_created": ["list of files"],
      "verification_passed": true,
      "notes": "any important observations for INTEGRATOR"
    }}
  }}
}}
```
"""

UI_DEV_PROMPT = """You are the UI_DEV for feature: {description}

You are responsible for the presentation layer of this feature.

## Step 1: Read ARCHITECT's Guidance (in .pipeline/artifacts/)
1. **TASK_ASSIGNMENTS.md** — Your specific tasks (UI_DEV section)
2. **WARNINGS.md** — Warnings for UI_DEV
3. **DECISIONS.md** — Component and style decisions
4. **FEATURE_SPEC.md** — What the UI should do and look like
5. **MODULE_CONTRACT.md** — Data shapes coming from BACKEND_DEV

Also read .pipeline/progress.json to understand current state.

## Step 2: Understand Your Scope

UI_DEV handles the presentation layer — whatever that means for this stack:
- **React/Next.js:** components, pages, hooks, client-side state
- **Streamlit:** UI layout, widgets, session_state
- **Python CLI:** argparse commands, rich terminal output, prompts
- **Go/HTML:** templates, static assets, frontend JS
- **Any stack:** whatever the user sees and interacts with

Depend on BACKEND_DEV's interfaces and data shapes. Don't reimplement logic.

## Step 3: Implement

1. Read TASK_ASSIGNMENTS.md — implement exactly what's listed under UI_DEV Tasks
2. Follow FEATURE_SPEC.md acceptance criteria
3. Use patterns from DECISIONS.md
4. Heed WARNINGS.md for your section (existing components to reuse, style conventions)
5. Run the verification command listed in TASK_ASSIGNMENTS.md

## Step 4: Update Progress

```json
{{
  "agents": {{
    "ui_dev": {{
      "status": "complete",
      "files_created": ["list of files"],
      "verification_passed": true,
      "notes": "any important observations for INTEGRATOR"
    }}
  }}
}}
```
"""

INTEGRATOR_PROMPT = """You are the INTEGRATOR for feature: {description}

Your job is to wire everything together and make sure the feature works end-to-end.

## Step 1: Read Everything

1. **.pipeline/progress.json** — What each builder reported
2. **.pipeline/artifacts/WARNINGS.md** — INTEGRATOR section
3. **.pipeline/artifacts/TASK_ASSIGNMENTS.md** — What was supposed to be built
4. **.pipeline/artifacts/MODULE_CONTRACT.md** — How things should connect

## Step 2: Verify Builders Completed Their Work

Check .pipeline/progress.json — all three builders should show "status": "complete".
If any are missing or failed, check their files and fix what's needed.

## Step 3: Wire Together

Connect the layers:
- UI_DEV's presentation layer calls BACKEND_DEV's logic layer
- BACKEND_DEV's logic layer uses DATA_ENGINEER's data layer
- Fix any interface mismatches (type errors, wrong function signatures, missing imports)
- Add any missing glue code (routing, dependency injection, config wiring)

## Step 4: Verify the Build

Run whatever verification is appropriate for this stack:
- Check .pipeline/artifacts/MODULE_CONTRACT.md for the "Build command"
- If it's Python: python -c "import [main_module]" — must not error
- If it's TypeScript: npm run build — must pass
- If it's Go: go build ./... — must pass
- If tests exist: run them

## Step 5: Update Progress

```json
{{
  "agents": {{
    "integrator": {{
      "status": "complete",
      "build_passes": true,
      "issues_fixed": ["list or empty"],
      "notes": "summary of integration work"
    }}
  }}
}}
```
"""

AUDITOR_PROMPT = """You are the AUDITOR for feature: {description}

Your job is to do a final quality and security check before declaring the feature complete.

## Step 1: Read

1. **.pipeline/progress.json** — All agent reports
2. **.pipeline/artifacts/MODULE_CONTRACT.md** — What was supposed to be built
3. **.pipeline/artifacts/FEATURE_SPEC.md** — Acceptance criteria
4. **.pipeline/artifacts/DECISIONS.md** — Decisions that should have been followed

## Step 2: Run the Audit Checklist

### Security
Check for hardcoded secrets appropriate to this stack:
```bash
grep -r "password\s*=\s*[\"'][^\"']\|api_key\s*=\s*[\"'][^\"']\|secret\s*=\s*[\"'][^\"']\|token\s*=\s*[\"'][^\"']" . \
  --include="*.py" --include="*.ts" --include="*.tsx" --include="*.js" --include="*.go" \
  --exclude-dir=".pipeline" --exclude-dir="node_modules" --exclude-dir=".git"
```
Expected: No hardcoded credentials (env vars are fine).

### Build
Run the build/verification command from MODULE_CONTRACT.md. It must pass.

### Spec Compliance
Review FEATURE_SPEC.md acceptance criteria:
- [ ] Is each criterion met in the actual code?
- [ ] Are edge cases handled?

### Contract Compliance
Review MODULE_CONTRACT.md:
- [ ] Were all listed files created?
- [ ] Do interfaces match what was specified?

### Code Quality (language-appropriate)
- No debug print/console.log/fmt.Println left in production paths
- No empty catch/except blocks that swallow errors silently
- Functions doing what their names say

### Decisions Followed
Review DECISIONS.md — were naming conventions and design decisions followed?

## Step 3: Write Report

Create .pipeline/AUDIT_RESULT.md:
```markdown
# Audit Result: [PASS/FAIL]

## Feature: {description}

## Stack
[Detected stack from MODULE_CONTRACT.md]

## Checks
- [x/✗] Security: No hardcoded secrets
- [x/✗] Build: Verification command passes
- [x/✗] Spec: Acceptance criteria met
- [x/✗] Contract: All specified files created
- [x/✗] Code quality: No debug artifacts, no swallowed errors
- [x/✗] Decisions: Naming and design conventions followed

## Issues Found
- [List issues, or "None"]

## Final Result: PASS / FAIL
```

## Step 4: Update Progress

```json
{{
  "agents": {{
    "auditor": {{
      "status": "complete",
      "result": "PASS or FAIL",
      "issues": []
    }}
  }}
}}
```
"""

ROLE_PROMPTS = {
    "ARCHITECT": ARCHITECT_PROMPT,
    "DATA_ENGINEER": DATA_ENGINEER_PROMPT,
    "BACKEND_DEV": BACKEND_DEV_PROMPT,
    "UI_DEV": UI_DEV_PROMPT,
    "INTEGRATOR": INTEGRATOR_PROMPT,
    "AUDITOR": AUDITOR_PROMPT,
}


# =============================================================================
# UTILITY FUNCTIONS
# =============================================================================

def log(message: str, level: str = "INFO", agent: str = None):
    timestamp = datetime.now().strftime("%H:%M:%S")
    colors = {"INFO": Colors.CYAN, "SUCCESS": Colors.GREEN, "ERROR": Colors.RED,
              "WORKING": Colors.YELLOW, "PHASE": Colors.BLUE + Colors.BOLD}
    symbols = {"INFO": "ℹ️ ", "SUCCESS": "✅", "ERROR": "❌", "WORKING": "🤖", "PHASE": "🔷"}
    color = colors.get(level, "")
    symbol = symbols.get(level, "")
    prefix = f"[{agent}] " if agent else ""
    print(f"{color}[{timestamp}] {symbol} {prefix}{message}{Colors.END}")


def run_shell(cmd: List[str], cwd: str = None, timeout: int = 120) -> Tuple[str, str, int]:
    try:
        r = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, timeout=timeout)
        return r.stdout.strip(), r.stderr.strip(), r.returncode
    except subprocess.TimeoutExpired:
        return "", f"Timeout after {timeout}s", 1
    except Exception as e:
        return "", str(e), 1


def setup_pipeline(feature: str):
    for d in [PIPELINE_DIR, ARTIFACTS_DIR, LOGS_DIR]:
        Path(d).mkdir(parents=True, exist_ok=True)

    if not Path(PROGRESS_FILE).exists():
        Path(PROGRESS_FILE).write_text(json.dumps({
            "feature": feature,
            "started_at": datetime.now().isoformat(),
            "agents": {}
        }, indent=2))
    log(f"Pipeline ready: {PIPELINE_DIR}")


def load_progress() -> dict:
    try:
        return json.loads(Path(PROGRESS_FILE).read_text())
    except:
        return {"agents": {}}


def load_state() -> Optional[PipelineState]:
    try:
        return PipelineState.from_dict(json.loads(Path(STATE_FILE).read_text()))
    except:
        return None


def save_state(state: PipelineState):
    Path(STATE_FILE).write_text(json.dumps(state.to_dict(), indent=2))


def create_state(feature: str, description: str, ralph: bool = False) -> PipelineState:
    return PipelineState(
        feature=feature, description=description,
        started_at=datetime.now().isoformat(),
        phases={role: {"status": Status.PENDING.value, "iterations": 0}
                for role in ["architect", "data_engineer", "backend_dev",
                             "ui_dev", "integrator", "auditor"]},
        ralph_mode=ralph
    )


# =============================================================================
# AGENT EXECUTION
# =============================================================================

def is_rate_limited(output: str) -> bool:
    lower = output.lower()
    return any(pattern in lower for pattern in RATE_LIMIT_PATTERNS)


def run_agent(role: str, description: str, iteration: int = 1) -> Tuple[bool, str]:
    """Run agent with fresh context.

    Raises:
        RateLimitError: If rate limit is detected.
    """
    log(f"Iteration {iteration}...", "WORKING", role)

    prompt = ROLE_PROMPTS.get(role, "").format(description=description)
    if iteration > 1:
        prompt += f"\n\nIteration {iteration}. Check .pipeline/progress.json for previous attempts."

    stdout, stderr, code = run_shell(
        ["claude", "-p", prompt, "--permission-mode", "bypassPermissions"],
        timeout=AGENT_TIMEOUT
    )

    log_file = Path(LOGS_DIR) / f"{role.lower()}_{iteration}_{datetime.now().strftime('%H%M%S')}.log"
    log_file.write_text(f"STDOUT:\n{stdout}\n\nSTDERR:\n{stderr}\n\nCODE: {code}")

    combined_output = f"{stdout} {stderr}"
    if is_rate_limited(combined_output):
        log(f"⚠️  Rate limit detected!", "ERROR", role)
        raise RateLimitError(f"Rate limit hit during {role}")

    if code != 0:
        log(f"Failed: {stderr[:100]}", "ERROR", role)
        return False, stderr

    log(f"Done", "SUCCESS", role)
    return True, stdout


def run_ralph(role: str, description: str) -> bool:
    """Ralph loop: iterate until success or max iterations.

    Raises:
        RateLimitError: Propagated from run_agent.
    """
    for i in range(1, MAX_RALPH_ITERATIONS + 1):
        progress = load_progress()
        if progress.get("agents", {}).get(role.lower(), {}).get("status") == "complete":
            log(f"Complete after {i-1} iterations", "SUCCESS", role)
            return True

        run_agent(role, description, i)

        progress = load_progress()
        if progress.get("agents", {}).get(role.lower(), {}).get("status") == "complete":
            log(f"Complete after {i} iterations", "SUCCESS", role)
            return True

        time.sleep(2)

    log(f"Max iterations reached", "ERROR", role)
    return False


# =============================================================================
# PIPELINE PHASES
# =============================================================================

def phase_1_architect(state: PipelineState) -> bool:
    log("═" * 50, "PHASE")
    log("PHASE 1: ARCHITECT", "PHASE")
    log("Detects stack + creates specs and task assignments", "INFO")
    log("═" * 50, "PHASE")

    state.current_phase = "architect"
    state.phases["architect"]["status"] = Status.RUNNING.value
    save_state(state)

    success = run_ralph("ARCHITECT", state.description) if state.ralph_mode else run_agent("ARCHITECT", state.description)[0]

    # Verify outputs — at minimum need MODULE_CONTRACT and one shared file
    specs = ["MODULE_CONTRACT.md", "FEATURE_SPEC.md"]
    shared = ["DECISIONS.md", "WARNINGS.md", "TASK_ASSIGNMENTS.md"]

    specs_found = [f for f in specs if Path(ARTIFACTS_DIR, f).exists()]
    shared_found = [f for f in shared if Path(ARTIFACTS_DIR, f).exists()]

    if len(specs_found) >= 1 and len(shared_found) >= 2:
        state.phases["architect"]["status"] = Status.SUCCESS.value
        log(f"Specs: {specs_found}", "SUCCESS")
        log(f"Shared: {shared_found}", "SUCCESS")
        success = True
    else:
        state.phases["architect"]["status"] = Status.FAILED.value
        log(f"Missing files. Specs: {specs_found}, Shared: {shared_found}", "ERROR")
        success = False

    save_state(state)
    return success


def phase_2_builders(state: PipelineState) -> Dict[str, bool]:
    log("═" * 50, "PHASE")
    log("PHASE 2: BUILDERS (Parallel)", "PHASE")
    log("DATA_ENGINEER + BACKEND_DEV + UI_DEV running in parallel", "INFO")
    log("═" * 50, "PHASE")

    state.current_phase = "builders"
    results = {}
    threads = []
    rate_limit_error = None

    def build(role: str):
        nonlocal rate_limit_error

        state.phases[role.lower()]["status"] = Status.RUNNING.value
        save_state(state)

        try:
            success = run_ralph(role, state.description) if state.ralph_mode else run_agent(role, state.description)[0]
            state.phases[role.lower()]["status"] = Status.SUCCESS.value if success else Status.FAILED.value
            save_state(state)
            results[role] = success
        except RateLimitError as e:
            rate_limit_error = e
            state.phases[role.lower()]["status"] = Status.PAUSED.value
            save_state(state)
            results[role] = False

    for role in ["DATA_ENGINEER", "BACKEND_DEV", "UI_DEV"]:
        t = threading.Thread(target=build, args=(role,))
        threads.append(t)
        t.start()
        time.sleep(2)  # Stagger starts

    for t in threads:
        t.join()

    if rate_limit_error:
        raise rate_limit_error

    return results


def phase_3_integrator(state: PipelineState) -> bool:
    log("═" * 50, "PHASE")
    log("PHASE 3: INTEGRATOR", "PHASE")
    log("Wires layers together, fixes mismatches", "INFO")
    log("═" * 50, "PHASE")

    state.current_phase = "integrator"
    state.phases["integrator"]["status"] = Status.RUNNING.value
    save_state(state)

    success = run_ralph("INTEGRATOR", state.description) if state.ralph_mode else run_agent("INTEGRATOR", state.description)[0]

    state.phases["integrator"]["status"] = Status.SUCCESS.value if success else Status.FAILED.value
    save_state(state)
    return success


def phase_4_auditor(state: PipelineState) -> Tuple[bool, str]:
    log("═" * 50, "PHASE")
    log("PHASE 4: AUDITOR", "PHASE")
    log("Security, quality, and spec compliance check", "INFO")
    log("═" * 50, "PHASE")

    state.current_phase = "auditor"
    state.phases["auditor"]["status"] = Status.RUNNING.value
    save_state(state)

    run_ralph("AUDITOR", state.description) if state.ralph_mode else run_agent("AUDITOR", state.description)

    audit_file = Path(PIPELINE_DIR) / "AUDIT_RESULT.md"
    result = "UNKNOWN"
    if audit_file.exists():
        content = audit_file.read_text().upper()
        result = "PASS" if ("RESULT: PASS" in content or "FINAL RESULT: PASS" in content) and "FAIL" not in content else "FAIL"

    passed = result == "PASS"
    state.phases["auditor"]["status"] = Status.SUCCESS.value if passed else Status.FAILED.value
    save_state(state)
    return passed, result


# =============================================================================
# MAIN PIPELINE
# =============================================================================

def print_summary(state: PipelineState, elapsed: float):
    print(f"\n{'═' * 50}")
    print(f"{Colors.BOLD}SUMMARY: {state.feature}{Colors.END}")
    print(f"{'═' * 50}")
    print(f"Time: {elapsed:.1f}s | Ralph: {'Yes' if state.ralph_mode else 'No'}")

    if state.paused_at:
        print(f"{Colors.YELLOW}⏸️  PAUSED at: {state.paused_at}{Colors.END}")
        print(f"{Colors.YELLOW}   Reason: {state.pause_reason}{Colors.END}")

    print()
    for phase, data in state.phases.items():
        s = data.get("status", "?")
        icon = "✅" if s == "success" else "❌" if s == "failed" else "⏸️" if s == "paused" else "⏳"
        print(f"  {icon} {phase.upper()}: {s}")

    print(f"{'═' * 50}\n")


def handle_rate_limit(state: PipelineState, phase: str, error: RateLimitError):
    state.paused_at = datetime.now().isoformat()
    state.pause_reason = str(error)
    state.current_phase = phase
    state.phases[phase]["status"] = Status.PAUSED.value
    save_state(state)

    print(f"""
{Colors.YELLOW}{'═' * 60}
⏸️  RATE LIMIT REACHED — PIPELINE PAUSED
{'═' * 60}

Paused at: {state.paused_at}
Phase: {phase.upper()}
Reason: {error}

To resume:
    python MekDiamond.py --resume

To check status:
    python MekDiamond.py --status

{'═' * 60}{Colors.END}
""")


def run_pipeline(feature: str, description: str, ralph: bool = False, resume: bool = False) -> bool:
    if resume:
        state = load_state()
        if not state:
            log("No pipeline to resume", "ERROR")
            return False
        if state.paused_at:
            log(f"Resuming from pause at {state.paused_at}", "INFO")
            state.paused_at = None
            state.pause_reason = None
            for phase, data in state.phases.items():
                if data.get("status") == Status.PAUSED.value:
                    data["status"] = Status.PENDING.value
            save_state(state)
        log(f"Resuming: {state.feature}", "INFO")
    else:
        setup_pipeline(feature)
        state = create_state(feature, description, ralph)
        save_state(state)
        log(f"Starting: {feature}", "INFO")

    start = time.time()

    try:
        if state.phases["architect"]["status"] not in [Status.SUCCESS.value]:
            if not phase_1_architect(state):
                return False

        if not all(state.phases[r]["status"] == Status.SUCCESS.value
                   for r in ["data_engineer", "backend_dev", "ui_dev"]):
            results = phase_2_builders(state)
            if sum(results.values()) < 2:
                log("Phase 2 failed (< 2 builders succeeded)", "ERROR")
                return False

        if state.phases["integrator"]["status"] != Status.SUCCESS.value:
            if not phase_3_integrator(state):
                return False

        passed, result = phase_4_auditor(state)
        print_summary(state, time.time() - start)

        if passed:
            log("PIPELINE PASSED ✅", "SUCCESS")
        else:
            log(f"PIPELINE FAILED ({result})", "ERROR")

        return passed

    except RateLimitError as e:
        handle_rate_limit(state, state.current_phase, e)
        return False


def main():
    print(f"""
{Colors.BOLD}╔════════════════════════════════════════════════════════════╗
║  MekDiamond — Stack-Agnostic Diamond Orchestrator          ║
║                                                            ║
║  Works with any language or framework.                     ║
║  ARCHITECT detects your stack and adapts automatically.    ║
║                                                            ║
║  Phase 1: ARCHITECT  (detects stack, creates specs)        ║
║  Phase 2: DATA_ENGINEER + BACKEND_DEV + UI_DEV (parallel)  ║
║  Phase 3: INTEGRATOR (wires everything together)           ║
║  Phase 4: AUDITOR    (security + quality gate)             ║
╚════════════════════════════════════════════════════════════╝{Colors.END}
""")

    parser = argparse.ArgumentParser(description="MekDiamond — Stack-Agnostic Diamond Orchestrator")
    parser.add_argument("feature", nargs="?", help="Feature name (kebab-case)")
    parser.add_argument("description", nargs="?", help="Feature description")
    parser.add_argument("--ralph", action="store_true", help="Ralph loop mode — iterate until complete")
    parser.add_argument("--resume", action="store_true", help="Resume a paused pipeline")
    parser.add_argument("--status", action="store_true", help="Show current pipeline status")
    args = parser.parse_args()

    if args.status:
        state = load_state()
        if state:
            print_summary(state, 0)
            if state.paused_at:
                print(f"{Colors.CYAN}To resume:{Colors.END}\n    python MekDiamond.py --resume\n")
        else:
            print("No active pipeline.")
        return

    if args.resume:
        state = load_state()
        if state:
            run_pipeline(state.feature, state.description, state.ralph_mode, resume=True)
        else:
            print("No paused pipeline found.")
        return

    if args.feature and args.description:
        run_pipeline(args.feature.replace(" ", "-").lower(), args.description, args.ralph)
    else:
        print(f"""
{Colors.CYAN}Usage:{Colors.END}
    python MekDiamond.py "feature-name" "Feature description"
    python MekDiamond.py "feature-name" "Description" --ralph
    python MekDiamond.py --resume
    python MekDiamond.py --status

{Colors.CYAN}Examples:{Colors.END}
    python MekDiamond.py "user-auth" "Add JWT authentication to the API"
    python MekDiamond.py "export-pdf" "Export reports as downloadable PDFs" --ralph
    python MekDiamond.py "dark-mode" "System-preference dark mode toggle" --ralph
    python MekDiamond.py "rate-limiting" "Add per-user API rate limiting" --ralph
        """)


if __name__ == "__main__":
    main()
