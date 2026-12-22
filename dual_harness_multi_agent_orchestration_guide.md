# Dual-Harness Multi-Agent Orchestration Guide (Hermes Agent + OpenCode)

## 1. Architecture Blueprint: Dual-Harness Hub-and-Spoke

This architecture runs **Hermes Agent** as the single central supervisor (**Orchestrator + Watchdog + Git Gatekeeper + Lane A builder**) and **OpenCode** as a parallel worker pool (**Lane B builder**) powered by rotating free providers. Both harnesses share the **same Git repository**, enforce **strictly disjoint directory ownership**, and report back to **one central Hermes coordinator** via a gitignored runtime bus so status updates never trigger merge conflicts.

```text
                        +---------------------------------------+
                        |        USER / HUMAN REVIEWER          |
                        +-------------------+-------------------+
                                            |
                                            v
+-----------------------------------------------------------------------------------+
| HARNESS 1: HERMES AGENT (Master Orchestrator, Watchdog, Git Gatekeeper)           |
|  - Splits work 50/50 (Lane A vs. Lane B)                                          |
|  - Spawns bounded Lane A leaf subagents (delegate_task, depth = 1)                |
|  - Launches detached Lane B OpenCode processes (opencode run --standalone ...)    |
|  - Monitors heartbeats, git status, % completion, 429 limits (via Python script)  |
|  - ONLY entity allowed to merge/rebase into `main` and push `main`                |
+-------------------+---------------------------+-----------------------------------+
                    |                           |
       delegate_task (sync batch)    detached OS subprocess + lock/semaphore
                    |                           |
                    v                           v
+-----------------------------------+   +-------------------------------------------+
| LANE A: Hermes Subagents (~50%)   |   | HARNESS 2: OpenCode Pool (~50%)           |
| Worktree: .worktrees/lane-a-*     |   | Worktree: .worktrees/lane-b-*             |
| Allowed dirs:                     |   | Allowed dirs:                             |
|   - scheduler/                    |   |   - telemetry/   (RAPL logger)            |
|   - integration/                  |   |   - data_pipeline/ (I(t), smart-city,DSFS)|
|   - tests/lane_a/                 |   |   - baselines/   (FIFO/DSFS/naive runners)|
|   - contracts/ (Orchestrator ONLY)|   |   - experiments/ (metrics & plots)        |
| Branch: feat/lane-a/<task-id>     |   |   - tests/lane_b/                         |
|                                   |   | Branch: feat/lane-b/<task-id>             |
+-------------------+---------------+   +--------------------+----------------------+
                    |                                        |
                    +------------> writes JSON <-------------+
                                   report & heartbeat
                                           |
                                           v
                  +--------------------------------------------------+
                  | .agent-ops/  (GITIGNORED local coordination bus) |
                  |   queue/pending/    (assigned task specs)        |
                  |   reports/          (worker JSON reports)        |
                  |   heartbeats/       (PID + timestamp + state)    |
                  |   logs/             (OpenCode NDJSON logs)       |
                  |   rate_limits.json  (per-provider cooldowns)     |
                  |   locks/            (git.lock, provider locks)   |
                  |   STATUS.md         (live consolidated board)    |
                  +--------------------------------------------------+
```

### Three Non-Negotiable Design Rules

* **Single Repo, Separate Git Worktrees (Not One Mutable Checkout):** Running two harnesses simultaneously inside the exact same physical checkout directory triggers `.git/index.lock` crashes, accidental `git add -A` cross-staging, and broken test runs while the other harness is mid-edit. Put both harnesses in the **same repository** using `git worktree add` inside `.worktrees/` (gitignored): each worker sees the full codebase, works on its own branch, and never collides with the other harness's staging index or half-written files.
* **Why `.agent-ops/` Must Be Gitignored:** If workers commit live status files, heartbeats, and logs onto feature branches, every single merge will conflict on status lines. Keeping `.agent-ops/` in `.gitignore` gives both harnesses a zero-conflict local message bus; Hermes summarizes final milestones into tracked `docs/PROGRESS.md` on `main` only during its serialized merge step.
* **Single-Writer Integration (`main` Push Rule):** Hermes subagents and OpenCode workers **commit and push only to their own feature branches** (`feat/lane-a/<id>` or `feat/lane-b/<id>`). **Only the Hermes Gatekeeper** ever rebases/merges onto `main` and executes `git push origin main`.

---

## 2. Pre-Flight Setup & Version Verification

Before launching parallel agents, verify your exact installed versions and live flags, because both Hermes and OpenCode updated CLI options and delegation defaults across late 2026 releases.

```bash
# 1. Verify Hermes version and check for updates (default limits vary across v0.23+ vs v1.0+)
hermes --version
hermes update --check

# 2. Verify OpenCode CLI flags (v1 vs v2 reorganized several CLI flags)
opencode run --help

# 3. Inspect LIVE free models available in OpenCode right now (free lineups rotate)
opencode models | grep -i free

# 4. Initialize Git hygiene and check clean baseline
git status
git branch -a
git remote -v

# 5. Add worktrees & runtime bus to .gitignore BEFORE creating them
printf "\n# Multi-agent orchestration runtime (never commit)\n.worktrees/\n.agent-ops/\n" >> .gitignore
git add .gitignore
git commit -m "chore: ignore multi-agent worktrees and runtime bus"
git push origin main

# 6. Create runtime bus directories
mkdir -p .agent-ops/{queue/pending,queue/done,reports,heartbeats,logs,locks}
```

Key platform nuances to keep in mind:
* **Hermes delegation defaults:** Since Hermes v1.0.0, `max_iterations` is unlimited by default, `max_concurrent_children` defaults to 10 (lower this explicitly to protect rate limits), and `max_spawn_depth` defaults to 1 (flat: manager -> leaf workers). Also, leaf subagents are blocked from calling `delegate_task`, `clarify`, `memory`, `send_message`, and `cronjob_manage`—which is why workers write reports to `.agent-ops/reports/` instead of trying to write shared memory.
* **OpenCode headless isolation:** Pass `--standalone` so each concurrent OpenCode worker runs its own private local server rather than colliding on the shared background service, and pass `--format json` so Hermes can parse tool calls, token counts, step completion, and errors mechanically without burning LLM tokens.
* **Free-model reality check:** OpenCode Console (formerly Zen) provides rotating free models requiring no API key inside OpenCode, and you can also plug in free-tier BYO keys (Google AI Studio, Groq, OpenRouter free models) or local Ollama/vLLM endpoints. Free hosted models strictly throttle requests per minute (RPM) and can rotate out, so never hardcode a single free model name across all workers.

---

## 3. Repository Structure & Folder Ownership Matrix (BD-01 Example)

Below is the exact folder separation mapped onto the **BD-01** project so neither harness touches the same directory:

| Path | Owner | Writable By | Purpose |
| :--- | :--- | :--- | :--- |
| `contracts/` | Orchestrator | **Hermes Orchestrator ONLY** | Shared JSON schemas, CLI interfaces, stage/report DTOs, carbon CSV column contract |
| `AGENTS.md`, `.hermes.md` | Orchestrator | **Hermes Orchestrator ONLY** | Shared agent rules auto-loaded by both Hermes and OpenCode |
| `pyproject.toml`, `requirements.txt` | Orchestrator | **Hermes Orchestrator ONLY** | Shared dependency lock; prevents conflicting package edits |
| `scheduler/` | **Lane A** | Hermes subagents | DAG parser, critical-path classifier ($\delta_v$), slack calculator, carbon-aware heuristic, Spark listener hook |
| `integration/` | **Lane A** | Hermes subagents | End-to-end BD-01 pipeline wiring + Spark 3.5 submission driver + smoke checks |
| `tests/lane_a/` | **Lane A** | Hermes subagents | Unit & integration tests strictly for `scheduler/` and `integration/` |
| `telemetry/` | **Lane B** | OpenCode workers | Intel RAPL `energy_uj` reader, wraparound handler, CSV stage logger |
| `data_pipeline/` | **Lane B** | OpenCode workers | Indian grid $I(t)$ trace cleaner/interpolator, smart-city CSV preprocessor, DSFS data segregator |
| `baselines/` | **Lane B** | OpenCode workers | Default Spark (FIFO/FAIR), DSFS energy-only, and naive carbon-only runner scripts |
| `experiments/` | **Lane B** | OpenCode workers | Result aggregator, $\text{gCO}_2$/energy/makespan/miss-rate plots, LaTeX/Markdown table generator |
| `tests/lane_b/` | **Lane B** | OpenCode workers | Unit tests strictly for `telemetry/`, `data_pipeline/`, `baselines/`, `experiments/` |
| `docs/PROGRESS.md` | Gatekeeper | **Hermes Orchestrator ONLY** | Tracked summary of merged features, commit SHAs, and test results |

**Contract-First Rule (Phase 0):** Before splitting into parallel lanes, the Hermes Orchestrator writes and commits `contracts/interfaces.py` (defining exact CSV column names, function signatures, and JSON payload formats) to `main` and pushes it. Only **after** `contracts/` is frozen do Lane A and Lane B worktrees branch off. If a worker needs a contract change, it **must not** edit `contracts/`—it writes an `icr_required` flag in its report JSON and pauses that task until Hermes updates `contracts/` and notifies both lanes to rebase.

---

## 4. Configuration Files (Copy-Paste Ready)

### 4.1 `~/.hermes/config.yaml` (Rate-Limit Safe Delegation & Fallback)

Pin all delegation limits explicitly so upgrades cannot silently unleash 10+ concurrent children or infinite turns:

```yaml
delegation:
  # Keep strictly capped to prevent RPM/TPM 429 storms on free or shared keys
  max_concurrent_children: 2
  # Flat topology: only top-level Hermes orchestrates; subagents are leaves
  max_spawn_depth: 1
  # Must be explicit integer (unlimited by default in Hermes v1.0.0+)
  max_iterations: 40
  # Idle timeout in seconds (resets on each API/tool call)
  child_timeout_seconds: 450

# Automatically step down on 429 / overload / connection errors
fallback_providers:
  - provider: "<your-secondary-provider>"
    model: "<secondary-model-id>"
  - provider: "<your-tertiary-free-or-local-provider>"
    model: "<tertiary-model-id>"
```

*(Optionally, run `hermes fallback add` interactively to populate `fallback_providers`, and inspect settings with `hermes config get delegation.max_concurrent_children`.)*

### 4.2 Root `AGENTS.md` (Auto-Loaded by Both Hermes and OpenCode)

Place this at the repository root. Hermes reads workspace context in priority order `.hermes.md` > `AGENTS.md` chain > `CLAUDE.md`, and OpenCode loads `AGENTS.md` natively:

```markdown
# Multi-Agent Collaboration Rules (STRICT — BOTH HARNESSES)

## 1. Directory Ownership
- You MUST ONLY create, edit, or delete files inside your assigned lane folders from the task prompt.
- NEVER modify `contracts/`, `AGENTS.md`, `.hermes.md`, `pyproject.toml`, `requirements.txt`, or `docs/PROGRESS.md` unless you are the Hermes Orchestrator.
- NEVER touch any file in the opposite lane (Lane A workers cannot touch Lane B dirs; Lane B workers cannot touch Lane A dirs).
- If you need an interface change in `contracts/`, DO NOT edit it—emit `"status": "blocked"`, `"blocker_type": "icr_required"` in your report JSON and exit cleanly.

## 2. Git Safety
- Work ONLY in your assigned git worktree and branch (`feat/lane-a/<task-id>` or `feat/lane-b/<task-id>`).
- NEVER run `git push origin main`, `git checkout main`, `git merge main`, `git reset --hard`, or `git push --force`.
- NEVER run `git add .` or `git add -A`. Stage ONLY explicit owned paths: `git add <owned_dir>/`.
- Push your feature branch after every passing feature commit: `git push -u origin <your-branch>`.
- Run your lane's targeted unit tests before committing. Do not commit broken code.

## 3. Coordination & Reporting
- All status updates, blockers, and final summaries MUST be written as valid JSON to `.agent-ops/reports/<task-id>.json`.
- Update `.agent-ops/heartbeats/<task-id>.json` at task start, after every major step, and at exit.
- Keep responses concise; put detailed logs in `.agent-ops/logs/`.

## 4. Token & Rate-Limit Discipline
- Read only the files needed for your task + `contracts/`. Do NOT recursively dump the entire repository.
- On HTTP 429 / rate limit errors, stop immediately, update heartbeat `"state": "rate_limited"`, and record the error in your report JSON so the Orchestrator can back off or rotate providers.
```

### 4.3 `.agent-ops/ownership.yaml` (Machine-Enforced Path Map)

```yaml
orchestrator_only:
  - "contracts/"
  - "AGENTS.md"
  - ".hermes.md"
  - "pyproject.toml"
  - "requirements.txt"
  - "docs/PROGRESS.md"

lanes:
  lane_a:
    harness: "hermes"
    allowed_prefixes:
      - "scheduler/"
      - "integration/"
      - "tests/lane_a/"
  lane_b:
    harness: "opencode"
    allowed_prefixes:
      - "telemetry/"
      - "data_pipeline/"
      - "baselines/"
      - "experiments/"
      - "tests/lane_b/"
```

---

## 5. Rate-Limit Governance & Multi-Provider Pacing

Free tiers throttle aggressively when multiple agents fire tool loops simultaneously. Enforce these four controls so neither harness stalls in `429 Too Many Requests` loops:

### 5.1 Concurrency Budget

| Layer | Default Safe Cap | Why |
| :--- | :--- | :--- |
| Hermes Orchestrator | 1 active turn | Coordinates, validates, merges; avoids competing with workers |
| Hermes Lane A Subagents | **2 concurrent max** (`max_concurrent_children: 2`) | Shared provider RPM ceiling |
| OpenCode Lane B Workers | **1 worker per free model** (max 2–3 total across *distinct* providers/models) | Prevents two workers fighting the same free model bucket |
| Nested delegation | **Disabled** (`max_spawn_depth: 1`) | Prevents exponential fan-out ($3 \times 3 = 9+$ simultaneous callers) |

### 5.2 Per-Provider Token Bucket & Cooldown Policy

Maintain `.agent-ops/rate_limits.json` and update it automatically in the launcher script before spawning any OpenCode task:

```json
{
  "providers": {
    "opencode_free_slot_1": {
      "model": "<exact-id-from-opencode-models>",
      "max_concurrent": 1,
      "min_gap_seconds": 15,
      "cooldown_until_epoch": 0,
      "consecutive_429": 0,
      "daily_calls": 0
    },
    "opencode_free_slot_2": {
      "model": "<different-free-provider/model-id>",
      "max_concurrent": 1,
      "min_gap_seconds": 15,
      "cooldown_until_epoch": 0,
      "consecutive_429": 0,
      "daily_calls": 0
    },
    "local_ollama_backup": {
      "model": "ollama/<local-coder-model>",
      "max_concurrent": 1,
      "min_gap_seconds": 2,
      "cooldown_until_epoch": 0,
      "consecutive_429": 0,
      "daily_calls": 0
    }
  }
}
```

* **Backoff formula on 429 / quota / timeout:** `cooldown = min(900, 60 * (2 ** (consecutive_429 - 1))) + random(5, 20)` seconds. On success, reset `consecutive_429 = 0`.
* **Staggered launch jitter:** Wait `random(5, 12)` seconds between starting consecutive workers so requests never burst simultaneously on the exact same second.
* **Provider rotation order:** Pick the available slot where `now >= cooldown_until_epoch` with the lowest `daily_calls`. If every free hosted slot is cooling down, fall back to local Ollama/LM Studio (zero API cost) or pause Lane B briefly while Hermes continues Lane A work.
* **Zero-LLM monitoring rule:** Never spend LLM turns asking *"is OpenCode done yet?"* every 30 seconds. Use Hermes's `execute_code` or a plain Python/Bash watchdog script to poll PIDs, `.agent-ops/heartbeats/`, `git status`, and `.agent-ops/logs/*.jsonl` at zero token cost.

---

## 6. Centralized Reporting & Watchdog Protocol

Every Hermes subagent **and** every OpenCode worker reports exclusively to the single Hermes Orchestrator using the exact JSON contracts below.

### 6.1 Task Assignment Spec (`.agent-ops/queue/pending/<task-id>.json`)

```json
{
  "task_id": "B-01-rapl-reader",
  "lane": "lane_b",
  "harness": "opencode",
  "branch": "feat/lane-b/B-01-rapl-reader",
  "worktree": ".worktrees/lane-b-B-01",
  "allowed_prefixes": ["telemetry/", "tests/lane_b/"],
  "objective": "Implement Intel RAPL energy_uj reader with wraparound handling and SparkListener CSV logger matching contracts/interfaces.py.",
  "acceptance_tests": ["pytest tests/lane_b/test_rapl.py -q"],
  "depends_on": ["P0-contracts"],
  "priority": 1,
  "max_runtime_seconds": 600
}
```

### 6.2 Heartbeat File (`.agent-ops/heartbeats/<task-id>.json`)

```json
{
  "task_id": "B-01-rapl-reader",
  "harness": "opencode",
  "model": "<provider/model>",
  "pid": 41208,
  "state": "running",
  "progress_pct": 60,
  "current_step": "Writing wraparound unit tests in tests/lane_b/test_rapl.py",
  "updated_at_epoch": 1766381200
}
```

Allowed `state` values: `queued | starting | running | testing | committed | rate_limited | blocked | failed | done`.

### 6.3 Final Worker Report (`.agent-ops/reports/<task-id>.json`)

```json
{
  "task_id": "B-01-rapl-reader",
  "lane": "lane_b",
  "harness": "opencode",
  "model_used": "<provider/model>",
  "status": "done",
  "branch": "feat/lane-b/B-01-rapl-reader",
  "commit_sha": "a1b2c3d",
  "pushed_to_remote": true,
  "files_changed": [
    "telemetry/rapl_reader.py",
    "tests/lane_b/test_rapl.py"
  ],
  "tests_run": "pytest tests/lane_b/test_rapl.py -q",
  "tests_passed": true,
  "summary": "Implemented RAPL package+DRAM reader with max_energy_range_uj wraparound and mock sysfs unit tests.",
  "blocker_type": null,
  "notes_for_orchestrator": "Ready for path-guard check and integration merge."
}
```

### 6.4 Watchdog Dashboard (`.agent-ops/STATUS.md`)

```markdown
# BD-01 Multi-Harness Status Board
Updated: 2026-12-22 11:30 IST | Integration HEAD: `abc1234` | Total Progress: 4/8 features (50%)

| Task | Lane | Harness | Model | State | % | Branch | Pushed | Heartbeat Age | Notes |
| :--- | :--- | :--- | :--- | :--- | :-: | :--- | :-: | :-: | :--- |
| P0-contracts | core | hermes | primary | merged | 100 | main | yes | - | Baseline frozen |
| A-01-dag-slack | lane_a | hermes-sub | primary | committed | 100 | feat/lane-a/A-01-dag-slack | yes | 12s | Awaiting merge |
| B-01-rapl-reader | lane_b | opencode | free-slot-1 | running | 60 | feat/lane-b/B-01-rapl-reader | no | 18s | Writing unit tests |
| B-02-carbon-csv | lane_b | opencode | free-slot-2 | rate_limited | 20 | feat/lane-b/B-02-carbon-csv | no | 95s | Cooldown 120s |
```

Watchdog rules:
* **Stale heartbeat (> 300s while PID dead or idle):** Mark `failed`, inspect last 40 lines of `.agent-ops/logs/<task-id>.jsonl`, and reschedule on the next available provider slot.
* **Hermes subagent continuation:** If a Lane A Hermes child stopped mid-work due to iteration budget or interruption, resume it with `delegate_task(action="continue", subagent_id=..., message=...)` rather than restarting from scratch.

---

## 7. Conflict-Free Git Workflow & Frequent Feature Pushes

### 7.1 Branching & Worktree Creation (Per Feature)

```bash
# Create isolated worktree for Lane B task B-01
git fetch origin main
git worktree add -b feat/lane-b/B-01-rapl-reader .worktrees/lane-b-B-01 origin/main

# Create isolated worktree for Lane A task A-01
git worktree add -b feat/lane-a/A-01-dag-slack .worktrees/lane-a-A-01 origin/main
```

### 7.2 Frequent Feature Push Flow (Two-Stage Safety)

1. **Stage 1 — Worker Push (Immediate Backup, Zero Conflict):**

```bash
# Inside .worktrees/<lane>-<task-id>
git status --short
git add telemetry/ tests/lane_b/           # explicit owned paths ONLY
git commit -m "feat(lane-b): implement RAPL energy_uj reader [B-01]"
git push -u origin feat/lane-b/B-01-rapl-reader
```

2. **Stage 2 — Hermes Serialized Integration Merge (Single Writer to `main`):**

```bash
flock -w 120 .agent-ops/locks/git.lock bash -c '
  set -euo pipefail
  BRANCH="$1"
  TASK_ID="$2"
  LANE="$3"

  git fetch origin
  # 1. Verify NO files outside owned lane were touched
  python3 .agent-ops/scripts/check_ownership.py --lane "$LANE" --base origin/main --head "origin/$BRANCH"

  # 2. Switch to clean root checkout of main
  git checkout main
  git pull --ff-only origin main

  # 3. Attempt clean rebase/merge of the feature branch
  git checkout -B "_integrate/$TASK_ID" "origin/$BRANCH"
  git rebase origin/main

  # 4. Run lane tests + quick cross-lane import/smoke check
  pytest -q

  # 5. Fast-forward main and push immediately
  git checkout main
  git merge --ff-only "_integrate/$TASK_ID"
  git push origin main

  # 6. Cleanup temporary branch
  git branch -D "_integrate/$TASK_ID"
' _ "$BRANCH" "$TASK_ID" "$LANE"
```

After merging and pushing `main`, Hermes removes the finished worktree:

```bash
git worktree remove .worktrees/lane-b-B-01
```

### 7.3 Fallback If You Must Use Literally One Shared Working Directory (No Worktrees)

1. Disable parallel `git commit` / `git checkout` / `git push` inside **all** workers.
2. Never create separate feature branches while sharing one working tree—branch switching breaks the other harness mid-edit.
3. Hermes acquires `flock .agent-ops/locks/git.lock`, inspects `git status --porcelain`, verifies **only** that lane's folder changed when staging (`git add <owned_folder>/` — never `git add -A`), runs tests for that folder, commits `[task-id]`, and pushes `origin main` sequentially.

---

## 8. Helper Scripts (Zero-Token Enforcement & Launchers)

### 8.1 Path-Ownership Guard (`.agent-ops/scripts/check_ownership.py`)

```python
#!/usr/bin/env python3
import argparse, subprocess, sys, yaml
from pathlib import Path

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--lane", required=True)
    p.add_argument("--base", default="origin/main")
    p.add_argument("--head", default="HEAD")
    args = p.parse_args()

    cfg = yaml.safe_load(Path(".agent-ops/ownership.yaml").read_text())
    allowed = cfg["lanes"][args.lane]["allowed_prefixes"]
    locked = cfg["orchestrator_only"]

    out = subprocess.check_output(
        ["git", "diff", "--name-only", f"{args.base}...{args.head}"], text=True
    )
    changed = [line.strip() for line in out.splitlines() if line.strip()]
    violations = []
    for f in changed:
        if any(f == lk or f.startswith(lk) for lk in locked):
            violations.append((f, "touches orchestrator-only file"))
        elif not any(f.startswith(pref) for pref in allowed):
            violations.append((f, f"outside allowed prefixes {allowed}"))

    if violations:
        print(f"OWNERSHIP VIOLATION for {args.lane}:", file=sys.stderr)
        for f, reason in violations:
            print(f"  - {f}: {reason}", file=sys.stderr)
        sys.exit(1)
    print(f"OK: {len(changed)} file(s) strictly within {args.lane} ownership.")

if __name__ == "__main__":
    main()
```

### 8.2 Rate-Limited OpenCode Launcher (`.agent-ops/scripts/run_opencode_worker.sh`)

```bash
#!/usr/bin/env bash
set -euo pipefail

TASK_ID="$1"
WORKTREE="$2"
PROMPT_FILE="$3"
SLOT_KEY="$4"      # e.g., opencode_free_slot_1
MODEL="$5"         # e.g., exact string from: opencode models | grep -i free
MAX_SEC="${6:-600}"

LOG_FILE="$(pwd)/.agent-ops/logs/${TASK_ID}.jsonl"
LOCK_FILE="$(pwd)/.agent-ops/locks/${SLOT_KEY}.lock"
HB_FILE="$(pwd)/.agent-ops/heartbeats/${TASK_ID}.json"
ROOT_DIR="$(pwd)"

# Acquire slot lock so max 1 worker hits this free model bucket at once
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "Slot $SLOT_KEY busy; requeue $TASK_ID" >&2
  exit 75
fi

# Stagger launch jitter (5-12s) to avoid synchronized bursts
sleep $(( (RANDOM % 8) + 5 ))

# Record starting heartbeat
python3 - <<EOF
import json, os, time
json.dump({
  "task_id": "$TASK_ID", "harness": "opencode", "model": "$MODEL",
  "pid": os.getpid(), "state": "running", "progress_pct": 5,
  "current_step": "Launched OpenCode worker", "updated_at_epoch": int(time.time())
}, open("$HB_FILE", "w"), indent=2)
EOF

# Run OpenCode strictly inside its isolated worktree
set +e
(
  cd "$WORKTREE"
  timeout "$MAX_SEC" opencode run \
    --standalone \
    --auto \
    --format json \
    --model "$MODEL" \
    --file "${ROOT_DIR}/AGENTS.md" \
    --file "${ROOT_DIR}/contracts/interfaces.py" \
    "$(cat "$PROMPT_FILE")"
) > "$LOG_FILE" 2>&1
RC=$?
set -e

# Detect rate-limit errors in NDJSON log and update cooldowns
python3 - <<EOF
import json, random, time
from pathlib import Path
log = Path("$LOG_FILE").read_text(errors="ignore").lower()
rl_hit = any(k in log for k in ["429", "rate limit", "rate_limit", "too many requests", "quota exceeded"])
rl_path = Path("${ROOT_DIR}/.agent-ops/rate_limits.json")
data = json.loads(rl_path.read_text())
slot = data["providers"]["$SLOT_KEY"]
slot["daily_calls"] = slot.get("daily_calls", 0) + 1
if rl_hit:
    slot["consecutive_429"] = slot.get("consecutive_429", 0) + 1
    backoff = min(900, 60 * (2 ** (slot["consecutive_429"] - 1))) + random.randint(5, 20)
    slot["cooldown_until_epoch"] = int(time.time()) + backoff
else:
    slot["consecutive_429"] = 0
rl_path.write_text(json.dumps(data, indent=2))

hb = {
  "task_id": "$TASK_ID", "harness": "opencode", "model": "$MODEL",
  "pid": 0,
  "state": "rate_limited" if rl_hit else ("done" if $RC == 0 else "failed"),
  "progress_pct": 100 if $RC == 0 and not rl_hit else 0,
  "current_step": f"Exited rc={int($RC)} rl_hit={rl_hit}",
  "updated_at_epoch": int(time.time())
}
Path("$HB_FILE").write_text(json.dumps(hb, indent=2))
EOF
exit "$RC"
```

---

## 9. Copy-Paste Master Supervisor Prompt for Hermes

```text
You are the MASTER ORCHESTRATOR, WATCHDOG, and GIT GATEKEEPER for this repository (BD-01).
Two coding harnesses operate in parallel on this same repo:
- Harness 1 (YOU + your bounded Hermes leaf subagents) owns Lane A (`scheduler/`, `integration/`, `tests/lane_a/`) plus `contracts/`, `AGENTS.md`, `docs/PROGRESS.md`, and ALL merges/pushes to `main`.
- Harness 2 (OpenCode CLI using rotating free providers) owns Lane B (`telemetry/`, `data_pipeline/`, `baselines/`, `experiments/`, `tests/lane_b/`).

STRICT OPERATING PROTOCOL:
1. Phase 0 — Freeze Contracts & Verify Tools:
   - Run `opencode run --help` and `opencode models | grep -i free` to populate `.agent-ops/rate_limits.json` with live free models (max 1 concurrent worker per model; leave local Ollama/fallback ready if available).
   - Verify `.agent-ops/` and `.worktrees/` are gitignored.
   - Ensure `contracts/interfaces.py` defines clean, complete interfaces between Lane A and Lane B. Commit & push `contracts/` to `main` FIRST before spawning any parallel workers.

2. Phase 1 — Partition Work 50/50:
   - Create discrete, testable feature specs in `.agent-ops/queue/pending/<task-id>.json`.
   - Balance ~50% in Lane A (Hermes subagents) and ~50% in Lane B (OpenCode workers).
   - Every task MUST have: `task_id`, `lane`, `branch`, `worktree`, `allowed_prefixes`, `objective`, `acceptance_tests`, and `depends_on`.

3. Phase 2 — Parallel Dispatch (Rate-Limit Safe):
   - Keep `delegation.max_concurrent_children <= 2` and `max_spawn_depth = 1`. Do NOT allow any subagent to spawn children.
   - For Lane A: create isolated git worktrees (`.worktrees/lane-a-<task-id>` on `feat/lane-a/<task-id>`), then dispatch up to 2 leaf subagents via `delegate_task`, instructing them to edit ONLY `allowed_prefixes`, run tests, commit explicit paths, push their feature branch, and write `.agent-ops/reports/<task-id>.json`.
   - For Lane B: create isolated git worktrees (`.worktrees/lane-b-<task-id>` on `feat/lane-b/<task-id>`), select an un-throttled free provider slot from `.agent-ops/rate_limits.json`, and launch `.agent-ops/scripts/run_opencode_worker.sh` as a background OS process (`nohup ... &`) using our OpenCode Worker Prompt Template. Never run two workers on the same free model bucket at once.

4. Phase 3 — Zero-Token Watchdog Loop:
   - Do NOT waste LLM calls polling continuously. Run a short Python script via `execute_code` / terminal every monitoring cycle to:
     a) Check live OS PIDs and heartbeat ages in `.agent-ops/heartbeats/*.json` (mark stale > 300s as failed).
     b) Check `git status --short` and latest commit SHAs across all `.worktrees/*`.
     c) Check `.agent-ops/rate_limits.json` cooldowns and count 429 hits.
     d) Collect finished reports from `.agent-ops/reports/*.json`.
     e) Regenerate `.agent-ops/STATUS.md` with overall % completion and per-task status.
   - Only wake your reasoning loop when a task finishes, fails, hits a rate limit, or requests an Interface Change Request (`blocker_type: "icr_required"`).

5. Phase 4 — Single-Writer Git Gatekeeper (Frequent Feature Pushes):
   - Whenever ANY worker reports `"status": "done"`:
     a) Acquire `.agent-ops/locks/git.lock` (`flock`).
     b) Run `python3 .agent-ops/scripts/check_ownership.py --lane <lane> --base origin/main --head origin/<branch>`. If it fails, REJECT the branch and requeue a fix task scoped strictly to owned paths.
     c) Rebase onto latest `origin/main` in a temporary `_integrate/<task-id>` branch.
     d) Run the task's acceptance tests + cross-lane import/smoke test.
     e) Fast-forward `main`, update `docs/PROGRESS.md` with task ID + SHA + test result, commit docs, and `git push origin main`.
     f) Remove the finished worktree (`git worktree remove ...`) and move the task spec to `.agent-ops/queue/done/`.
   - Never merge two branches simultaneously; process merges strictly one by one.

6. Phase 5 — Recovery & Escalation:
   - On `rate_limited`: leave the slot in cooldown, rotate that task to another healthy free-provider slot (or your configured backup/local model), and continue Lane A work without stalling.
   - On `icr_required`: evaluate the requested contract change yourself; if approved, update `contracts/` directly on `main`, push, and instruct blocked tasks to rebase onto `origin/main`.
   - On rebase conflict: abort the rebase cleanly, inspect `git diff`, resolve strictly inside your Orchestrator turn, re-run tests, and only then push `main`.
   - Report progress to me concisely after each merged feature using the table from `.agent-ops/STATUS.md`.
```

---

## 10. Copy-Paste OpenCode Worker Prompt Template (Lane B)

```text
You are a bounded LANE B worker running inside OpenCode on task `<TASK_ID>`.
Work ONLY inside the current working directory (your isolated git worktree on branch `<BRANCH>`).

STRICT BOUNDARIES:
- Allowed paths to create/edit/delete: <ALLOWED_PREFIXES> (e.g., `telemetry/`, `tests/lane_b/`)
- FORBIDDEN paths (READ-ONLY): `contracts/`, `AGENTS.md`, `pyproject.toml`, `requirements.txt`, `scheduler/`, `integration/`, `tests/lane_a/`, `docs/`
- Read `AGENTS.md` and `contracts/interfaces.py` first. Do NOT dump unrelated folders.

TASK OBJECTIVE:
<OBJECTIVE>

ACCEPTANCE TESTS (MUST PASS BEFORE COMMIT):
<ACCEPTANCE_TESTS>

REQUIRED EXECUTION STEPS:
1. Implement the feature strictly inside <ALLOWED_PREFIXES>, matching every signature and schema in `contracts/interfaces.py`.
2. Write/update unit tests inside `tests/lane_b/`.
3. Run the acceptance tests. Fix failures until they pass (or report blocker if caused by `contracts/`).
4. Verify scope: run `git status --short` and verify NO forbidden path was modified.
5. Stage ONLY explicit owned paths: `git add <OWNED_DIR_1> <OWNED_DIR_2>`.
6. Commit: `git commit -m "feat(lane-b): <SHORT_DESC> [<TASK_ID>]"`.
7. Push ONLY your feature branch: `git push -u origin <BRANCH>`. (NEVER touch `main`.)
8. Write valid JSON report to `<ROOT_DIR>/.agent-ops/reports/<TASK_ID>.json` with keys:
   `task_id`, `lane`, `harness`, `model_used`, `status` ("done"|"blocked"|"failed"), `branch`, `commit_sha`, `pushed_to_remote`, `files_changed`, `tests_run`, `tests_passed`, `summary`, `blocker_type` (null|"icr_required"|"test_failure"|"rate_limit"), `notes_for_orchestrator`.
9. If you need a change to `contracts/`, do NOT edit it—set `"status": "blocked"`, `"blocker_type": "icr_required"`, explain what signature is needed, and stop immediately.
10. Stop cleanly once the report JSON is written.
```

---

## 11. Failure Modes & Recovery Playbook

| Symptom | Root Cause | Immediate Action |
| :--- | :--- | :--- |
| **`429` / `quota exceeded` storm across OpenCode** | Two workers hitting the same free provider or no launch gap | Ensure `flock` lock per slot; let launcher apply exponential backoff; rotate task to an alternate free model from `opencode models \| grep -i free` or local Ollama |
| **Hermes `delegate_task` hitting rate limits** | Too many parallel children or runaway turn loop | Cap `delegation.max_concurrent_children: 2` and `max_iterations: 40`; verify `fallback_providers` in `~/.hermes/config.yaml` |
| **`.git/index.lock: File exists`** | Two commands hit the same worktree/index simultaneously | Never share one worktree between two active processes; ensure all merges run inside `flock .agent-ops/locks/git.lock` |
| **Path-guard rejects a feature branch** | Worker accidentally edited a file in the opposite lane or `contracts/` | Revert only the offending file on that branch, requeue cleanly, or handle legitimate contract updates in Phase 0/ICR |
| **Worker silent / dead PID (> 300s stale heartbeat)** | Hung tool call, CLI crash, or dropped network stream | Kill orphan PID, inspect tail of `.agent-ops/logs/<task-id>.jsonl`, check `git status` in its worktree, re-dispatch from last clean commit (use `delegate_task(action="continue", ...)` for Hermes children) |
| **Rebase conflict during Stage 2 merge** | Shared file or indirect edit drifted from `origin/main` | Abort rebase (`git rebase --abort`), inspect `check_ownership.py` output, resolve strictly inside Hermes Orchestrator's turn, re-run full smoke tests before pushing `main` |
| **Both lanes blocked waiting on each other** | Missing or ambiguous interface contract | Freeze code, update `contracts/interfaces.py` once on `main`, push `main`, rebase active branches, resume |

### Recommended First Execution Sequence for BD-01
1. Run Section 2 pre-flight commands and create `AGENTS.md`, `~/.hermes/config.yaml`, `.agent-ops/ownership.yaml`, and the two scripts in Section 8.
2. Paste the **Master Supervisor Prompt** (Section 9) into Hermes with instruction: *"Execute Phase 0 and show me `contracts/interfaces.py` + the 50/50 task queue before spawning Phase 2 workers."*
3. Once you approve the 50/50 task split, let Hermes launch Lane A (`A-01-dag-slack`, `A-02-carbon-heuristic`) and Lane B (`B-01-rapl-reader`, `B-02-carbon-csv`) in parallel, watching `.agent-ops/STATUS.md` and `opencode stats` for live progress and token usage.