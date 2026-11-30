import os
import sys
from pathlib import Path
import requests
from requests.auth import HTTPBasicAuth
from dotenv import load_dotenv

# ==============================================================================
# 1. CREDENTIALS CONFIGURATION
# Recommended: Store in ~/.jira.env or local .env (add .env to .gitignore).
# Fallback: Paste directly into the three FALLBACK_* strings below if not using .env.
# ==============================================================================
load_dotenv(Path.home() / ".jira.env")
load_dotenv()

FALLBACK_JIRA_URL = "https://malikshazilms04.atlassian.net"   # <-- Your Jira site URL
FALLBACK_JIRA_EMAIL = "malikshazilms04@gmail.com"               # <-- Your Atlassian account email
FALLBACK_JIRA_API_TOKEN = "ATATT3xFfGF0lDKn_WELgtVRWpNRusja9MlgELg93-rXDb7rLmTXSSEJTaCYgG5mdJSAL4TxYuvZCrASQUq7jI0dc_-YCUPf6abIa2Cq5Siv_ajcw5tYi2_RQfBIFA36thKg2f17Jd44-Si9TB0at0sY5kkF4_IyAZOdN-ZQfP7NUfgRs36MW-g=F096F15B" # <-- Your 1-year API token

JIRA_URL = (os.getenv("JIRA_URL") or os.getenv("JIRA_BASE_URL") or FALLBACK_JIRA_URL).rstrip("/")
JIRA_EMAIL = os.getenv("JIRA_EMAIL") or FALLBACK_JIRA_EMAIL
JIRA_API_TOKEN = os.getenv("JIRA_API_TOKEN") or FALLBACK_JIRA_API_TOKEN
PROJECT_KEY = "P2P"

if "PASTE_YOUR" in JIRA_API_TOKEN or "your-workspace" in JIRA_URL:
    sys.exit("ERROR: Set JIRA_URL, JIRA_EMAIL, and JIRA_API_TOKEN in ~/.jira.env, .env, or FALLBACK_* constants.")

AUTH = HTTPBasicAuth(JIRA_EMAIL, JIRA_API_TOKEN)
HEADERS = {"Accept": "application/json", "Content-Type": "application/json"}


# ==============================================================================
# 2. JIRA METADATA AUTO-DISCOVERY (Board, Epics, Assignees, Story Points Field)
# ==============================================================================
def api_get(path: str, params: dict | None = None) -> dict | list:
    r = requests.get(f"{JIRA_URL}{path}", headers=HEADERS, auth=AUTH, params=params)
    r.raise_for_status()
    return r.json()


def api_post(path: str, payload: dict) -> dict | None:
    r = requests.post(f"{JIRA_URL}{path}", headers=HEADERS, auth=AUTH, json=payload)
    if not r.ok:
        raise RuntimeError(f"POST {path} failed ({r.status_code}): {r.text}")
    return r.json() if r.text else None


def get_board_id() -> int:
    data = api_get("/rest/agile/1.0/board", {"projectKeyOrId": PROJECT_KEY})
    boards = data.get("values", [])
    if not boards:
        raise RuntimeError(f"No Scrum/Kanban board found for project {PROJECT_KEY}.")
    return boards[0]["id"]


def get_story_points_field_id() -> str | None:
    meta = api_get(
        "/rest/api/3/issue/createmeta",
        {"projectKeys": PROJECT_KEY, "issuetypeNames": "Story", "expand": "projects.issuetypes.fields"},
    )
    projects = meta.get("projects", [])
    if projects and projects[0].get("issuetypes"):
        screen_fields = projects[0]["issuetypes"][0].get("fields", {})
        for fid, fmeta in screen_fields.items():
            if fmeta.get("name", "").strip().lower() in ("story points", "story point estimate"):
                return fid
    return None


def get_subtask_issue_type_name() -> str:
    meta = api_get("/rest/api/3/issue/createmeta", {"projectKeys": PROJECT_KEY})
    projects = meta.get("projects", [])
    if projects:
        for it in projects[0].get("issuetypes", []):
            if it.get("subtask"):
                return it["name"]
    return "Sub-task"


def resolve_team_accounts() -> dict[str, str]:
    users = api_get("/rest/api/3/user/assignable/search", {"project": PROJECT_KEY})
    lookup: dict[str, str] = {}
    for u in users:
        name = u.get("displayName", "").strip().lower()
        acc_id = u["accountId"]
        lookup[name] = acc_id
        for token in name.split():
            if len(token) > 2:
                lookup.setdefault(token, acc_id)
    return lookup


def match_assignee(assignee_hint: str, team_map: dict[str, str]) -> str | None:
    hint = assignee_hint.strip().lower()
    if hint in team_map:
        return team_map[hint]
    for part in hint.split():
        if part in team_map:
            return team_map[part]
    return None


def resolve_epics() -> dict[str, str]:
    jql = f'project = {PROJECT_KEY} AND issuetype = Epic ORDER BY key ASC'
    res = api_get("/rest/api/3/search/jql", {"jql": jql, "fields": "summary", "maxResults": 50})
    epics: dict[str, str] = {}
    for issue in res.get("issues", []):
        key = issue["key"]
        summary = issue["fields"]["summary"].lower()
        epics[key.lower()] = key
        for tag in ("e1", "e2", "e3", "e4", "e5", "e6"):
            if tag in summary:
                epics[tag] = key
        if "protocol" in summary or "reliability" in summary or "udp" in summary:
            epics.setdefault("E1", key)
        if "discovery" in summary or "membership" in summary:
            epics.setdefault("E2", key)
        if "group" in summary or "chat" in summary or "communication" in summary:
            epics.setdefault("E3", key)
        if "file" in summary or "storage" in summary:
            epics.setdefault("E4", key)
        if "test" in summary or "qa" in summary or "integration" in summary:
            epics.setdefault("E5", key)
        if "doc" in summary or "release" in summary:
            epics.setdefault("E6", key)
    return epics


# ==============================================================================
# 3. ATLASSIAN DOCUMENT FORMAT (ADF) BUILDER (Connextra + AC + Native Checklists)
# ==============================================================================
def build_story_adf(story: dict) -> dict:
    def heading(level: int, text: str) -> dict:
        return {
            "type": "heading",
            "attrs": {"level": level},
            "content": [{"type": "text", "text": text}],
        }

    def paragraph(text: str, bold_prefix: str = "") -> dict:
        content = []
        if bold_prefix:
            content.append({"type": "text", "text": bold_prefix, "marks": [{"type": "strong"}]})
        content.append({"type": "text", "text": text})
        return {"type": "paragraph", "content": content}

    def bullet_list(items: list[str]) -> dict:
        return {
            "type": "bulletList",
            "content": [
                {
                    "type": "listItem",
                    "content": [{"type": "paragraph", "content": [{"type": "text", "text": item}]}],
                }
                for item in items
            ],
        }

    def task_list(list_id: str, items: list[str]) -> dict:
        return {
            "type": "taskList",
            "attrs": {"localId": list_id},
            "content": [
                {
                    "type": "taskItem",
                    "attrs": {"localId": f"{list_id}-{idx}", "state": "TODO"},
                    "content": [{"type": "text", "text": item}],
                }
                for idx, item in enumerate(items, start=1)
            ],
        }

    connextra = (
        f"As a {story['role']}, I want {story['want']}, so that {story['so_that']}."
    )

    dor_items = [
        "Sprint 1 baseline code merged cleanly on develop branch",
        "Protocol opcodes, wire layout, and C++ module headers agreed across team",
        "Fibonacci story point estimate and assignee confirmed",
    ]
    dod_items = [
        "C++17 implementation compiles cleanly with -Wall -Wextra and zero memory leaks",
        "Unit / integration test cases executed and passing",
        "Pull request linked with [P2P-XX], peer-reviewed, and merged to develop",
    ]

    blocks = [
        heading(3, "User Story"),
        paragraph(connextra),
        heading(3, "Technical Scope"),
        paragraph(story["technical_notes"]),
        heading(3, "Acceptance Criteria"),
        bullet_list(story["acceptance_criteria"]),
        heading(3, "Definition of Ready (DoR)"),
        task_list(f"dor-{story['code']}", dor_items),
        heading(3, "Definition of Done (DoD)"),
        task_list(f"dod-{story['code']}", dod_items),
    ]
    return {"type": "doc", "version": 1, "content": blocks}


# ==============================================================================
# 4. BACKLOG DEFINITION (Sprint 2 Active | Sprint 3 & 4 in Backlog)
# Fibonacci Points: 1, 2, 3, 5, 8 (Sprint 2 Total = 31 Points across 9 Stories)
# ==============================================================================
SPRINT_2_META = {
    "name": "Sprint 2 - Module Completion, Unit Testing & Core Transport Integration",
    "startDate": "2026-12-01T09:00:00.000+05:00",
    "endDate": "2026-12-07T23:59:00.000+05:00",
    "goal": (
        "Complete unit tests for Peer Discovery & RDT, integrate Discovery+RDT into a multi-stream "
        "transport core, and finish Group Chat & Distributed File Storage (R>=2 + multi-source download) with unit tests."
    ),
}

STORIES = [
    # --------------------------------------------------------------------------
    # SPRINT 2 STORIES (9 Stories | 31 Fibonacci Story Points)
    # --------------------------------------------------------------------------
    {
        "sprint": 2,
        "code": "S2-1",
        "epic": "E1",
        "priority": "Highest",
        "points": 3,
        "assignee": "Hafiz Muzammil Hussain",
        "due_date": "2026-12-03",
        "labels": ["protocol", "rdt", "unit-test", "sprint-2"],
        "summary": "Unit Test Suite for UDP Socket Codec & RDT Reliability Engine",
        "role": "protocol engineer",
        "want": "automated unit tests covering the 16-byte binary codec and RDT retransmission/deduplication state machine",
        "so_that": "packet loss, reordering, and malformed frames are verified deterministically before full system integration",
        "technical_notes": (
            "Write GoogleTest/Catch2 unit tests validating network-byte-order header packing, version/length rejection, "
            "15-20% simulated packet drop recovery, duplicate ACK suppression, and max-retry failure callbacks."
        ),
        "acceptance_criteria": [
            "16-byte header round-trip tests pass for every opcode (0x01-0x35) with zero alignment padding issues.",
            "Mock-socket RDT tests recover 20% packet loss and drop duplicate retransmissions cleanly.",
            "ThreadSanitizer (-fsanitize=thread) and AddressSanitizer pass with zero race conditions or leaks.",
        ],
        "subtasks": [
            "Write unit tests for 16-byte binary header serialization and malformed packet rejection",
            "Write mock-socket tests for RTO retransmission, out-of-order arrival, and duplicate filtering",
            "[Bug Fix] Resolve timer leaks or race conditions detected under -fsanitize=thread",
        ],
    },
    {
        "sprint": 2,
        "code": "S2-2",
        "epic": "E2",
        "priority": "Highest",
        "points": 3,
        "assignee": "Noman Ali",
        "due_date": "2026-12-03",
        "labels": ["discovery", "membership", "unit-test", "sprint-2"],
        "summary": "Unit Test Suite for Peer Discovery, Heartbeats & Timeout Crash Detection",
        "role": "distributed systems developer",
        "want": "unit tests verifying LAN JOIN/LEAVE table updates and heartbeat timeout eviction",
        "so_that": "peer membership changes and crash detections are reliable across rapid node churn",
        "technical_notes": (
            "Test ActivePeerTable thread safety, PEER_LIST merge consistency, graceful LEAVE removal within 1s, "
            "and PEER_DEAD callback firing when a peer stops sending HEARTBEAT frames."
        ),
        "acceptance_criteria": [
            "Concurrent ActivePeerTable read/write tests pass under multi-threaded stress.",
            "Simulated SIGKILL timeout fires PEER_DEAD callback within configured threshold (<= 5s).",
            "Stale HEARTBEAT packets arriving after timeout do not corrupt active peer state.",
        ],
        "subtasks": [
            "Write ActivePeerTable unit tests for JOIN merge, duplicate peer suppression, and LEAVE removal",
            "Write heartbeat timeout simulation tests verifying PEER_DEAD callback firing",
            "[Bug Fix] Fix stale peer re-entry race condition when delayed heartbeats arrive post-eviction",
        ],
    },
    {
        "sprint": 2,
        "code": "S2-3",
        "epic": "E1",
        "priority": "Highest",
        "points": 5,
        "assignee": "Hafiz Muzammil Hussain",
        "due_date": "2026-12-05",
        "labels": ["protocol", "discovery", "integration", "sprint-2"],
        "summary": "Integrate Peer Discovery with RDT Engine & Multi-Stream Multiplexing (StreamID 0..N)",
        "role": "core transport developer",
        "want": "RDT reliable sessions bound to ActivePeerTable lifecycle events with isolated StreamIDs",
        "so_that": "departed peers clean up RDT queues automatically and bulk file transfers never block chat or heartbeats",
        "technical_notes": (
            "Connect Noman's JOIN/LEAVE/PEER_DEAD callbacks to RDT session lifecycle and separate per-stream sequence "
            "spaces: StreamID 0 (Control/Metadata), StreamID 1 (Chat), StreamID >= 2 (Parallel File Chunks)."
        ),
        "acceptance_criteria": [
            "PEER_DEAD and LEAVE immediately flush pending RDT retransmission buffers for the departed peer.",
            "Bulk transfers on StreamID >= 2 cause zero head-of-line blocking on StreamID 0 heartbeats or StreamID 1 chat.",
            "4-node simultaneous join integration test completes with zero dropped control frames.",
        ],
        "subtasks": [
            "Wire ActivePeerTable JOIN/LEAVE/PEER_DEAD hooks to RDT session creation and teardown",
            "Implement independent per-stream sequence spaces (StreamID 0, 1, >= 2) in RDT",
            "[Bug Fix] Fix socket demultiplexing contention during 4-node simultaneous JOIN bursts",
        ],
    },
    {
        "sprint": 2,
        "code": "S2-4",
        "epic": "E3",
        "priority": "High",
        "points": 3,
        "assignee": "Muhammad Umer Shahzad",
        "due_date": "2026-12-05",
        "labels": ["chat", "ordering", "sprint-2"],
        "summary": "Complete Per-Sender FIFO Hold-Back Queue & Sequence Gap Recovery for Group Chat",
        "role": "chat module developer",
        "want": "a completed per-sender hold-back buffer with gap timeout recovery over RDT StreamID 1",
        "so_that": "all peers display group chat messages from each sender in strict FIFO order even under packet reordering",
        "technical_notes": (
            "Finalize the hold-back queue for out-of-order CHAT packets, suppress duplicate sequence IDs, and add a "
            "bounded gap-wait timer so an unrecoverable gap never freezes subsequent messages."
        ),
        "acceptance_criteria": [
            "Out-of-order CHAT messages from any sender render in exact per-sender sequence order.",
            "Duplicate retransmitted CHAT packets are suppressed without duplicate terminal output.",
            "Hold-back queue recovers cleanly if a sender disconnects mid-sequence gap.",
        ],
        "subtasks": [
            "Complete per-sender hold-back buffer and configurable gap-timeout flush logic",
            "Wire CHAT transmission and reception strictly over RDT StreamID 1",
            "[Bug Fix] Fix duplicate message printing when RDT retransmits delayed-ACK CHAT packets",
        ],
    },
    {
        "sprint": 2,
        "code": "S2-5",
        "epic": "E3",
        "priority": "Medium",
        "points": 3,
        "assignee": "Muhammad Umer Shahzad",
        "due_date": "2026-12-06",
        "labels": ["cli", "ux", "sprint-2"],
        "summary": "Complete Interactive CLI Commands (peers, list-files, download, status) & Safe Output",
        "role": "P2P node operator",
        "want": "thread-safe CLI commands to inspect peers, list shared files, trigger downloads, and view progress",
        "so_that": "I can operate the P2P node interactively without incoming background logs corrupting my terminal prompt",
        "technical_notes": (
            "Implement peers, list-files, download <file>, and status commands guarded by a console output mutex, "
            "plus clean SIGINT shutdown handling."
        ),
        "acceptance_criteria": [
            "Commands peers, list-files, download <file>, and status execute cleanly and validate arguments.",
            "Incoming CHAT or heartbeat logs never garble active CLI prompt typing.",
            "Ctrl+C (SIGINT) broadcasts LEAVE and joins all worker threads cleanly.",
        ],
        "subtasks": [
            "Implement peers, list-files, download, and status CLI command dispatchers",
            "Add mutex-protected terminal output renderer for concurrent chat and log lines",
            "[Bug Fix] Fix CLI input parser crashes on empty lines, extra whitespace, or invalid FileIDs",
        ],
    },
    {
        "sprint": 2,
        "code": "S2-6",
        "epic": "E3",
        "priority": "High",
        "points": 3,
        "assignee": "Muhammad Umer Shahzad",
        "due_date": "2026-12-07",
        "labels": ["chat", "cli", "unit-test", "sprint-2"],
        "summary": "Group Chat Ordering & CLI Command Dispatcher Unit Test Suite",
        "role": "chat module developer",
        "want": "automated unit tests covering out-of-order multi-sender chat delivery and CLI parsing",
        "so_that": "group communication edge cases are verified independently before 4-module integration",
        "technical_notes": (
            "Feed shuffled sequence streams (e.g., seq 1, 4, 2, 3) from multiple simulated senders into the hold-back "
            "queue and test CLI command validation across valid and malformed inputs."
        ),
        "acceptance_criteria": [
            "Unit tests verify exact FIFO delivery across 3 concurrent simulated senders with out-of-order sequences.",
            "Duplicate sequence IDs and disconnected-sender gap flushes pass assertions.",
            "CLI unit tests cover all valid commands and malformed argument rejection.",
        ],
        "subtasks": [
            "Write multi-sender out-of-order and duplicate CHAT sequence unit tests",
            "Write CLI parser and command validation unit tests",
            "[Bug Fix] Fix unbounded hold-back memory growth when a sender leaves mid-gap",
        ],
    },
    {
        "sprint": 2,
        "code": "S2-7",
        "epic": "E4",
        "priority": "Highest",
        "points": 3,
        "assignee": "M shazil",
        "due_date": "2026-12-05",
        "labels": ["storage", "replication", "sprint-2"],
        "summary": "Complete Deterministic Chunk Placement & R>=2 Background Replication (HAVE 0x34)",
        "role": "distributed storage engineer",
        "want": "every 64 KB chunk of shared files (>= 2 MB) replicated across at least R >= 2 peers via deterministic placement",
        "so_that": "files remain available across the swarm without forcing any single peer to hold 100% of remote files",
        "technical_notes": (
            "Implement consistent-hash / deterministic modulo target selection across ActivePeerTable, push chunks over RDT, "
            "verify SHA-256, and broadcast HAVE (0x34) on StreamID 0 to update ChunkLocationMap."
        ),
        "acceptance_criteria": [
            "Every chunk of a shared >= 2 MB file reaches R >= 2 distinct peer replicas in a >= 3 node cluster.",
            "No peer is forced to store every chunk of a remote file.",
            "HAVE (0x34) updates ChunkLocationMap across all active peers upon replica verification.",
        ],
        "subtasks": [
            "Implement deterministic chunk-to-peer replica placement selector",
            "Implement background replica push worker and HAVE (0x34) broadcast handler",
            "[Bug Fix] Prevent duplicate replica transfers when two peers concurrently announce identical FileIDs",
        ],
    },
    {
        "sprint": 2,
        "code": "S2-8",
        "epic": "E4",
        "priority": "Highest",
        "points": 5,
        "assignee": "M shazil",
        "due_date": "2026-12-06",
        "labels": ["storage", "swarming", "sprint-2"],
        "summary": "Complete Multi-Source Parallel Chunk Downloader (CHUNK_REQ / CHUNK_DATA on StreamID >= 2)",
        "role": "P2P user",
        "want": "to download distinct 64 KB chunks concurrently from multiple replica holders with per-chunk SHA-256 verification",
        "so_that": "large files download faster across multiple peers and reassemble with guaranteed byte-level integrity",
        "technical_notes": (
            "Implement rarest-first / round-robin chunk scheduling across ChunkLocationMap holders using CHUNK_REQ (0x32) "
            "and CHUNK_DATA (0x33) on StreamID >= 2, verifying each chunk digest before atomic file reassembly."
        ),
        "acceptance_criteria": [
            "Downloader fetches disjoint chunks from >= 2 peers concurrently on StreamID >= 2.",
            "Corrupted chunk payloads fail per-chunk SHA-256 verification and are rejected immediately.",
            "Reassembled output file matches the original whole-file SHA-256 FileID byte-for-byte.",
        ],
        "subtasks": [
            "Implement multi-source chunk scheduler dispatching CHUNK_REQ (0x32) across parallel StreamIDs",
            "Implement CHUNK_DATA (0x33) receiver, per-chunk SHA-256 verifier, and atomic file assembler",
            "[Bug Fix] Fix offset and byte-length truncation bug on final remainder chunks (size % 65536 != 0)",
        ],
    },
    {
        "sprint": 2,
        "code": "S2-9",
        "epic": "E4",
        "priority": "High",
        "points": 3,
        "assignee": "M shazil",
        "due_date": "2026-12-07",
        "labels": ["storage", "unit-test", "sprint-2"],
        "summary": "Distributed File Storage & Wire Serialization Unit Test Suite",
        "role": "distributed storage engineer",
        "want": "automated unit tests covering FileChunker, StorageSyncHandler binary codecs, and ChunkLocationMap",
        "so_that": "chunk splitting, bitfields, replica placement, and SHA-256 rejection are verified before full integration",
        "technical_notes": (
            "Write unit tests for >= 2 MB file splitting/reassembly, corrupted byte rejection, FILE_ANNOUNCE/BITFIELD/HAVE "
            "endianness round-trips, and R >= 2 ChunkLocationMap queries."
        ),
        "acceptance_criteria": [
            "FileChunker unit tests verify exact-multiple and remainder-chunk reassembly plus corrupted hash rejection.",
            "StorageSyncHandler serialization tests pass for variable-length filenames and bitmask padding.",
            "ChunkLocationMap unit tests verify R >= 2 replica tracking and under-replicated detection on peer removal.",
        ],
        "subtasks": [
            "Write FileChunker split/reassemble and SHA-256 corruption detection unit tests",
            "Write StorageSyncHandler binary codec and ChunkLocationMap replica unit tests",
            "[Bug Fix] Fix network-byte-order buffer bounds bug on variable-length UTF-8 filenames",
        ],
    },

    # --------------------------------------------------------------------------
    # SPRINT 3 BACKLOG STORIES (Full 4-Module Integration, Features & v0.1/v0.2)
    # --------------------------------------------------------------------------
    {
        "sprint": 3,
        "code": "S3-1",
        "epic": "E5",
        "priority": "Highest",
        "points": 5,
        "assignee": "Hafiz Muzammil Hussain",
        "labels": ["integration", "release-v0.1", "sprint-3"],
        "summary": "End-to-End 4-Module System Integration & Alpha Release v0.1.0-alpha",
        "role": "project lead",
        "want": "Discovery, RDT, Group Chat, and Distributed File Storage integrated into a single unified binary",
        "so_that": "all 4 modules operate concurrently without deadlocks and we can tag release v0.1.0-alpha",
        "technical_notes": (
            "Wire all 4 subsystems in main CMake target, eliminate cross-mutex lock inversions, verify 4-node LAN demo, "
            "and tag GitHub release v0.1.0-alpha."
        ),
        "acceptance_criteria": [
            "Single CMake command compiles unified p2p_node executable cleanly.",
            "4 local/LAN peers discover each other, chat, replicate files, and download concurrently.",
            "GitHub release v0.1.0-alpha tagged on main with working binary.",
        ],
        "subtasks": [
            "Integrate all 4 modules in unified main event loop and CMakeLists.txt",
            "Verify end-to-end 4-node workflow and tag GitHub release v0.1.0-alpha",
            "[Bug Fix] Resolve lock-order inversion between ActivePeerTable and ChunkLocationMap mutexes",
        ],
    },
    {
        "sprint": 3,
        "code": "S3-2",
        "epic": "E3",
        "priority": "High",
        "points": 3,
        "assignee": "Muhammad Umer Shahzad",
        "due_date": None,
        "labels": ["chat", "private-chat", "sprint-3"],
        "summary": "Implement 1-to-1 Direct Private Messaging (PRIV_CHAT 0x21 & Delivery Receipt)",
        "role": "P2P user",
        "want": "to send private direct messages to a specific PeerID via /msg <peer_id> <text> with delivery confirmation",
        "so_that": "I can communicate privately with individual peers without broadcasting to the entire group",
        "technical_notes": (
            "Add PRIV_CHAT (0x21) unicast routing over RDT StreamID 1, delivery confirmation display, and offline peer handling."
        ),
        "acceptance_criteria": [
            "/msg <peer_id> <text> delivers message exclusively to target peer with [PM] tag.",
            "Sender receives delivery receipt upon RDT ACK from target peer.",
            "Sending to an offline or invalid PeerID displays a clean error without blocking.",
        ],
        "subtasks": [
            "Implement PRIV_CHAT (0x21) packet framing and unicast RDT dispatch",
            "Add /msg <peer_id> <text> CLI parser and inbox formatting",
            "[Bug Fix] Handle offline target PeerID gracefully without stalling StreamID 1",
        ],
    },
    {
        "sprint": 3,
        "code": "S3-3",
        "epic": "E1",
        "priority": "High",
        "points": 5,
        "assignee": "Hafiz Muzammil Hussain",
        "labels": ["protocol", "congestion-control", "sprint-3"],
        "summary": "Implement AIMD Congestion Control & Adaptive Jacobson/Karels RTO in RDT",
        "role": "protocol engineer",
        "want": "dynamic congestion window scaling (cwnd/ssthresh) and smoothed RTT-based RTO in the RDT engine",
        "so_that": "multi-peer parallel file downloads maximize throughput without flooding congested links",
        "technical_notes": (
            "Implement Slow Start, Additive Increase, Multiplicative Decrease on loss/timeout, and SRTT/RTTVAR estimation."
        ),
        "acceptance_criteria": [
            "cwnd grows in slow-start/AIMD under clean ACKs and halves on packet loss.",
            "RTO adapts dynamically to RTT jitter without spurious retransmissions.",
            "Multi-stream transfers sustain high throughput under 15% packet loss.",
        ],
        "subtasks": [
            "Implement cwnd and ssthresh AIMD state transitions in RDT sender",
            "Implement Jacobson/Karels SRTT and RTTVAR adaptive RTO calculation",
            "[Bug Fix] Prevent cwnd collapse to 1 during bursty multi-stream chunk requests",
        ],
    },
    {
        "sprint": 3,
        "code": "S3-4",
        "epic": "E4",
        "priority": "Highest",
        "points": 5,
        "assignee": "M shazil",
        "labels": ["storage", "fault-tolerance", "sprint-3"],
        "summary": "Implement Mid-Transfer Failover (CHUNK_NACK 0x35) & Self-Healing Replica Recovery",
        "role": "distributed storage engineer",
        "want": "automatic chunk reassignment on peer crash/NACK and background re-replication when replicas drop below R=2",
        "so_that": "active downloads finish intact even if source peers crash mid-transfer",
        "technical_notes": (
            "Handle CHUNK_NACK (0x35) and PEER_DEAD events by switching pending chunks to surviving holders and running "
            "a background self-healing check to restore R >= 2."
        ),
        "acceptance_criteria": [
            "Killing a peer (SIGKILL) mid-download seamlessly switches remaining chunks to surviving replicas.",
            "CHUNK_NACK (0x35) triggers immediate fallback to alternate holders in ChunkLocationMap.",
            "Under-replicated chunks (< 2 replicas) automatically replicate to a new active peer.",
        ],
        "subtasks": [
            "Implement CHUNK_NACK (0x35) and PEER_DEAD download re-routing logic",
            "Implement background self-healing loop to restore R >= 2 replicas after node loss",
            "[Bug Fix] Prevent infinite retry loops when all replica holders of a chunk go offline",
        ],
    },
    {
        "sprint": 3,
        "code": "S3-5",
        "epic": "E2",
        "priority": "High",
        "points": 3,
        "assignee": "Noman Ali",
        "labels": ["discovery", "storage", "rebalancing", "sprint-3"],
        "summary": "Implement Dynamic Join Chunk Rebalancing & Graceful LEAVE Replica Handoff",
        "role": "distributed systems developer",
        "want": "newly joined peers to receive under-replicated chunks and gracefully leaving peers to hand off replicas first",
        "so_that": "cluster storage stays balanced and R >= 2 is preserved across planned joins and exits",
        "technical_notes": (
            "Trigger capacity/bitfield sync on JOIN and proactive replica handoff before broadcasting graceful LEAVE."
        ),
        "acceptance_criteria": [
            "New peers integrate into the storage ring and receive replicas within 3 seconds of JOIN.",
            "Graceful leave command triggers replica handoff before node exit.",
            "Rapid 5-node join/leave churn maintains consistent membership and chunk maps.",
        ],
        "subtasks": [
            "Hook JOIN event to trigger storage rebalancing onto newly joined nodes",
            "Implement pre-departure replica handoff on graceful CLI leave command",
            "[Bug Fix] Eliminate duplicate BITFIELD broadcast storms during rapid join/leave churn",
        ],
    },
    {
        "sprint": 3,
        "code": "S3-6",
        "epic": "E5",
        "priority": "High",
        "points": 5,
        "assignee": "Hafiz Muzammil Hussain",
        "labels": ["testing", "fault-injection", "sprint-3"],
        "summary": "Automated 5-Node Packet-Loss & SIGKILL Fault-Tolerance Test Suite",
        "role": "QA and systems engineer",
        "want": "an automated test script spinning up 5 peers under 20% packet loss and mid-transfer node kills",
        "so_that": "end-to-end reliability, chat ordering, and file integrity are proven under harsh network conditions",
        "technical_notes": (
            "Build automated bash/Python test runner using tc netem (20% loss, 50ms jitter) and sequential SIGKILL on 2 peers."
        ),
        "acceptance_criteria": [
            "5-node cluster passes simultaneous group/private chat and >= 5 MB file download under 20% loss.",
            "Killing 2 peers mid-transfer completes all downloads with verified SHA-256 hashes.",
            "Zero zombie threads or leaked file descriptors remain after test completion.",
        ],
        "subtasks": [
            "Write 5-node automated stress script with simulated packet loss and sequential SIGKILL",
            "Assert end-to-end SHA-256 file integrity and FIFO chat delivery across surviving nodes",
            "[Bug Fix] Patch socket descriptor or thread cleanup leaks exposed under 10-minute stress runs",
        ],
    },
    {
        "sprint": 3,
        "code": "S3-7",
        "epic": "E6",
        "priority": "Highest",
        "points": 3,
        "assignee": "Noman Ali",
        "labels": ["release-v0.2", "stabilization", "sprint-3"],
        "summary": "Cross-Module Bug Bash & Beta Release v0.2.0-beta",
        "role": "release coordinator",
        "want": "all open Sprint 3 integration, congestion, and failover bugs triaged and tagged as v0.2.0-beta",
        "so_that": "the team enters Sprint 4 with a feature-complete, stable beta release",
        "technical_notes": (
            "Run full team bug bash across Linux/WSL2 and Windows builds, update CHANGELOG.md, and publish v0.2.0-beta."
        ),
        "acceptance_criteria": [
            "All Sprint 3 critical/high bugs closed and verified.",
            "Clean build verified on Linux/WSL2.",
            "GitHub release v0.2.0-beta published with release notes.",
        ],
        "subtasks": [
            "Triage and verify fixes for all Sprint 3 integration and failover defects",
            "Publish GitHub release v0.2.0-beta with changelog and build instructions",
        ],
    },

    # --------------------------------------------------------------------------
    # SPRINT 4 BACKLOG STORIES (Final Polish, Benchmarks, Docs & Release v1.0.0)
    # --------------------------------------------------------------------------
    {
        "sprint": 4,
        "code": "S4-1",
        "epic": "E5",
        "priority": "Highest",
        "points": 5,
        "assignee": "Hafiz Muzammil Hussain",
        "labels": ["hardening", "bug-bash", "sprint-4"],
        "summary": "Final Edge-Case Hardening & Cross-Module Bug Sweep",
        "role": "core systems engineer",
        "want": "edge cases (undersized files < 2 MB, duplicate filenames, PeerID collisions) hardened and sanitized",
        "so_that": "the final v1.0.0 release handles invalid inputs and network anomalies without crashes or leaks",
        "technical_notes": (
            "Audit compiler warnings (-Wall -Wextra), run Valgrind/ASan sweeps, and test boundary file/network inputs."
        ),
        "acceptance_criteria": [
            "Files < 2 MB are rejected cleanly with clear user feedback.",
            "Different files sharing identical filenames are disambiguated cleanly by SHA-256 FileID.",
            "Valgrind / AddressSanitizer reports zero memory leaks across full demo lifecycle.",
        ],
        "subtasks": [
            "Test and harden boundary conditions (< 2 MB files, duplicate filenames, PeerID reuse)",
            "[Bug Fix] Resolve all remaining Valgrind/ASan leaks and compiler warnings",
        ],
    },
    {
        "sprint": 4,
        "code": "S4-2",
        "epic": "E5",
        "priority": "Medium",
        "points": 3,
        "assignee": "M shazil",
        "labels": ["benchmarks", "metrics", "sprint-4"],
        "summary": "Performance Benchmarking & Experimental Metrics Report",
        "role": "systems analyst",
        "want": "measured throughput, multi-source download speedup, and failover recovery latency benchmarks",
        "so_that": "our final report and demo include empirical performance evidence",
        "technical_notes": (
            "Benchmark 1-peer vs 3-peer download speed, RDT delivery ratio under 0%/10%/20% loss, and failover recovery time."
        ),
        "acceptance_criteria": [
            "Benchmark table generated comparing single-source vs multi-source throughput.",
            "Failover recovery latency and RDT delivery metrics recorded across loss rates.",
        ],
        "subtasks": [
            "Run throughput and failover latency experiments across 0%, 10%, and 20% packet loss",
            "Format benchmark tables and summary findings in docs/BENCHMARKS.md",
        ],
    },
    {
        "sprint": 4,
        "code": "S4-3",
        "epic": "E6",
        "priority": "High",
        "points": 5,
        "assignee": "Noman Ali",
        "labels": ["documentation", "architecture", "sprint-4"],
        "summary": "Complete Protocol Specification, Architecture Diagrams & User Runbook (docs/)",
        "role": "technical documentation lead",
        "want": "complete wire-format documentation, sequence diagrams, and a 5-minute demo setup guide",
        "so_that": "any evaluator or developer can understand the architecture and reproduce our demo effortlessly",
        "technical_notes": (
            "Author docs/PROTOCOL.md, docs/ARCHITECTURE.md, and update README.md with CLI reference and build steps."
        ),
        "acceptance_criteria": [
            "docs/PROTOCOL.md documents the 16-byte header, all opcodes, RDT state machine, and R>=2 replication.",
            "docs/ARCHITECTURE.md includes sequence diagrams for Join, Chat, Parallel Download, and Failover.",
            "README.md provides single-command build and multi-node demo instructions.",
        ],
        "subtasks": [
            "Write docs/PROTOCOL.md covering binary wire format, opcodes, and RDT congestion control",
            "Write docs/ARCHITECTURE.md with sequence diagrams and update root README.md",
        ],
    },
    {
        "sprint": 4,
        "code": "S4-4",
        "epic": "E6",
        "priority": "Highest",
        "points": 3,
        "assignee": "Muhammad Umer Shahzad",
        "labels": ["release-v1.0", "demo", "sprint-4"],
        "summary": "Final Production Release v1.0.0 & Automated Demo Verification Package",
        "role": "release manager",
        "want": "a clean v1.0.0 release tag on main with turnkey demo scripts and sample >= 2 MB test files",
        "so_that": "our final evaluation demo runs reliably from a fresh clone",
        "technical_notes": (
            "Add scripts/run_demo.sh, verify fresh-clone build and 4-node demo execution, and publish GitHub release v1.0.0."
        ),
        "acceptance_criteria": [
            "Fresh clone builds and runs 4-node demo via scripts/run_demo.sh with zero manual tweaks.",
            "GitHub release v1.0.0 published on main with complete release notes.",
        ],
        "subtasks": [
            "Create scripts/run_demo.sh and verify clean-clone end-to-end demo run",
            "Tag and publish final GitHub release v1.0.0",
        ],
    },
]


# ==============================================================================
# 5. EXECUTION ENGINE
# ==============================================================================
def create_sprint_2(board_id: int) -> int:
    existing = api_get(f"/rest/agile/1.0/board/{board_id}/sprint", {"state": "active,future"}).get("values", [])
    for sp in existing:
        if sp["name"] == SPRINT_2_META["name"]:
            print(f"[INFO] Sprint already exists: {sp['name']} (ID: {sp['id']})")
            return sp["id"]

    created = api_post(
        "/rest/agile/1.0/sprint",
        {
            "name": SPRINT_2_META["name"],
            "originBoardId": board_id,
            "startDate": SPRINT_2_META["startDate"],
            "endDate": SPRINT_2_META["endDate"],
            "goal": SPRINT_2_META["goal"],
        },
    )
    print(f"[OK] Created Sprint 2: {created['name']} (ID: {created['id']})")
    return created["id"]


def main() -> None:
    print(f"Connecting to {JIRA_URL} for project {PROJECT_KEY}...")
    board_id = get_board_id()
    points_field = get_story_points_field_id()
    subtask_type = get_subtask_issue_type_name()
    team_map = resolve_team_accounts()
    epics_map = resolve_epics()

    print(f"[OK] Board ID: {board_id} | Points Field: {points_field} | Subtask Type: {subtask_type}")
    print(f"[OK] Resolved Epics: {epics_map}")

    sprint_2_id = create_sprint_2(board_id)
    sprint_2_keys: list[str] = []

    for story in STORIES:
        fields: dict = {
            "project": {"key": PROJECT_KEY},
            "issuetype": {"name": "Story"},
            "summary": story["summary"],
            "description": build_story_adf(story),
            "priority": {"name": story["priority"]},
            "labels": story["labels"],
        }

        if points_field and story.get("points") is not None:
            fields[points_field] = story["points"]

        if story.get("due_date"):
            fields["duedate"] = story["due_date"]

        epic_key = epics_map.get(story["epic"]) or epics_map.get(story["epic"].lower())
        if epic_key:
            fields["parent"] = {"key": epic_key}

        assignee_id = match_assignee(story["assignee"], team_map)
        if assignee_id:
            fields["assignee"] = {"accountId": assignee_id}
        else:
            print(f"[WARN] Could not match Jira user '{story['assignee']}' — leaving unassigned.")

        created_story = api_post("/rest/api/3/issue", {"fields": fields})
        story_key = created_story["key"]
        sprint_tag = f"Sprint {story['sprint']}" if story["sprint"] == 2 else f"Backlog (S{story['sprint']})"
        print(f"  [STORY] {story_key} | {sprint_tag} | {story['points']} pts | {story['summary']}")

        if story["sprint"] == 2:
            sprint_2_keys.append(story_key)

        for idx, sub_summary in enumerate(story.get("subtasks", []), start=1):
            sub_fields: dict = {
                "project": {"key": PROJECT_KEY},
                "issuetype": {"name": subtask_type},
                "parent": {"key": story_key},
                "summary": sub_summary,
                "priority": {"name": story["priority"]},
            }
            if assignee_id:
                sub_fields["assignee"] = {"accountId": assignee_id}
            created_sub = api_post("/rest/api/3/issue", {"fields": sub_fields})
            print(f"     └─ [SUBTASK {idx}] {created_sub['key']}: {sub_summary}")

    if sprint_2_keys:
        api_post(f"/rest/agile/1.0/sprint/{sprint_2_id}/issue", {"issues": sprint_2_keys})
        print(f"\n[DONE] Moved {len(sprint_2_keys)} stories (31 pts) into Sprint 2 ({sprint_2_keys}).")
        print("[DONE] Sprint 3 & Sprint 4 stories (11 stories) placed cleanly in the Backlog.")
        print(f"[NEXT] Open {JIRA_URL}/jira/software/projects/{PROJECT_KEY}/boards/{board_id}/backlog and click 'Start Sprint' on Sprint 2.")


if __name__ == "__main__":
    main()