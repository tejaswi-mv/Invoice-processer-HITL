# Invoice Processing LangGraph Agent - Requirements Verification & Demo Guide

## ✅ Requirements Checklist

### Core Requirements

| Requirement | Status | Implementation |
|-------------|--------|----------------|
| LangGraph Agent with graph of sequential stages | ✅ | `graph.py`, `workflow_builder.py` |
| Persist and pass state across stages | ✅ | `state.py` - InvoiceState with full tracking |
| Store data at checkpoint states | ✅ | `database.py` - SQLite checkpoint storage |
| Resume execution after HITL decisions | ✅ | `graph.py` - `resume_workflow()` method |
| Deterministic stages | ✅ | 11 stages with `mode: deterministic` |
| Non-deterministic stages | ✅ | HITL_DECISION with `mode: non-deterministic` |
| HITL Checkpoints | ✅ | CHECKPOINT_HITL + HITL_DECISION stages |
| MCP Client integration | ✅ | `mcp_clients.py` - COMMON/ATLAS servers |
| Bigtool tool selection | ✅ | `bigtool.py` - BigToolOrchestrator |
| **Real-time Stage Logs** | ✅ | SSE streaming via `/events/stream` |

### 12 Required Stages

| Stage | Mode | Server | Bigtool | Status |
|-------|------|--------|---------|--------|
| 1. INTAKE | Deterministic | COMMON | storage | ✅ |
| 2. UNDERSTAND | Deterministic | ATLAS | ocr | ✅ |
| 3. PREPARE | Deterministic | COMMON + ATLAS | enrichment | ✅ |
| 4. RETRIEVE | Deterministic | ATLAS | erp_connector | ✅ |
| 5. MATCH_TWO_WAY | Deterministic | COMMON | - | ✅ |
| 6. CHECKPOINT_HITL | Deterministic | COMMON | db | ✅ |
| 7. HITL_DECISION | Non-deterministic | ATLAS | - | ✅ |
| 8. RECONCILE | Deterministic | COMMON | - | ✅ |
| 9. APPROVE | Deterministic | ATLAS | - | ✅ |
| 10. POSTING | Deterministic | ATLAS | erp_connector | ✅ |
| 11. NOTIFY | Deterministic | ATLAS | email | ✅ |
| 12. COMPLETE | Deterministic | COMMON | db | ✅ |

### Required Deliverables

| Deliverable | Status | Files |
|-------------|--------|-------|
| LangGraph Agent Config (JSON) | ✅ | `workflow.json` |
| Stages with mode definition | ✅ | All 12 stages defined |
| Ability → MCP server mapping | ✅ | `mcp_clients.py`, `bigtool.py` |
| Bigtool configuration | ✅ | `bigtool.py` with 7 pools |
| HITL logic | ✅ | Checkpoint creation, pause, resume |
| Working LangGraph Implementation | ✅ | Complete codebase |
| Human Review API | ✅ | `/human-review/pending`, `/human-review/decision` |

---

## 🔴 REAL-TIME STAGE PROGRESS (NEW!)

The UI now shows **live stage-by-stage execution logs** via Server-Sent Events (SSE):

### What You'll See in the Live Log:
```
🚀 Job started: INV-2024-001
▶️ INTAKE - Validating and persisting invoice payload
🔧 BigTool: storage → local_fs [COMMON]
📡 MCP [COMMON]: validate_schema ✓
📡 MCP [COMMON]: persist_raw_invoice ✓
✅ INTAKE completed (150ms)
▶️ UNDERSTAND - Running OCR extraction and parsing
🔧 BigTool: ocr → ocr_space [ATLAS]
📡 MCP [ATLAS]: ocr_extract ✓
✅ UNDERSTAND completed (1200ms)
... (continues for all stages)
🎉 Job completed successfully!
```

### Features:
- **Real-time updates** - Events stream as they happen
- **Stage progress tracker** - Visual indicator shows current stage
- **Tool selections** - See which Bigtool picks at each stage
- **MCP calls** - Track COMMON vs ATLAS server usage
- **Timing** - Duration shown for each stage

---

## 📁 Files to Upload to GitHub

### Required Files (Core Implementation)

```
invoice-processor/
├── main.py                 # FastAPI app with UI (2400+ lines)
├── graph.py               # LangGraph workflow runner
├── graph_builder.py       # Dynamic graph construction
├── workflow_builder.py    # Workflow config parser
├── process_parser.py      # Blueprint/Job parsing
├── nodes.py               # 12 stage implementations
├── state.py               # InvoiceState schema
├── bigtool.py             # BigTool orchestrator
├── mcp_clients.py         # COMMON/ATLAS MCP clients
├── real_apis.py           # Real API integrations
├── mock_erp.py            # Mock ERP with SQLite
├── database.py            # Checkpoint persistence
├── workflow.json          # Workflow configuration
├── sample_invoices.json   # Test invoice data
├── requirements.txt       # Dependencies
├── .env.example           # Environment template
├── README.md              # Documentation
├── test_workflow.py       # Test suite
└── test_real_apis.py      # API tests
```

### Optional Files (Additional Features)
```
├── email_receiver.py      # Email ingestion
├── email_trigger.py       # Email-triggered processing
├── workflow_v2.json       # Alternative workflow config
```

---

## 🎬 Demo Video Guide (5 Minutes Total)

### Part 1: Self Introduction (1 minute)
- Your name
- Brief background
- Quick mention of technologies used (LangGraph, FastAPI, Real APIs)

### Part 2: Demo (4 minutes)

#### Scene 1: Show the UI (30 seconds)
1. Open `http://localhost:8000` in browser
2. Show the tabs: Process Invoice, Human Review, Logs, Workflow Config

#### Scene 2: Happy Path - Auto-Approved Invoice (1 minute)
1. Go to "Process Invoice" tab
2. Click "Load Sample" → Select "Low Amount (Auto-Approve)"
3. Click "Process Invoice"
4. Show the execution logs appearing in real-time
5. Point out:
   - Stage-by-stage execution
   - Bigtool selections (OCR, enrichment, etc.)
   - Match score = 1.0 (MATCHED)
   - Auto-routed to RECONCILE (skipping HITL)
   - Final status: COMPLETED

#### Scene 3: HITL Path - Human Review Required (1.5 minutes)
1. Click "Load Sample" → Select "High Amount (HITL Required)"
2. Click "Process Invoice"
3. Show execution pausing at CHECKPOINT_HITL
4. Point out:
   - Match failed or high-value invoice
   - Checkpoint created with ID
   - Status: PAUSED
5. Go to "Human Review" tab
6. Show the pending invoice
7. Click "Accept" or "Reject"
8. Show workflow resuming
9. Point out:
   - Resume from checkpoint
   - Continues to RECONCILE → APPROVE → POSTING → NOTIFY → COMPLETE

#### Scene 4: Show Logs & Bigtool Selections (1 minute)
1. Go to "Logs" tab
2. Show the complete execution log
3. Highlight:
   - MCP calls: `📡 MCP [COMMON]` vs `📡 MCP [ATLAS]`
   - Bigtool selections: `🔧 BigTool: ocr → ocr_space`
   - Stage transitions
4. Go to "Workflow Config" tab
5. Show workflow.json structure
6. Point out configurable thresholds

---

## 🧪 Test Cases for Demo

### Test Case 1: Happy Path (Auto-Approve)
```json
{
  "invoice_id": "INV-DEMO-001",
  "vendor_name": "Acme Corporation",
  "vendor_tax_id": "12-3456789",
  "invoice_date": "2024-01-15",
  "due_date": "2024-02-15",
  "amount": 5000.00,
  "currency": "USD",
  "line_items": [
    {"desc": "Consulting Services", "qty": 50, "unit_price": 100, "total": 5000}
  ],
  "attachments": []
}
```
**Expected Result**: 
- Match score ≥ 0.90
- Auto-approved (amount < $10,000)
- Status: COMPLETED
- All 12 stages shown in logs

### Test Case 2: HITL - Match Failed
```json
{
  "invoice_id": "INV-DEMO-002",
  "vendor_name": "Unknown Vendor XYZ",
  "vendor_tax_id": "99-9999999",
  "invoice_date": "2024-01-15",
  "due_date": "2024-02-15",
  "amount": 99999.99,
  "currency": "USD",
  "line_items": [
    {"desc": "Mystery Service", "qty": 1, "unit_price": 99999.99, "total": 99999.99}
  ],
  "attachments": []
}
```
**Expected Result**:
- Match score < 0.90 (no matching PO)
- Triggers CHECKPOINT_HITL
- Status: PAUSED
- Appears in Human Review tab

### Test Case 3: HITL - High Value
```json
{
  "invoice_id": "INV-DEMO-003",
  "vendor_name": "Acme Corporation",
  "vendor_tax_id": "12-3456789",
  "invoice_date": "2024-01-15",
  "due_date": "2024-02-15",
  "amount": 50000.00,
  "currency": "USD",
  "line_items": [
    {"desc": "Enterprise License", "qty": 1, "unit_price": 50000, "total": 50000}
  ],
  "attachments": []
}
```
**Expected Result**:
- Amount > auto_approve_threshold ($10,000)
- Triggers HITL even if matched
- Status: PAUSED

### Test Case 4: Human Accept
1. Process Test Case 2 or 3
2. Go to Human Review
3. Click "Accept"
4. **Expected**: Workflow resumes → RECONCILE → ... → COMPLETED

### Test Case 5: Human Reject
1. Process Test Case 2 or 3
2. Go to Human Review
3. Click "Reject"
4. **Expected**: Workflow ends with MANUAL_HANDOFF status

---

## 🚀 How to Run the Demo

### Step 1: Setup
```bash
# Clone/extract the project
cd invoice-processor-real-apis

# Install dependencies
pip install -r requirements.txt

# Configure environment (optional - works without real APIs)
cp .env.example .env
# Edit .env with your API keys if you have them
```

### Step 2: Run the Application
```bash
python main.py
```

### Step 3: Open Browser
```
http://localhost:8000
```

### Step 4: Record Demo
- Use screen recording software (OBS, Loom, etc.)
- Record your 5-minute demo following the guide above
- Upload to OneDrive/Google Drive

---

## 📧 Submission Checklist

### GitHub Repository
- [ ] All source code files uploaded
- [ ] `README.md` with setup instructions
- [ ] `requirements.txt` with dependencies
- [ ] `workflow.json` configuration
- [ ] `.env.example` (not `.env` with real keys!)
- [ ] Sample invoice data

### Email
**To**: santosh.thota@analytos.ai  
**Cc**: shashwat.shlok@analytos.ai, gaurav.gupta@analytos.ai  
**Subject**: LangGraph Invoice Processing Task with HITL – [Your Name]

**Contents**:
1. GitHub repository link
2. Demo video link (OneDrive/Google Drive)
3. Your resume attached

---

## 📊 Key Points to Highlight in Demo

1. **12 Stages Working**: Show all stages executing in logs
2. **Bigtool Selections**: Point out `🔧 BigTool: ocr → ocr_space` etc.
3. **MCP Routing**: Show `📡 MCP [COMMON]` vs `📡 MCP [ATLAS]`
4. **HITL Flow**: Demonstrate pause → review → resume
5. **State Persistence**: Show checkpoint data in Human Review
6. **Configuration-Driven**: Show workflow.json driving behavior
7. **Real APIs**: Mention OCR.space, Resend, etc. (if configured)

---

## 🔧 Troubleshooting

### Common Issues

1. **No module 'langgraph'**
   ```bash
   pip install langgraph langchain langchain-core
   ```

2. **Port 8000 in use**
   ```bash
   # Kill existing process
   lsof -i :8000 | grep LISTEN | awk '{print $2}' | xargs kill -9
   ```

3. **Database errors**
   ```bash
   # Delete and recreate
   rm -f demo.db checkpoints.db
   python main.py
   ```

4. **API key errors**
   - The app works without real API keys (uses mocks)
   - Only configure if you have the keys

---

## ✅ Final Verification

Before recording your demo, verify:

```bash
# Run the test suite
python test_workflow.py

# Expected output:
# ✅ Passed: 7
# ❌ Failed: 0
# 🎉 All tests passed!
```

Good luck with your submission! 🚀
