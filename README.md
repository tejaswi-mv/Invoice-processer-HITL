# LangGraph Invoice Processing Workflow

## Invoice Processing Assessment - Complete Implementation

A production-ready **LangGraph Agent** that models an Invoice Processing workflow as a graph of sequential stages with:

- ✅ **Deterministic stages** (executed one after another)
- ✅ **Non-deterministic stages** (dynamic logic based on context)
- ✅ **HITL Checkpoints** (pause workflow → human review → resume)
- ✅ **MCP Client Integration** (COMMON/ATLAS servers for ability execution)
- ✅ **BigTool** (dynamic tool selection from a pool)

---

## 🎯 Key Features

### Workflow Stages (12 Total)

| Stage | Mode | Description | Server |
|-------|------|-------------|--------|
| **INTAKE** | Deterministic | Accept & validate invoice payload | COMMON |
| **UNDERSTAND** | Deterministic | OCR extraction via real API | ATLAS |
| **PREPARE** | Deterministic | Vendor normalization & enrichment | COMMON + ATLAS |
| **RETRIEVE** | Deterministic | Fetch PO, GRN, history from ERP | ATLAS |
| **MATCH_TWO_WAY** | Deterministic | 2-way matching (Invoice vs PO) | COMMON |
| **CHECKPOINT_HITL** | Deterministic | Create checkpoint for human review | COMMON |
| **HITL_DECISION** | Non-deterministic | Process human accept/reject decision | ATLAS |
| **RECONCILE** | Deterministic | Build accounting entries | COMMON |
| **APPROVE** | Deterministic | Apply approval policies | ATLAS |
| **POSTING** | Deterministic | Post to ERP, schedule payment | ATLAS |
| **NOTIFY** | Deterministic | Send notifications (email/slack) | ATLAS |
| **COMPLETE** | Deterministic | Finalize workflow, produce audit log | COMMON |

### Real APIs Integrated

- **OCR**: OCR.space (free tier - 25k requests/month)
- **Email**: Resend (free tier - 100 emails/day)
- **Notifications**: Slack/Discord webhooks (free)
- **Enrichment**: Hunter.io (free tier - 25 requests/month)
- **ERP**: Mock ERP with SQLite backend

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                      FastAPI Application                     │
│                         (main.py)                            │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│              Workflow Builder (workflow_builder.py)          │
│  - Parses workflow.json configuration                        │
│  - Builds LangGraph from Blueprint                           │
│  - Creates nodes for each stage                              │
└────────────────────────┬────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│                  Dynamic Node Execution                      │
│                                                              │
│  ┌────────────┐  ┌────────────┐  ┌────────────┐            │
│  │  Robotic   │  │  Agentic   │  │   Human    │            │
│  │    Mode    │  │    Mode    │  │    Mode    │            │
│  └─────┬──────┘  └─────┬──────┘  └─────┬──────┘            │
│        │               │               │                     │
│        ▼               ▼               ▼                     │
│  ┌────────────────────────────────────────┐                 │
│  │        MCP Client Orchestration        │                 │
│  │  ┌──────────┐  ┌─────────────────┐    │                 │
│  │  │  COMMON  │  │     ATLAS       │    │                 │
│  │  │  Server  │  │     Server      │    │                 │
│  │  └────┬─────┘  └────────┬────────┘    │                 │
│  │       │                 │              │                 │
│  │       ▼                 ▼              │                 │
│  │  Internal Ops      External APIs       │                 │
│  │  (Validation,     (OCR, Email,         │                 │
│  │   Matching)       ERP, Enrichment)     │                 │
│  └────────────────────────────────────────┘                 │
└─────────────────────────────────────────────────────────────┘
```

---

## 📁 Project Structure

```
invoice-processor-real-apis/
├── main.py                 # FastAPI application with UI
├── graph.py               # LangGraph workflow runner
├── graph_builder.py       # Dynamic graph construction
├── workflow_builder.py    # Workflow configuration parser
├── process_parser.py      # Process JSON to Blueprint parser
├── nodes.py               # Node implementations (12 stages)
├── state.py               # InvoiceState schema
├── bigtool.py             # BigTool orchestrator
├── mcp_clients.py         # MCP COMMON/ATLAS clients
├── real_apis.py           # Real API integrations
├── mock_erp.py            # Mock ERP with SQLite
├── database.py            # Checkpoint persistence
├── workflow.json          # Workflow configuration
├── sample_invoices.json   # Test invoice data
└── requirements.txt       # Dependencies
```

---

## 🚀 Quick Start

### 1. Install Dependencies

```bash
cd invoice-processor-real-apis
pip install -r requirements.txt
```

### 2. Configure Environment

Create a `.env` file:

```env
# OCR.space API (get free key at https://ocr.space/ocrapi)
OCR_SPACE_API_KEY=your_key_here

# Resend API (get free key at https://resend.com)
RESEND_API_KEY=your_key_here

# Optional: Slack webhook URL
SLACK_WEBHOOK_URL=your_webhook_url

# Optional: Discord webhook URL  
DISCORD_WEBHOOK_URL=your_webhook_url

# Optional: Hunter.io API (for vendor enrichment)
HUNTER_API_KEY=your_key_here
```

### 3. Run the Application

```bash
python main.py
```

Open `http://localhost:8000` in your browser.

---

## 📊 Workflow Flow

```
┌─────────────────────────────────────────────────────────────────────┐
│                         INVOICE INPUT                               │
└─────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
                    ┌───────────────────────┐
                    │  INTAKE 🤖             │ ← Validate & persist
                    └───────────────────────┘
                                    │
                                    ▼
                    ┌───────────────────────┐
                    │  UNDERSTAND 🤖         │ ← OCR extraction (real API)
                    └───────────────────────┘
                                    │
                                    ▼
                    ┌───────────────────────┐
                    │  PREPARE 🤖            │ ← Vendor enrichment (real API)
                    └───────────────────────┘
                                    │
                                    ▼
                    ┌───────────────────────┐
                    │  RETRIEVE 🤖           │ ← Fetch PO/GRN from ERP
                    └───────────────────────┘
                                    │
                                    ▼
                    ┌───────────────────────┐
                    │  MATCH_TWO_WAY 🤖      │ ← Compute match score
                    └───────────────────────┘
                           │
              ┌────────────┴────────────┐
              │                         │
         [MATCHED]                  [FAILED]
              │                         │
              ▼                         ▼
        ┌──────────┐           ┌─────────────────┐
        │RECONCILE │           │ CHECKPOINT_HITL │ ← Save state, pause
        └──────────┘           └─────────────────┘
              │                         │
              │                         ▼
              │                ┌─────────────────┐
              │                │  HITL_DECISION  │ 👤 ← Human review
              │                └─────────────────┘
              │                         │
              │            ┌────────────┴────────────┐
              │            │                         │
              │       [ACCEPT]                  [REJECT]
              │            │                         │
              ◄────────────┘                         │
              │                                      ▼
              ▼                              ┌───────────┐
        ┌──────────┐                         │  COMPLETE │
        │ APPROVE  │                         └───────────┘
        └──────────┘
              │
              ▼
        ┌──────────┐
        │ POSTING  │ ← Post to ERP, schedule payment
        └──────────┘
              │
              ▼
        ┌──────────┐
        │  NOTIFY  │ ← Send emails/notifications
        └──────────┘
              │
              ▼
        ┌──────────┐
        │ COMPLETE │ ← Final payload & audit log
        └──────────┘
              │
              ▼
           [END]
```

---

## 🔧 BigTool - Dynamic Tool Selection

BigTool intelligently selects tools from pools based on capability:

```python
# Tool pools available
TOOL_POOLS = {
    "ocr": ["ocr_space", "google_vision", "tesseract", "aws_textract"],
    "enrichment": ["hunter_io", "clearbit", "people_data_labs"],
    "erp_connector": ["mock_erp", "sap_sandbox", "netsuite"],
    "db": ["sqlite", "postgres", "dynamodb"],
    "email": ["resend", "sendgrid", "ses"],
    "notification": ["slack", "discord", "email"]
}

# Usage
from bigtool import select_tool
tool = select_tool("ocr", context={"file_type": "pdf"})
# Returns: "ocr_space"
```

---

## 🔌 MCP Client Architecture

### COMMON Server (Internal Operations)

Handles operations that don't require external APIs:

- `validate_schema` - Validate invoice payload
- `persist_raw_invoice` - Store raw invoice
- `parse_line_items` - Parse invoice lines
- `normalize_vendor` - Normalize vendor name
- `compute_flags` - Compute risk/validation flags
- `compute_match_score` - 2-way matching
- `create_checkpoint` - Create HITL checkpoint
- `build_accounting_entries` - Generate journal entries

### ATLAS Server (External Integrations)

Handles operations requiring external APIs:

- `ocr_extract` - OCR via OCR.space
- `enrich_vendor` - Vendor enrichment via Hunter.io
- `fetch_po`, `fetch_grn`, `fetch_history` - ERP operations
- `post_to_erp`, `schedule_payment` - ERP posting
- `notify_vendor`, `notify_finance_team` - Notifications

---

## 🎯 HITL (Human-in-the-Loop) Flow

### Checkpoint Creation

When matching fails or invoice exceeds threshold:

1. **CHECKPOINT_HITL** stage creates a checkpoint
2. Full state is persisted to SQLite database
3. Entry added to Human Review queue
4. Workflow pauses (`status: PAUSED`)

### Human Review

1. Reviewer sees pending invoices in UI
2. Can view match score, discrepancies, invoice details
3. Makes ACCEPT or REJECT decision
4. Adds optional notes

### Resume Workflow

1. Decision triggers `resume_workflow()`
2. State is restored from checkpoint
3. If ACCEPT → Continue to RECONCILE → APPROVE → POSTING → NOTIFY → COMPLETE
4. If REJECT → Skip to COMPLETE with `MANUAL_HANDOFF` status

---

## 📡 API Endpoints

### Invoice Processing

```http
POST /api/process
Content-Type: application/json

{
  "invoice_id": "INV-2024-001",
  "vendor_name": "Acme Corp",
  "vendor_tax_id": "12-3456789",
  "invoice_date": "2024-01-15",
  "due_date": "2024-02-15",
  "amount": 15000.00,
  "currency": "USD",
  "line_items": [
    {"desc": "Service A", "qty": 1, "unit_price": 10000, "total": 10000},
    {"desc": "Service B", "qty": 1, "unit_price": 5000, "total": 5000}
  ],
  "attachments": []
}
```

### Human Review

```http
# List pending reviews
GET /human-review/pending

# Submit decision
POST /human-review/decision
{
  "checkpoint_id": "CHK-20240115-abc123",
  "decision": "ACCEPT",
  "notes": "Approved after vendor verification",
  "reviewer_id": "reviewer@company.com"
}
```

### Workflow Status

```http
GET /api/workflow/status/{invoice_id}
GET /api/workflow/logs
GET /api/bigtool/selections
```

---

## 🧪 Testing

### Run Full Workflow Test

```bash
python test_workflow.py
```

### Test Individual Components

```bash
# Test real APIs
python test_real_apis.py

# Test with sample invoices
python -c "
from graph import workflow_runner
import json

with open('sample_invoices.json') as f:
    invoices = json.load(f)

result = workflow_runner.run(invoices['matching_invoice'])
print(json.dumps(result, indent=2, default=str))
"
```

---

## 📋 Configuration

### workflow.json

The workflow is fully configuration-driven. Key settings:

```json
{
  "config": {
    "match_threshold": 0.90,
    "two_way_tolerance_pct": 5,
    "auto_approve_threshold": 10000,
    "human_review_queue": "human_review_queue",
    "checkpoint_table": "checkpoints"
  }
}
```

### Adjusting Behavior

- **match_threshold**: Score below this triggers HITL (default: 0.90)
- **auto_approve_threshold**: Invoices above this always go to HITL (default: $10,000)
- **two_way_tolerance_pct**: Acceptable variance between invoice and PO (default: 5%)

---

## 📈 Execution Logs

Every workflow execution logs:

1. **Stage execution** - Entry/exit for each stage
2. **Tool selections** - BigTool choices with rationale
3. **API calls** - MCP server routing (COMMON/ATLAS)
4. **State updates** - Key state changes
5. **Checkpoint events** - HITL pause/resume

Example output:

```
============================================================
📍 STAGE: INTAKE
   Validating and persisting invoice payload
============================================================
🔧 BigTool: storage → local_fs
   Local filesystem storage
📡 MCP [COMMON] → validate_schema (API: internal)
📡 MCP [COMMON] → persist_raw_invoice (API: internal)

============================================================
📍 STAGE: UNDERSTAND
   Running OCR via OCR.space API (REAL)
============================================================
🔧 BigTool: ocr → ocr_space
   OCR.space - Real API (free tier: 25k requests/month)
📡 MCP [ATLAS] → ocr_extract (API: ocr.space)
   📄 OCR API: ocr.space
   📄 Confidence: 0.95
```

---

## 🔒 Error Handling

The workflow includes:

- **Retry policy**: 3 retries with 2-second backoff
- **Graceful degradation**: Falls back to mock data if APIs fail
- **State persistence**: Never lose progress
- **Comprehensive logging**: Full audit trail

---

## 📝 License

MIT License - See LICENSE file for details.

---

## 🙋 Support

For questions or issues:

1. Check the logs in the UI
2. Review `execution_log` in workflow output
3. Verify API keys are configured
4. Test APIs individually with `test_real_apis.py`

---

**Built with LangGraph + FastAPI + Real APIs**

*Invoice Processing Assessment - Complete Implementation*
