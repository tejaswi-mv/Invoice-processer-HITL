"""
Invoice Processing Workflow State Schema
LangGraph Invoice Processing Assessment

This state is passed between all nodes and persisted at checkpoints.
Supports HITL (Human-in-the-Loop) checkpointing and resume functionality.
"""

from typing import TypedDict, List, Dict, Any, Optional
from dataclasses import dataclass, field
from datetime import datetime
import json


class LineItem(TypedDict):
    desc: str
    qty: float
    unit_price: float
    total: float


class InvoicePayload(TypedDict):
    invoice_id: str
    vendor_name: str
    vendor_tax_id: str
    invoice_date: str
    due_date: str
    amount: float
    currency: str
    line_items: List[LineItem]
    attachments: List[str]


class VendorProfile(TypedDict):
    normalized_name: str
    tax_id: str
    enrichment_meta: Dict[str, Any]
    credit_score: Optional[float]
    risk_score: Optional[float]


class MatchEvidence(TypedDict):
    po_number: str
    po_amount: float
    invoice_amount: float
    line_item_matches: List[Dict[str, Any]]
    discrepancies: List[str]


class AccountingEntry(TypedDict):
    entry_id: str
    account_code: str
    debit: float
    credit: float
    description: str


class InvoiceState(TypedDict, total=False):
    """
    Complete state schema for the Invoice Processing LangGraph Workflow.
    
    This state structure supports:
    - Deterministic and non-deterministic stage execution
    - HITL checkpoint/resume functionality
    - MCP client orchestration (COMMON/ATLAS servers)
    - Bigtool-based tool selection
    - Full audit trail and execution logging
    
    Key sections:
    - Job information: Identifies the workflow run
    - Objects: Core data store for all business objects
    - Execution outputs: Tool and stage results
    - Tracking: Execution path and history
    - Current state: Current position in workflow
    - Timestamps: For auditing
    - Configuration: Blueprint and connector configs
    """
    
    # === Job Information ===
    job_id: str
    app_id: str
    
    # === Objects - Core Data Store ===
    # All business objects (invoices, POs, vendor profiles, etc.)
    objects: Dict[str, Any]
    
    # === Execution Outputs ===
    tool_outputs: Dict[str, Any]      # Raw tool responses
    stage_outputs: Dict[str, Any]     # Processed stage results
    
    # === Tracking ===
    execution_path: List[str]         # Path taken through graph
    errors: List[Dict[str, Any]]      # Error log
    warnings: List[Dict[str, Any]]    # Warning log
    node_history: List[Dict[str, Any]]  # Detailed execution history
    
    # === Current State ===
    current_node: str
    current_stage: str
    current_stage_type: str
    next_node: str
    workflow_status: str  # RUNNING, PAUSED, COMPLETED, FAILED, MANUAL_HANDOFF
    
    # === Timestamps ===
    updated_at: str
    created_at: str
    
    # === Configuration ===
    blueprint: Dict[str, Any]
    connectors: Dict[str, Any]
    
    # === Input Data ===
    invoice_payload: InvoicePayload
    completed_stages: List[str]
    
    # === INTAKE Stage Output ===
    raw_id: str
    ingest_ts: str
    validated: bool
    storage_tool_used: str
    
    # === UNDERSTAND Stage Output ===
    parsed_invoice: Dict[str, Any]
    ocr_tool_used: str
    invoice_text: str
    parsed_line_items: List[LineItem]
    detected_pos: List[str]
    
    # === PREPARE Stage Output ===
    vendor_profile: VendorProfile
    normalized_invoice: Dict[str, Any]
    flags: Dict[str, Any]
    enrichment_tool_used: str
    
    # === RETRIEVE Stage Output ===
    matched_pos: List[Dict[str, Any]]
    matched_grns: List[Dict[str, Any]]
    history: List[Dict[str, Any]]
    erp_tool_used: str
    
    # === MATCH_TWO_WAY Stage Output ===
    match_score: float
    match_result: str  # MATCHED or FAILED
    tolerance_pct: float
    match_evidence: MatchEvidence
    
    # === CHECKPOINT_HITL Stage Output ===
    hitl_checkpoint_id: str
    review_url: str
    paused_reason: str
    checkpoint_created_at: str
    db_tool_used: str
    
    # === HITL_DECISION Stage Output ===
    human_decision: str  # ACCEPT or REJECT
    reviewer_id: str
    reviewer_notes: str
    resume_token: str
    decision_timestamp: str
    
    # === RECONCILE Stage Output ===
    accounting_entries: List[AccountingEntry]
    reconciliation_report: Dict[str, Any]
    
    # === APPROVE Stage Output ===
    approval_status: str  # AUTO_APPROVED, ESCALATED, APPROVED
    approver_id: str
    approval_timestamp: str
    
    # === POSTING Stage Output ===
    posted: bool
    erp_txn_id: str
    scheduled_payment_id: str
    payment_due_date: str
    posting_tool_used: str
    
    # === NOTIFY Stage Output ===
    notify_status: Dict[str, str]
    notified_parties: List[str]
    email_tool_used: str
    
    # === COMPLETE Stage Output ===
    final_payload: Dict[str, Any]
    audit_log: List[Dict[str, Any]]
    status: str
    completed_at: str
    
    # === Error Tracking ===
    retry_count: int
    
    # === Audit Trail ===
    execution_log: List[Dict[str, Any]]


def create_initial_state(invoice_payload: dict, job_id: str = None, app_id: str = None) -> InvoiceState:
    """
    Create initial state from invoice payload.
    
    Args:
        invoice_payload: The invoice data to process
        job_id: Optional job identifier
        app_id: Optional application identifier
        
    Returns:
        Initialized InvoiceState ready for workflow execution
    """
    import uuid
    
    now = datetime.utcnow().isoformat()
    job_id = job_id or f"job-{uuid.uuid4().hex[:8]}"
    app_id = app_id or "invoice-processor"
    
    return InvoiceState(
        # Job info
        job_id=job_id,
        app_id=app_id,
        
        # Objects - the core data store
        objects={
            "invoice_new": invoice_payload,
            "invoice_data": {},
            "vendor_profile": {},
            "purchase_order": {},
            "matching_result": {},
        },
        
        # Execution outputs
        tool_outputs={},
        stage_outputs={},
        
        # Tracking
        execution_path=[],
        errors=[],
        warnings=[],
        node_history=[],
        
        # Current state
        current_node="",
        current_stage="INTAKE",
        current_stage_type="INTAKE",
        next_node="",
        workflow_status="RUNNING",
        
        # Timestamps
        created_at=now,
        updated_at=now,
        
        # Configuration
        blueprint={},
        connectors={},
        
        # Input data
        invoice_payload=invoice_payload,
        completed_stages=[],
        retry_count=0,
        execution_log=[]
    )


def update_state_objects(state: InvoiceState, key: str, value: Any) -> InvoiceState:
    """Update a specific object in the state's objects dict."""
    if "objects" not in state:
        state["objects"] = {}
    state["objects"][key] = value
    state["updated_at"] = datetime.utcnow().isoformat()
    return state


def add_tool_output(state: InvoiceState, node_name: str, tool_name: str, result: Dict[str, Any]) -> InvoiceState:
    """Add a tool output to the state."""
    if "tool_outputs" not in state:
        state["tool_outputs"] = {}
    key = f"{node_name}_{tool_name}"
    state["tool_outputs"][key] = result
    state["updated_at"] = datetime.utcnow().isoformat()
    return state


def add_stage_output(state: InvoiceState, stage_id: str, output: Dict[str, Any]) -> InvoiceState:
    """Add a stage output to the state."""
    if "stage_outputs" not in state:
        state["stage_outputs"] = {}
    state["stage_outputs"][stage_id] = output
    state["updated_at"] = datetime.utcnow().isoformat()
    return state


def add_to_execution_path(state: InvoiceState, node_name: str) -> InvoiceState:
    """Add a node to the execution path."""
    if "execution_path" not in state:
        state["execution_path"] = []
    state["execution_path"].append(node_name)
    state["updated_at"] = datetime.utcnow().isoformat()
    return state


def add_node_history(state: InvoiceState, node_name: str, status: str, details: Dict[str, Any] = None) -> InvoiceState:
    """Add a node execution record to history."""
    if "node_history" not in state:
        state["node_history"] = []
    state["node_history"].append({
        "node": node_name,
        "status": status,
        "timestamp": datetime.utcnow().isoformat(),
        "details": details or {}
    })
    state["updated_at"] = datetime.utcnow().isoformat()
    return state


def add_error(state: InvoiceState, error: str, node: str = None, details: Dict[str, Any] = None) -> InvoiceState:
    """Add an error to the state."""
    if "errors" not in state:
        state["errors"] = []
    state["errors"].append({
        "error": error,
        "node": node,
        "timestamp": datetime.utcnow().isoformat(),
        "details": details or {}
    })
    state["updated_at"] = datetime.utcnow().isoformat()
    return state


def add_warning(state: InvoiceState, warning: str, node: str = None, details: Dict[str, Any] = None) -> InvoiceState:
    """Add a warning to the state."""
    if "warnings" not in state:
        state["warnings"] = []
    state["warnings"].append({
        "warning": warning,
        "node": node,
        "timestamp": datetime.utcnow().isoformat(),
        "details": details or {}
    })
    state["updated_at"] = datetime.utcnow().isoformat()
    return state


def serialize_state(state: InvoiceState) -> str:
    """Serialize state to JSON string for checkpoint storage"""
    return json.dumps(dict(state), default=str)


def deserialize_state(state_json: str) -> InvoiceState:
    """Deserialize state from JSON string for checkpoint resume"""
    return InvoiceState(**json.loads(state_json))


def get_state_summary(state: InvoiceState) -> Dict[str, Any]:
    """Get a summary of the current state for logging/display."""
    return {
        "job_id": state.get("job_id"),
        "current_stage": state.get("current_stage"),
        "workflow_status": state.get("workflow_status"),
        "execution_path": state.get("execution_path", []),
        "completed_stages": state.get("completed_stages", []),
        "error_count": len(state.get("errors", [])),
        "warning_count": len(state.get("warnings", [])),
    }
