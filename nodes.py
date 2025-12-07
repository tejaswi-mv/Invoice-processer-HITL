"""
LangGraph Nodes - Invoice Processing Assessment
Implements all 12 workflow stages with:
- Deterministic and non-deterministic execution modes
- MCP client integration (COMMON/ATLAS servers)
- BigTool-based tool selection
- Real API integrations (OCR.space, Resend, Hunter.io)
- Real-time event streaming for live UI updates

Uses configuration from workflow.json for thresholds and settings.
"""

import logging
import asyncio
import time
from typing import Dict, Any
from datetime import datetime

from state import InvoiceState, add_to_execution_path, add_node_history
from bigtool import select_tool, get_mcp_server_for_tool
import database as db
from event_stream import (
    emit_stage_start, emit_stage_end, emit_tool_selection,
    emit_mcp_call, emit_log, emit_checkpoint
)

logger = logging.getLogger(__name__)


# =============================================================================
# Configuration Loader - Reads from workflow.json
# =============================================================================

def get_workflow_config() -> Dict[str, Any]:
    """Get configuration values from workflow.json"""
    try:
        from workflow_builder import workflow_config
        if workflow_config:
            return {
                "match_threshold": workflow_config.match_threshold,
                "two_way_tolerance_pct": workflow_config.two_way_tolerance_pct,
                "auto_approve_threshold": workflow_config.auto_approve_threshold,
                "human_review_queue": workflow_config.human_review_queue,
                "checkpoint_table": workflow_config.checkpoint_table
            }
    except ImportError:
        pass
    
    # Fallback defaults
    return {
        "match_threshold": 0.90,
        "two_way_tolerance_pct": 5.0,
        "auto_approve_threshold": 10000.0,
        "human_review_queue": "human_review_queue",
        "checkpoint_table": "checkpoints"
    }


CONFIG = get_workflow_config()


def log_stage(stage: str, message: str):
    """Log stage execution"""
    logger.info(f"{'='*60}")
    logger.info(f"📍 STAGE: {stage}")
    logger.info(f"   {message}")
    logger.info(f"{'='*60}")


def run_async(coro):
    """Run async coroutine in sync context"""
    try:
        loop = asyncio.get_event_loop()
        if loop.is_running():
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor() as executor:
                future = executor.submit(asyncio.run, coro)
                return future.result()
        else:
            return loop.run_until_complete(coro)
    except RuntimeError:
        return asyncio.run(coro)


# =============================================================================
# STAGE 1: INTAKE
# =============================================================================

def intake_node(state: InvoiceState) -> Dict[str, Any]:
    """INTAKE - Accept and validate invoice payload"""
    log_stage("INTAKE", "Validating and persisting invoice payload")
    start_time = time.time()
    emit_stage_start("INTAKE", "deterministic", "Validating and persisting invoice payload")
    
    async def _execute():
        from mcp_clients import execute_ability
        from workflow_builder import WorkflowConfig
        
        payload = state.get("invoice_payload", {})
        
        # Get fallback amount from config (default $1,000)
        config = WorkflowConfig()
        fallback_amount = config._config.get("config", {}).get("fallback_amount", 1000.0)
        
        # ===== AMOUNT FALLBACK LOGIC =====
        original_amount = payload.get("amount")
        amount = original_amount
        amount_source = "parsed"
        
        if amount is None or amount <= 0:
            amount = float(fallback_amount)
            amount_source = "fallback"
            emit_log(f"⚠️ No valid amount detected! Using fallback: ${amount:,.2f}", "warning", "INTAKE")
            logger.warning(f"   ⚠️ No valid amount detected! Using fallback: ${amount:,.2f}")
            logger.warning(f"   💡 Tip: Ensure invoice has clear 'Amount:', 'Total:', or '$X,XXX' format")
            # Update the payload with fallback amount
            payload["amount"] = amount
            payload["amount_source"] = amount_source
        else:
            emit_log(f"💰 Amount detected: ${amount:,.2f}", "info", "INTAKE")
            logger.info(f"   💰 Amount detected: ${amount:,.2f}")
        # ===== END AMOUNT FALLBACK =====
        
        # Select storage tool
        storage_tool = select_tool("storage")
        server = get_mcp_server_for_tool(storage_tool)
        emit_tool_selection("storage", storage_tool, server, "Selected for invoice persistence")
        
        # Validate via COMMON
        emit_mcp_call("COMMON", "validate_schema", "calling")
        validation = await execute_ability("COMMON", "validate_schema", {"payload": payload})
        emit_mcp_call("COMMON", "validate_schema", "success", {"validated": validation.get("validated")})
        
        # Persist via COMMON
        emit_mcp_call("COMMON", "persist_raw_invoice", "calling")
        persist = await execute_ability("COMMON", "persist_raw_invoice", {
            "invoice_id": payload.get("invoice_id"),
            "payload": payload
        })
        emit_mcp_call("COMMON", "persist_raw_invoice", "success", {"raw_id": persist.get("raw_id")})
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("INTAKE", "success", duration_ms, {
            "raw_id": persist.get("raw_id"),
            "validated": validation.get("validated", False),
            "amount": amount
        })
        
        return {
            "current_stage": "INTAKE",
            "completed_stages": ["INTAKE"],
            "raw_id": persist.get("raw_id"),
            "ingest_ts": persist.get("ingest_ts"),
            "validated": validation.get("validated", False),
            "amount_source": amount_source,
            "original_amount": original_amount,
            "invoice_payload": payload,  # Return updated payload with fallback amount
            "execution_log": [{
                "stage": "INTAKE",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": storage_tool,
                "api": "internal",
                "result": "SUCCESS",
                "amount_source": amount_source
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 2: UNDERSTAND
# =============================================================================
def understand_node(state: InvoiceState) -> Dict[str, Any]:
    """UNDERSTAND - OCR extraction using REAL OCR.space API"""
    log_stage("UNDERSTAND", "Running OCR via OCR.space API (REAL)")
    start_time = time.time()
    emit_stage_start("UNDERSTAND", "deterministic", "Running OCR extraction and parsing")
    
    async def _execute():
        from mcp_clients import execute_ability
        
        payload = state.get("invoice_payload", {})
        attachments = payload.get("attachments", [])
        
        # Select OCR tool
        ocr_tool = select_tool("ocr", {"file_type": "pdf"})
        server = get_mcp_server_for_tool(ocr_tool)
        emit_tool_selection("ocr", ocr_tool, server, "Selected for invoice OCR")
        
        # Run OCR via ATLAS (REAL API)
        emit_mcp_call("ATLAS", "ocr_extract", "calling")
        ocr_result = await execute_ability("ATLAS", "ocr_extract", {
            "attachments": attachments,
            "file_url": None  # Would be real URL in production
        })
        
        api_used = ocr_result.get("api", "ocr.space")
        emit_mcp_call("ATLAS", "ocr_extract", "success", {
            "api": api_used,
            "confidence": ocr_result.get("confidence", 0)
        })
        emit_log(f"📄 OCR API: {api_used} | Confidence: {ocr_result.get('confidence', 0):.2%}", "info", "UNDERSTAND")
        logger.info(f"   📄 OCR API: {api_used}")
        logger.info(f"   📄 Confidence: {ocr_result.get('confidence', 0):.2%}")
        
        # Parse line items
        emit_mcp_call("COMMON", "parse_line_items", "calling")
        parse_result = await execute_ability("COMMON", "parse_line_items", {
            "line_items": payload.get("line_items", []),
            "ocr_text": ocr_result.get("invoice_text", "")
        })
        emit_mcp_call("COMMON", "parse_line_items", "success", {
            "items_count": len(parse_result.get("parsed_line_items", []))
        })
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("UNDERSTAND", "success", duration_ms, {
            "ocr_api": api_used,
            "confidence": ocr_result.get("confidence", 0),
            "items_parsed": len(parse_result.get("parsed_line_items", []))
        })
        
        return {
            "current_stage": "UNDERSTAND",
            "completed_stages": state.get("completed_stages", []) + ["UNDERSTAND"],
            "invoice_text": ocr_result.get("invoice_text", ""),
            "parsed_line_items": parse_result.get("parsed_line_items", []),
            "detected_pos": [f"PO-{payload.get('invoice_id', '001')}"],
            "ocr_confidence": ocr_result.get("confidence", 0),
            "ocr_api_used": api_used,
            "execution_log": state.get("execution_log", []) + [{
                "stage": "UNDERSTAND",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": ocr_tool,
                "api": api_used,
                "result": "SUCCESS"
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 3: PREPARE
# =============================================================================
def prepare_node(state: InvoiceState) -> Dict[str, Any]:
    """PREPARE - Normalize and enrich vendor using REAL Hunter.io API"""
    log_stage("PREPARE", "Enriching vendor via Hunter.io API (REAL)")
    start_time = time.time()
    emit_stage_start("PREPARE", "deterministic", "Enriching vendor profile and computing flags")
    
    async def _execute():
        from mcp_clients import execute_ability
        
        payload = state.get("invoice_payload", {})
        vendor_name = payload.get("vendor_name", "")
        
        # Select enrichment tool
        enrichment_tool = select_tool("enrichment", {"vendor": vendor_name})
        emit_tool_selection("enrichment", enrichment_tool, get_mcp_server_for_tool(enrichment_tool), "Selected for PREPARE")
        
        # Normalize via COMMON
        normalize = await execute_ability("COMMON", "normalize_vendor", {"vendor_name": vendor_name})
        
        # Enrich via ATLAS (REAL API)
        enrich = await execute_ability("ATLAS", "enrich_vendor", {"vendor_name": vendor_name})
        
        api_used = enrich.get("api", "hunter.io")
        logger.info(f"   🏢 Enrichment API: {api_used}")
        logger.info(f"   🏢 Verified: {enrich.get('verified', False)}")
        
        # Compute flags
        flags = await execute_ability("COMMON", "compute_flags", {
            "vendor_profile": enrich,
            "invoice": payload
        })
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("PREPARE", "success", duration_ms)
        
        return {
            "current_stage": "PREPARE",
            "completed_stages": state.get("completed_stages", []) + ["PREPARE"],
            "vendor_profile": {
                "normalized_name": normalize.get("normalized"),
                "tax_id": payload.get("vendor_tax_id"),
                "enrichment_meta": enrich.get("enrichment_meta", {}),
                "credit_score": enrich.get("credit_score", 700),
                "risk_score": enrich.get("risk_score", 0.3),
                "verified": enrich.get("verified", False)
            },
            "normalized_invoice": {
                "amount": payload.get("amount"),
                "currency": payload.get("currency"),
                "line_items": payload.get("line_items")
            },
            "flags": flags.get("flags", {}),
            "enrichment_api_used": api_used,
            "execution_log": state.get("execution_log", []) + [{
                "stage": "PREPARE",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": enrichment_tool,
                "api": api_used,
                "result": "SUCCESS"
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 4: RETRIEVE
# =============================================================================
def retrieve_node(state: InvoiceState) -> Dict[str, Any]:
    """RETRIEVE - Fetch PO, GRN, and history from ERP"""
    log_stage("RETRIEVE", "Fetching data from ERP")
    start_time = time.time()
    emit_stage_start("RETRIEVE", "deterministic", "Fetching PO, GRN, and history from ERP")
    
    async def _execute():
        from mcp_clients import execute_ability
        
        payload = state.get("invoice_payload", {})
        
        erp_tool = select_tool("erp_connector")
        emit_tool_selection("erp_connector", erp_tool, get_mcp_server_for_tool(erp_tool), "Selected for POSTING")
        emit_tool_selection("erp_connector", erp_tool, get_mcp_server_for_tool(erp_tool), "Selected for RETRIEVE")
        
        # Fetch POs via ATLAS
        po_result = await execute_ability("ATLAS", "fetch_po", {
            "invoice_id": payload.get("invoice_id"),
            "vendor_name": payload.get("vendor_name"),
            "amount": payload.get("amount"),
            "line_items": payload.get("line_items")
        })
        
        # Fetch GRNs
        grn_result = await execute_ability("ATLAS", "fetch_grn", {
            "po_number": po_result.get("matched_pos", [{}])[0].get("po_number", "")
        })
        
        # Fetch history
        history = await execute_ability("ATLAS", "fetch_history", {
            "vendor_name": payload.get("vendor_name")
        })
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("RETRIEVE", "success", duration_ms)
        
        return {
            "current_stage": "RETRIEVE",
            "completed_stages": state.get("completed_stages", []) + ["RETRIEVE"],
            "matched_pos": po_result.get("matched_pos", []),
            "matched_grns": grn_result.get("matched_grns", []),
            "history": history.get("history", []),
            "erp_api_used": po_result.get("api", "mock_erp"),
            "execution_log": state.get("execution_log", []) + [{
                "stage": "RETRIEVE",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": erp_tool,
                "api": po_result.get("api", "mock_erp"),
                "result": "SUCCESS"
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 5: MATCH_TWO_WAY
# =============================================================================
def match_two_way_node(state: InvoiceState) -> Dict[str, Any]:
    """MATCH_TWO_WAY - Compute 2-way match score"""
    log_stage("MATCH_TWO_WAY", "Computing 2-way match score")
    start_time = time.time()
    emit_stage_start("MATCH_TWO_WAY", "deterministic", "Computing 2-way match score")
    
    async def _execute():
        from mcp_clients import execute_ability
        
        payload = state.get("invoice_payload", {})
        matched_pos = state.get("matched_pos", [])
        
        invoice_amount = payload.get("amount", 0)
        po_amount = matched_pos[0].get("amount", 0) if matched_pos else 0
        
        match_result = await execute_ability("COMMON", "compute_match_score", {
            "invoice_amount": invoice_amount,
            "po_amount": po_amount,
            "tolerance_pct": CONFIG["two_way_tolerance_pct"]
        })
        
        match_score = match_result.get("match_score", 0)
        threshold = CONFIG["match_threshold"]  # From workflow.json
        result = "MATCHED" if match_score >= threshold else "FAILED"
        
        logger.info(f"   📊 Invoice: ${invoice_amount:,.2f} | PO: ${po_amount:,.2f}")
        logger.info(f"   📊 Match Score: {match_score:.3f} (threshold: {threshold})")
        logger.info(f"   📊 Result: {result}")
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("MATCH_TWO_WAY", "success", duration_ms)
        
        return {
            "current_stage": "MATCH_TWO_WAY",
            "completed_stages": state.get("completed_stages", []) + ["MATCH_TWO_WAY"],
            "match_score": match_score,
            "match_result": result,
            "tolerance_pct": match_result.get("difference_pct", 0),
            "match_evidence": {
                "po_number": matched_pos[0].get("po_number") if matched_pos else "N/A",
                "po_amount": po_amount,
                "invoice_amount": invoice_amount
            },
            "execution_log": state.get("execution_log", []) + [{
                "stage": "MATCH_TWO_WAY",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": "MatchEngine",
                "api": "internal",
                "result": result,
                "match_score": match_score
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 6: CHECKPOINT_HITL
# =============================================================================
def checkpoint_hitl_node(state: InvoiceState) -> Dict[str, Any]:
    """CHECKPOINT_HITL - Create checkpoint for human review"""
    log_stage("CHECKPOINT_HITL", "Creating checkpoint for human review")
    start_time = time.time()
    emit_stage_start("CHECKPOINT_HITL", "deterministic", "Saving state for human review")
    
    async def _execute():
        from mcp_clients import execute_ability
        from real_apis import RealAPIManager
        
        payload = state.get("invoice_payload", {})
        amount = payload.get("amount", 0)
        match_score = state.get("match_score", 0)
        match_result = state.get("match_result", "")
        invoice_id = payload.get("invoice_id", "Unknown")
        vendor_name = payload.get("vendor_name", "Unknown")
        
        db_tool = select_tool("db")
        emit_tool_selection("db", db_tool, get_mcp_server_for_tool(db_tool), "Selected for CHECKPOINT_HITL")
        
        checkpoint = await execute_ability("COMMON", "create_checkpoint", {
            "invoice_id": payload.get("invoice_id"),
            "state": dict(state)
        })
        
        checkpoint_id = checkpoint.get("checkpoint_id")
        threshold = CONFIG["match_threshold"]
        auto_approve_threshold = CONFIG.get("auto_approve_threshold", 10000)
        
        # Determine reason for HITL
        if match_result != "MATCHED" or match_score < threshold:
            reason = f"Match failed: score {match_score:.3f} < threshold {threshold}"
        elif amount > auto_approve_threshold:
            reason = f"High value invoice: ${amount:,.2f} exceeds auto-approve threshold ${auto_approve_threshold:,.2f}"
        else:
            reason = "Manual review required"
        
        # Save to database
        db_result = db.save_checkpoint(
            checkpoint_id=checkpoint_id,
            invoice_id=payload.get("invoice_id"),
            vendor_name=payload.get("vendor_name"),
            amount=payload.get("amount"),
            state=dict(state),
            reason=reason
        )
        
        logger.info(f"")
        logger.info(f"   {'='*50}")
        logger.info(f"   ⏸️  WORKFLOW PAUSED - HUMAN REVIEW REQUIRED")
        logger.info(f"   {'='*50}")
        logger.info(f"   📄 Invoice: {payload.get('invoice_id')}")
        logger.info(f"   💰 Amount: ${amount:,.2f}")
        logger.info(f"   📊 Match Score: {match_score:.1%}")
        logger.info(f"   ⚠️  Reason: {reason}")
        logger.info(f"   🎫 Checkpoint ID: {checkpoint_id}")
        logger.info(f"   👉 Go to Human Review tab to Accept/Reject")
        logger.info(f"   {'='*50}")
        logger.info(f"")
        
        # Send email notification for review required
        try:
            api = RealAPIManager()
            
            html_body = f"""
            <html>
            <body style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto;">
                <div style="background: linear-gradient(135deg, #f59e0b, #d97706); padding: 20px; border-radius: 10px;">
                    <h1 style="color: white; margin: 0;">⏸️ Invoice Requires Review</h1>
                </div>
                <div style="padding: 20px; background: #f8fafc; border-radius: 0 0 10px 10px;">
                    <div style="background: #fef3c7; border: 1px solid #f59e0b; padding: 15px; border-radius: 5px; margin-bottom: 20px;">
                        <strong style="color: #92400e;">⚠️ {reason}</strong>
                    </div>
                    
                    <table style="width: 100%; border-collapse: collapse; margin: 20px 0;">
                        <tr>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Invoice ID:</strong></td>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{invoice_id}</td>
                        </tr>
                        <tr>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Vendor:</strong></td>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{vendor_name}</td>
                        </tr>
                        <tr>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Amount:</strong></td>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0; color: #f59e0b; font-weight: bold;">${amount:,.2f}</td>
                        </tr>
                        <tr>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Match Score:</strong></td>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{match_score:.1%}</td>
                        </tr>
                        <tr>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Checkpoint ID:</strong></td>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0; font-family: monospace;">{checkpoint_id}</td>
                        </tr>
                    </table>
                    
                    <div style="text-align: center; margin: 20px 0;">
                        <a href="http://localhost:8000" style="background: #0d9488; color: white; padding: 12px 24px; text-decoration: none; border-radius: 5px; display: inline-block;">
                            Review Invoice →
                        </a>
                    </div>
                    
                    <p style="color: #64748b; font-size: 12px;">
                        Go to the Human Review tab in the Invoice Processing System to approve or reject this invoice.
                    </p>
                </div>
            </body>
            </html>
            """
            
            result = await api.send_email({
                "subject": f"⏸️ Invoice {invoice_id} - Review Required (${amount:,.2f})",
                "html_body": html_body
            })
            
            if result.get("success"):
                logger.info(f"   📧 Review notification email sent!")
            else:
                logger.warning(f"   ⚠️ Failed to send review email: {result.get('error')}")
                
        except Exception as e:
            logger.warning(f"   ⚠️ Could not send review notification email: {e}")
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("CHECKPOINT_HITL", "success", duration_ms)
        
        return {
            "current_stage": "CHECKPOINT_HITL",
            "completed_stages": state.get("completed_stages", []) + ["CHECKPOINT_HITL"],
            "workflow_status": "PAUSED",
            "status": "PAUSED",
            "hitl_checkpoint_id": checkpoint_id,
            "review_url": db_result.get("review_url"),
            "paused_reason": reason,
            "execution_log": state.get("execution_log", []) + [{
                "stage": "CHECKPOINT_HITL",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": db_tool,
                "api": "internal",
                "result": "PAUSED"
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 7: HITL_DECISION
# =============================================================================
def hitl_decision_node(state: InvoiceState) -> Dict[str, Any]:
    """HITL_DECISION - Process human decision"""
    log_stage("HITL_DECISION", "Processing human decision")
    start_time = time.time()
    emit_stage_start("HITL_DECISION", "non-deterministic", "Processing human review decision")
    
    decision = state.get("human_decision", "PENDING")
    reviewer_id = state.get("reviewer_id", "unknown")
    notes = state.get("reviewer_notes", "")
    
    logger.info(f"   👤 Reviewer: {reviewer_id}")
    logger.info(f"   📋 Decision: {decision}")
    
    if decision == "ACCEPT":
        workflow_status = "RUNNING"
        resume_token = f"RESUME-{state.get('hitl_checkpoint_id')}-ACCEPTED"
    elif decision == "REJECT":
        workflow_status = "MANUAL_HANDOFF"
        resume_token = None
    else:
        workflow_status = "PAUSED"
        resume_token = None
    
    return {
        "current_stage": "HITL_DECISION",
        "completed_stages": state.get("completed_stages", []) + ["HITL_DECISION"],
        "workflow_status": workflow_status,
        "human_decision": decision,
        "reviewer_id": reviewer_id,
        "reviewer_notes": notes,
        "resume_token": resume_token,
        "execution_log": state.get("execution_log", []) + [{
            "stage": "HITL_DECISION",
            "timestamp": datetime.utcnow().isoformat(),
            "tool": "HumanUI",
            "api": "internal",
            "result": decision
        }]
    }


# =============================================================================
# STAGE 8: RECONCILE
# =============================================================================
def reconcile_node(state: InvoiceState) -> Dict[str, Any]:
    """RECONCILE - Build accounting entries"""
    log_stage("RECONCILE", "Building accounting entries")
    start_time = time.time()
    emit_stage_start("RECONCILE", "deterministic", "Building accounting entries")
    
    async def _execute():
        from mcp_clients import execute_ability
        
        payload = state.get("invoice_payload", {})
        
        entries = await execute_ability("COMMON", "build_accounting_entries", {
            "amount": payload.get("amount"),
            "vendor_name": payload.get("vendor_name"),
            "invoice_id": payload.get("invoice_id")
        })
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("RECONCILE", "success", duration_ms)
        
        return {
            "current_stage": "RECONCILE",
            "completed_stages": state.get("completed_stages", []) + ["RECONCILE"],
            "accounting_entries": entries.get("accounting_entries", []),
            "reconciliation_report": {
                "invoice_id": payload.get("invoice_id"),
                "vendor": payload.get("vendor_name"),
                "amount": payload.get("amount"),
                "entries_created": len(entries.get("accounting_entries", []))
            },
            "execution_log": state.get("execution_log", []) + [{
                "stage": "RECONCILE",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": "AccountingEngine",
                "api": "internal",
                "result": "SUCCESS"
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 9: APPROVE
# =============================================================================
def approve_node(state: InvoiceState) -> Dict[str, Any]:
    """APPROVE - Apply approval policy"""
    log_stage("APPROVE", "Applying approval policy")
    start_time = time.time()
    emit_stage_start("APPROVE", "deterministic", "Applying approval policies")
    
    async def _execute():
        from mcp_clients import execute_ability
        
        payload = state.get("invoice_payload", {})
        
        # Get amount with fallback - be robust about None values
        amount = payload.get("amount")
        if amount is None:
            # Try to get from state directly
            amount = state.get("amount", 0)
        if amount is None:
            amount = 0
        
        approval = await execute_ability("ATLAS", "apply_approval_policy", {
            "amount": float(amount)
        })
        
        logger.info(f"   ✅ Status: {approval.get('approval_status')}")
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("APPROVE", "success", duration_ms)
        
        return {
            "current_stage": "APPROVE",
            "completed_stages": state.get("completed_stages", []) + ["APPROVE"],
            "approval_status": approval.get("approval_status"),
            "approver_id": approval.get("approver_id"),
            "execution_log": state.get("execution_log", []) + [{
                "stage": "APPROVE",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": "WorkflowEngine",
                "api": "internal",
                "result": approval.get("approval_status")
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 10: POSTING
# =============================================================================
def posting_node(state: InvoiceState) -> Dict[str, Any]:
    """POSTING - Post to ERP and schedule payment"""
    log_stage("POSTING", "Posting to ERP")
    start_time = time.time()
    emit_stage_start("POSTING", "deterministic", "Posting to ERP and scheduling payment")
    
    async def _execute():
        from mcp_clients import execute_ability
        
        payload = state.get("invoice_payload", {})
        entries = state.get("accounting_entries", [])
        
        erp_tool = select_tool("erp_connector")
        
        # Post to ERP
        post = await execute_ability("ATLAS", "post_to_erp", {
            "accounting_entries": entries,
            "invoice_id": payload.get("invoice_id"),
            "vendor_name": payload.get("vendor_name"),
            "due_date": payload.get("due_date")
        })
        
        # Schedule payment
        payment = await execute_ability("ATLAS", "schedule_payment", {
            "invoice_id": payload.get("invoice_id"),
            "due_date": payload.get("due_date"),
            "amount": payload.get("amount"),
            "vendor_name": payload.get("vendor_name")
        })
        
        logger.info(f"   📝 ERP TXN: {post.get('erp_txn_id')}")
        logger.info(f"   💰 Payment: {payment.get('scheduled_payment_id')}")
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("POSTING", "success", duration_ms)
        
        return {
            "current_stage": "POSTING",
            "completed_stages": state.get("completed_stages", []) + ["POSTING"],
            "posted": post.get("posted", False),
            "erp_txn_id": post.get("erp_txn_id"),
            "scheduled_payment_id": payment.get("scheduled_payment_id"),
            "execution_log": state.get("execution_log", []) + [{
                "stage": "POSTING",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": erp_tool,
                "api": post.get("api", "mock_erp"),
                "result": "SUCCESS"
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 11: NOTIFY
# =============================================================================
def notify_node(state: InvoiceState) -> Dict[str, Any]:
    """NOTIFY - Send REAL notifications via Email/Slack/Discord"""
    log_stage("NOTIFY", "Sending notifications via REAL APIs")
    start_time = time.time()
    emit_stage_start("NOTIFY", "deterministic", "Sending notifications")
    
    async def _execute():
        from mcp_clients import execute_ability
        
        payload = state.get("invoice_payload", {})
        
        email_tool = select_tool("email")
        emit_tool_selection("email", email_tool, get_mcp_server_for_tool(email_tool), "Selected for NOTIFY")
        notification_tool = select_tool("notification")
        
        # Notify vendor via Resend (REAL API)
        vendor_notify = await execute_ability("ATLAS", "notify_vendor", {
            "vendor_name": payload.get("vendor_name"),
            "invoice_id": payload.get("invoice_id"),
            "amount": payload.get("amount")
        })
        
        logger.info(f"   📧 Vendor Email: {vendor_notify.get('api')} - {vendor_notify.get('status')}")
        
        # Notify finance team via Slack/Discord (REAL APIs)
        finance_notify = await execute_ability("ATLAS", "notify_finance_team", {
            "invoice_id": payload.get("invoice_id"),
            "amount": payload.get("amount"),
            "vendor_name": payload.get("vendor_name")
        })
        
        logger.info(f"   🔔 Finance: {finance_notify.get('channels_notified', 0)} channels notified")
        
        duration_ms = int((time.time() - start_time) * 1000)
        emit_stage_end("NOTIFY", "success", duration_ms)
        
        return {
            "current_stage": "NOTIFY",
            "completed_stages": state.get("completed_stages", []) + ["NOTIFY"],
            "notify_status": {
                "vendor": vendor_notify.get("status"),
                "finance": "SENT" if finance_notify.get("success") else "FAILED"
            },
            "notified_parties": [
                payload.get("vendor_name"),
                "finance_team"
            ],
            "notification_apis_used": {
                "vendor": vendor_notify.get("api"),
                "finance": finance_notify.get("api")
            },
            "execution_log": state.get("execution_log", []) + [{
                "stage": "NOTIFY",
                "timestamp": datetime.utcnow().isoformat(),
                "tool": f"{email_tool}/{notification_tool}",
                "api": f"{vendor_notify.get('api')}, {finance_notify.get('api')}",
                "result": "SUCCESS"
            }]
        }
    
    return run_async(_execute())


# =============================================================================
# STAGE 12: COMPLETE
# =============================================================================
def complete_node(state: InvoiceState) -> Dict[str, Any]:
    """COMPLETE - Finalize workflow"""
    log_stage("COMPLETE", "Finalizing workflow")
    start_time = time.time()
    emit_stage_start("COMPLETE", "deterministic", "Finalizing workflow and audit log")
    
    payload = state.get("invoice_payload", {})
    
    db_tool = select_tool("db")
    
    final_payload = {
        "invoice_id": payload.get("invoice_id"),
        "vendor_name": payload.get("vendor_name"),
        "amount": payload.get("amount"),
        "currency": payload.get("currency"),
        "match_score": state.get("match_score"),
        "match_result": state.get("match_result"),
        "human_decision": state.get("human_decision"),
        "approval_status": state.get("approval_status"),
        "erp_txn_id": state.get("erp_txn_id"),
        "scheduled_payment_id": state.get("scheduled_payment_id"),
        "completed_stages": state.get("completed_stages", []) + ["COMPLETE"]
    }
    
    # Save completed workflow
    db.save_completed_workflow(
        invoice_id=payload.get("invoice_id"),
        status="COMPLETED",
        final_payload=final_payload
    )
    
    # Create a clear summary
    logger.info(f"")
    logger.info(f"{'='*60}")
    logger.info(f"✅ WORKFLOW COMPLETED SUCCESSFULLY")
    logger.info(f"{'='*60}")
    logger.info(f"   📄 Invoice ID:    {payload.get('invoice_id')}")
    logger.info(f"   🏢 Vendor:        {payload.get('vendor_name')}")
    logger.info(f"   💰 Amount:        ${payload.get('amount', 0):,.2f}")
    logger.info(f"   📊 Match Score:   {state.get('match_score', 0):.1%}")
    logger.info(f"   ✅ Match Result:  {state.get('match_result', 'N/A')}")
    logger.info(f"   📝 ERP TXN ID:    {state.get('erp_txn_id', 'N/A')}")
    logger.info(f"   💳 Payment ID:    {state.get('scheduled_payment_id', 'N/A')}")
    logger.info(f"   📧 Email Status:  {state.get('notify_status', {}).get('vendor_email', 'N/A')}")
    logger.info(f"   💬 Discord:       {state.get('notify_status', {}).get('discord', 'N/A')}")
    logger.info(f"{'='*60}")
    logger.info(f"")
    
    execution_log = state.get("execution_log", [])
    execution_log.append({
        "stage": "COMPLETE",
        "timestamp": datetime.utcnow().isoformat(),
        "tool": db_tool,
        "api": "internal",
        "result": "COMPLETED"
    })
    
    return {
        "current_stage": "COMPLETE",
        "completed_stages": state.get("completed_stages", []) + ["COMPLETE"],
        "workflow_status": "COMPLETED",
        "final_payload": final_payload,
        "audit_log": execution_log,
        "status": "COMPLETED"
    }


# =============================================================================
# ROUTING FUNCTIONS
# =============================================================================
def route_after_match(state: InvoiceState) -> str:
    """Route based on match result"""
    match_result = state.get("match_result", "")
    
    if match_result == "MATCHED":
        logger.info("   ➡️  Routing: MATCHED → RECONCILE (skipping HITL)")
        return "reconcile"
    else:
        logger.info("   ➡️  Routing: FAILED → CHECKPOINT_HITL")
        return "checkpoint_hitl"


def route_after_hitl_decision(state: InvoiceState) -> str:
    """Route based on human decision"""
    decision = state.get("human_decision", "")
    
    if decision == "ACCEPT":
        logger.info("   ➡️  Routing: ACCEPTED → RECONCILE")
        return "reconcile"
    elif decision == "REJECT":
        logger.info("   ➡️  Routing: REJECTED → COMPLETE")
        return "complete"
    else:
        return "hitl_decision"
