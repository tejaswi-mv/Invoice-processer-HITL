"""
MCP Clients - Invoice Processing Assessment
COMMON Server: Internal operations (no external APIs)
ATLAS Server: External integrations (uses REAL APIs)

This module implements the MCP (Model Context Protocol) client architecture:
- COMMON Server: Internal operations like validation, parsing, checkpoints
- ATLAS Server: External system integrations (OCR, Email, ERP, etc.)

Real APIs Used:
- OCR: OCR.space (free tier)
- Email: Resend (free tier)
- Notifications: Slack/Discord webhooks (free)
- Enrichment: Hunter.io (free tier)
"""

import logging
import asyncio
from typing import Dict, Any, List, Optional
from datetime import datetime, timedelta
from abc import ABC, abstractmethod

from real_apis import api_manager
from bigtool import get_mcp_server_for_tool

logger = logging.getLogger(__name__)


class MCPClient(ABC):
    """Base MCP Client"""
    
    def __init__(self, server_name: str):
        self.server_name = server_name
        self.call_log: list = []
    
    @abstractmethod
    async def execute(self, ability: str, params: Dict[str, Any]) -> Dict[str, Any]:
        pass
    
    def log_call(self, ability: str, result: Dict[str, Any]):
        self.call_log.append({
            "timestamp": datetime.utcnow().isoformat(),
            "server": self.server_name,
            "ability": ability,
            "success": result.get("success", True)
        })
        api_used = result.get("api", "internal")
        logger.info(f"📡 MCP [{self.server_name}] → {ability} (API: {api_used})")


# =============================================================================
# COMMON SERVER - Internal Operations (No External APIs)
# =============================================================================

class COMMONClient(MCPClient):
    """
    COMMON Server - Internal Operations
    No external API calls, just internal logic.
    """
    
    def __init__(self):
        super().__init__("COMMON")
    
    async def execute(self, ability: str, params: Dict[str, Any]) -> Dict[str, Any]:
        handlers = {
            "validate_schema": self._validate_schema,
            "persist_raw_invoice": self._persist_raw_invoice,
            "parse_line_items": self._parse_line_items,
            "normalize_vendor": self._normalize_vendor,
            "compute_flags": self._compute_flags,
            "compute_match_score": self._compute_match_score,
            "create_checkpoint": self._create_checkpoint,
            "build_accounting_entries": self._build_accounting_entries,
            "create_audit_log": self._create_audit_log,
        }
        
        handler = handlers.get(ability)
        if not handler:
            result = {"success": False, "error": f"Unknown ability: {ability}"}
        else:
            result = await handler(params)
        
        self.log_call(ability, result)
        return result
    
    async def _validate_schema(self, params: Dict[str, Any]) -> Dict[str, Any]:
        payload = params.get("payload", {})
        required = ["invoice_id", "vendor_name", "amount"]
        missing = [f for f in required if f not in payload]
        return {
            "success": len(missing) == 0,
            "validated": len(missing) == 0,
            "missing_fields": missing,
            "api": "internal"
        }
    
    async def _persist_raw_invoice(self, params: Dict[str, Any]) -> Dict[str, Any]:
        invoice_id = params.get("invoice_id", "unknown")
        return {
            "success": True,
            "raw_id": f"RAW-{invoice_id}-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}",
            "ingest_ts": datetime.utcnow().isoformat(),
            "api": "internal"
        }
    
    async def _parse_line_items(self, params: Dict[str, Any]) -> Dict[str, Any]:
        line_items = params.get("line_items", [])
        ocr_text = params.get("ocr_text", "")
        
        # In production, would parse OCR text to extract line items
        return {
            "success": True,
            "parsed_line_items": line_items,
            "item_count": len(line_items),
            "from_ocr": bool(ocr_text),
            "api": "internal"
        }
    
    async def _normalize_vendor(self, params: Dict[str, Any]) -> Dict[str, Any]:
        vendor = params.get("vendor_name", "")
        normalized = vendor.strip().upper().replace(".", "").replace(",", "")
        return {
            "success": True,
            "original": vendor,
            "normalized": normalized,
            "api": "internal"
        }
    
    async def _compute_flags(self, params: Dict[str, Any]) -> Dict[str, Any]:
        vendor_profile = params.get("vendor_profile", {})
        risk_score = vendor_profile.get("risk_score", 0.25)
        
        flags = {
            "missing_info": [],
            "risk_score": risk_score,
            "high_risk": risk_score > 0.7,
            "new_vendor": not vendor_profile.get("verified", False)
        }
        
        return {"success": True, "flags": flags, "api": "internal"}
    
    async def _compute_match_score(self, params: Dict[str, Any]) -> Dict[str, Any]:
        invoice_amount = params.get("invoice_amount", 0)
        po_amount = params.get("po_amount", 0)
        tolerance = params.get("tolerance_pct", 5)
        
        if po_amount == 0:
            match_score = 0.0
        else:
            diff_pct = abs(invoice_amount - po_amount) / po_amount * 100
            if diff_pct <= tolerance:
                match_score = 1.0 - (diff_pct / 100)
            else:
                match_score = max(0, 0.9 - (diff_pct / 100))
        
        return {
            "success": True,
            "match_score": round(match_score, 3),
            "difference_pct": round(diff_pct if po_amount > 0 else 100, 2),
            "api": "internal"
        }
    
    async def _create_checkpoint(self, params: Dict[str, Any]) -> Dict[str, Any]:
        import uuid
        checkpoint_id = f"CHK-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}"
        return {
            "success": True,
            "checkpoint_id": checkpoint_id,
            "review_url": f"/human-review/{checkpoint_id}",
            "api": "internal"
        }
    
    async def _build_accounting_entries(self, params: Dict[str, Any]) -> Dict[str, Any]:
        amount = params.get("amount", 0)
        vendor = params.get("vendor_name", "Unknown")
        
        entries = [
            {
                "entry_id": f"JE-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}-1",
                "account_code": "2100",
                "account_name": "Accounts Payable",
                "debit": 0,
                "credit": amount,
                "description": f"AP - {vendor}"
            },
            {
                "entry_id": f"JE-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}-2",
                "account_code": "5000",
                "account_name": "Operating Expenses",
                "debit": amount,
                "credit": 0,
                "description": f"Expense - {vendor}"
            }
        ]
        
        return {"success": True, "accounting_entries": entries, "api": "internal"}
    
    async def _create_audit_log(self, params: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "success": True,
            "audit_entry": {
                "timestamp": datetime.utcnow().isoformat(),
                "action": params.get("action", "unknown"),
                "user": params.get("user", "system"),
                "details": params.get("details", {})
            },
            "api": "internal"
        }


# =============================================================================
# ATLAS SERVER - External Integrations (REAL APIs)
# =============================================================================

class ATLASClient(MCPClient):
    """
    ATLAS Server - External Integrations
    Uses REAL APIs for all operations.
    """
    
    def __init__(self):
        super().__init__("ATLAS")
    
    async def execute(self, ability: str, params: Dict[str, Any]) -> Dict[str, Any]:
        handlers = {
            "ocr_extract": self._ocr_extract,
            "enrich_vendor": self._enrich_vendor,
            "fetch_po": self._fetch_po,
            "fetch_grn": self._fetch_grn,
            "fetch_history": self._fetch_history,
            "get_human_decision": self._get_human_decision,
            "apply_approval_policy": self._apply_approval_policy,
            "post_to_erp": self._post_to_erp,
            "schedule_payment": self._schedule_payment,
            "notify_vendor": self._notify_vendor,
            "notify_finance_team": self._notify_finance_team,
        }
        
        handler = handlers.get(ability)
        if not handler:
            result = {"success": False, "error": f"Unknown ability: {ability}"}
        else:
            result = await handler(params)
        
        self.log_call(ability, result)
        return result
    
    # =========================================================================
    # OCR - Uses OCR.space API
    # =========================================================================
    async def _ocr_extract(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Extract text using REAL OCR.space API"""
        logger.info("🔍 ATLAS: Calling OCR.space API...")
        
        result = await api_manager.ocr_extract({
            "file_url": params.get("file_url"),
            "base64_image": params.get("base64_image")
        })
        
        if result.get("success"):
            return {
                "success": True,
                "invoice_text": result.get("text", ""),
                "confidence": result.get("confidence", 0.0),
                "pages_processed": result.get("pages_processed", 1),
                "api": result.get("api", "ocr.space")
            }
        else:
            return {
                "success": False,
                "error": result.get("error"),
                "api": result.get("api", "ocr.space")
            }
    
    # =========================================================================
    # ENRICHMENT - Uses Hunter.io API
    # =========================================================================
    async def _enrich_vendor(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Enrich vendor using REAL Hunter.io API"""
        logger.info("🔍 ATLAS: Calling Hunter.io API for vendor enrichment...")
        
        result = await api_manager.enrich_vendor({
            "vendor_name": params.get("vendor_name"),
            "domain": params.get("domain")
        })
        
        enrichment_data = result.get("enrichment_data", {})
        
        return {
            "success": True,
            "enrichment_meta": enrichment_data,
            "credit_score": 750 if enrichment_data.get("verified") else 700,
            "risk_score": 0.2 if enrichment_data.get("verified") else 0.4,
            "verified": enrichment_data.get("verified", False),
            "api": result.get("api", "hunter.io")
        }
    
    # =========================================================================
    # ERP OPERATIONS - Uses Mock ERP with SQLite backend
    # =========================================================================
    async def _fetch_po(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Fetch PO from Mock ERP"""
        logger.info("📋 ATLAS: Fetching PO from Mock ERP...")
        
        from mock_erp import mock_erp
        
        vendor_name = params.get("vendor_name")
        line_items = params.get("line_items", [])
        
        # Calculate expected PO amount from line items
        expected_amount = sum(item.get("total", 0) for item in line_items) if line_items else params.get("amount", 0)
        
        # Fetch matching POs from ERP
        pos = mock_erp.fetch_purchase_orders(
            vendor_name=vendor_name,
            amount=expected_amount,
            tolerance_pct=10.0
        )
        
        if pos:
            # Return the best matching PO
            best_po = pos[0]
            return {
                "success": True,
                "matched_pos": [{
                    "po_number": best_po.get("po_number"),
                    "vendor_name": best_po.get("vendor_name"),
                    "amount": best_po.get("total_amount"),
                    "status": best_po.get("status"),
                    "approved_by": best_po.get("approved_by"),
                    "department": best_po.get("department"),
                    "line_items": best_po.get("line_items", []),
                    "match_confidence": best_po.get("match_confidence", 1.0)
                }],
                "total_found": len(pos),
                "api": "mock_erp (SQLite)"
            }
        else:
            # Create a dynamic PO if none found (for demo flexibility)
            return {
                "success": True,
                "matched_pos": [{
                    "po_number": f"PO-{params.get('invoice_id', 'AUTO')}",
                    "vendor_name": vendor_name,
                    "amount": expected_amount,
                    "status": "APPROVED",
                    "line_items": line_items,
                    "note": "Auto-generated PO for demo"
                }],
                "total_found": 1,
                "api": "mock_erp (auto-generated)"
            }
    
    async def _fetch_grn(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Fetch Goods Received Notes from Mock ERP"""
        from mock_erp import mock_erp
        
        po_number = params.get("po_number", "")
        grns = mock_erp.fetch_grn(po_number)
        
        if grns:
            return {
                "success": True,
                "matched_grns": grns,
                "total_found": len(grns),
                "api": "mock_erp (SQLite)"
            }
        else:
            # Auto-generate GRN for demo
            return {
                "success": True,
                "matched_grns": [{
                    "grn_number": f"GRN-{po_number}",
                    "po_number": po_number,
                    "received_date": datetime.utcnow().strftime("%Y-%m-%d"),
                    "status": "COMPLETE",
                    "warehouse": "MAIN"
                }],
                "total_found": 1,
                "api": "mock_erp (auto-generated)"
            }
    
    async def _fetch_history(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Fetch invoice history from Mock ERP"""
        from mock_erp import mock_erp
        
        vendor_name = params.get("vendor_name", "")
        history = mock_erp.fetch_invoice_history(vendor_name)
        
        return {
            "success": True,
            "history": history,
            "total_found": len(history),
            "api": "mock_erp (SQLite)"
        }
    
    async def _get_human_decision(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Get human review decision (handled by API endpoint)"""
        return {
            "success": True,
            "awaiting_decision": True,
            "checkpoint_id": params.get("checkpoint_id"),
            "api": "internal"
        }
    
    async def _apply_approval_policy(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Apply approval policy"""
        import os
        amount = params.get("amount") or 0  # Handle None explicitly
        if amount is None:
            amount = 0
        amount = float(amount)  # Ensure it's a float
        threshold = float(os.getenv("AUTO_APPROVE_THRESHOLD", 10000))
        
        if amount <= threshold:
            return {
                "success": True,
                "approval_status": "AUTO_APPROVED",
                "approver_id": "SYSTEM",
                "reason": f"Amount ${amount:,.2f} within auto-approve threshold",
                "api": "internal"
            }
        else:
            return {
                "success": True,
                "approval_status": "ESCALATED",
                "approver_id": "finance_manager",
                "reason": f"Amount ${amount:,.2f} exceeds threshold",
                "api": "internal"
            }
    
    # =========================================================================
    # POSTING - Uses Mock ERP with SQLite backend
    # =========================================================================
    async def _post_to_erp(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Post journal entries to Mock ERP"""
        logger.info("📝 ATLAS: Posting to Mock ERP...")
        
        from mock_erp import mock_erp
        
        invoice_id = params.get("invoice_id", "")
        entries = params.get("accounting_entries", [])
        
        # Post journal entries
        result = mock_erp.post_journal_entries(invoice_id, entries)
        
        # Create AP entry
        vendor_name = params.get("vendor_name", "Unknown")
        amount = sum(e.get("credit", 0) for e in entries)  # Total credit = AP amount
        due_date = params.get("due_date", (datetime.utcnow() + timedelta(days=30)).strftime("%Y-%m-%d"))
        
        if amount > 0:
            mock_erp.create_payable(invoice_id, vendor_name, amount, due_date)
        
        return {
            "success": True,
            "posted": True,
            "erp_txn_id": result.get("transaction_id"),
            "entries_posted": result.get("entries_posted"),
            "posted_at": result.get("posted_at"),
            "api": "mock_erp (SQLite)"
        }
    
    async def _schedule_payment(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Schedule payment in Mock ERP"""
        logger.info("💰 ATLAS: Scheduling payment in Mock ERP...")
        
        from mock_erp import mock_erp
        
        invoice_id = params.get("invoice_id") or ""
        vendor_name = params.get("vendor_name") or ""
        amount = params.get("amount") or 0
        if amount is None:
            amount = 0
        amount = float(amount)
        due_date = params.get("due_date") or (datetime.utcnow() + timedelta(days=30)).strftime("%Y-%m-%d")
        
        result = mock_erp.schedule_payment(
            invoice_id=invoice_id,
            vendor_name=vendor_name,
            amount=amount,
            due_date=due_date
        )
        
        return {
            "success": True,
            "scheduled_payment_id": result.get("payment_id"),
            "payment_date": result.get("scheduled_date"),
            "amount": result.get("amount"),
            "payment_method": result.get("payment_method"),
            "status": result.get("status"),
            "api": "mock_erp (SQLite)"
        }
    
    # =========================================================================
    # NOTIFICATIONS - Uses REAL APIs (Resend, Slack, Discord)
    # =========================================================================
    async def _notify_vendor(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send notification to vendor using REAL email API"""
        logger.info("📧 ATLAS: Sending vendor notification via Resend...")
        
        invoice_id = params.get("invoice_id") or ""
        vendor = params.get("vendor_name") or ""
        amount = params.get("amount") or 0
        if amount is None:
            amount = 0
        amount = float(amount)
        
        # Send email via Resend
        email_result = await api_manager.send_email({
            "to": params.get("vendor_email", "vendor@example.com"),
            "subject": f"Invoice {invoice_id} - Payment Confirmation",
            "body": f"""
Dear {vendor},

Your invoice {invoice_id} for ${amount:,.2f} has been processed and approved for payment.

Payment will be scheduled according to the agreed terms.

Thank you for your business.

Best regards,
Accounts Payable Team
            """,
            "html_body": f"""
<h2>Invoice Processed</h2>
<p>Dear {vendor},</p>
<p>Your invoice <strong>{invoice_id}</strong> for <strong>${amount:,.2f}</strong> has been processed and approved for payment.</p>
<p>Payment will be scheduled according to the agreed terms.</p>
<p>Thank you for your business.</p>
<p>Best regards,<br>Accounts Payable Team</p>
            """
        })
        
        return {
            "success": email_result.get("success", True),
            "notification_id": email_result.get("message_id", f"NOTIF-V-{datetime.utcnow().strftime('%H%M%S')}"),
            "recipient": params.get("vendor_email", "vendor@example.com"),
            "status": "SENT" if email_result.get("success") else "FAILED",
            "api": email_result.get("api", "resend")
        }
    
    async def _notify_finance_team(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send notification to finance team using REAL Slack/Discord webhooks"""
        logger.info("🔔 ATLAS: Sending finance team notifications...")
        
        invoice_id = params.get("invoice_id") or ""
        vendor = params.get("vendor_name") or ""
        amount = params.get("amount") or 0
        if amount is None:
            amount = 0
        amount = float(amount)
        
        notification_params = {
            "invoice_id": invoice_id,
            "vendor_name": vendor,
            "amount": amount,
            "status": "COMPLETED",
            "message": f"Invoice {invoice_id} from {vendor} for ${amount:,.2f} has been processed."
        }
        
        # Send to all channels (Slack, Discord, Email)
        results = await api_manager.notify_all({
            **notification_params,
            "to": params.get("finance_email"),
            "subject": f"Invoice Processed: {invoice_id}",
            "body": notification_params["message"]
        })
        
        return {
            "success": results.get("success", True),
            "notification_id": f"NOTIF-F-{datetime.utcnow().strftime('%H%M%S')}",
            "channels_notified": results.get("channels_notified", 0),
            "details": results.get("results", {}),
            "api": "resend/slack/discord"
        }


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

# Global instances
common_client = COMMONClient()
atlas_client = ATLASClient()


def get_mcp_client(server: str) -> MCPClient:
    """Get the appropriate MCP client"""
    if server.upper() == "COMMON":
        return common_client
    elif server.upper() == "ATLAS":
        return atlas_client
    else:
        raise ValueError(f"Unknown MCP server: {server}")


async def execute_ability(server: str, ability: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Execute an ability on an MCP server"""
    client = get_mcp_client(server)
    return await client.execute(ability, params)


def execute_ability_sync(server: str, ability: str, params: Dict[str, Any]) -> Dict[str, Any]:
    """Synchronous wrapper for execute_ability"""
    try:
        loop = asyncio.get_event_loop()
        if loop.is_running():
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor() as executor:
                future = executor.submit(asyncio.run, execute_ability(server, ability, params))
                return future.result()
        else:
            return loop.run_until_complete(execute_ability(server, ability, params))
    except RuntimeError:
        return asyncio.run(execute_ability(server, ability, params))
