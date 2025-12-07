"""
LangGraph Invoice Processing Workflow - Invoice Processing Assessment
Uses DynamicWorkflowBuilder to construct workflow from workflow.json configuration.

This module provides:
- Configuration-driven workflow execution
- HITL checkpoint/resume functionality
- MCP client integration
- Email notifications for workflow events
"""

import json
import logging
from typing import Dict, Any, Optional
from datetime import datetime

from langgraph.graph import StateGraph, END

# Try to import SQLite checkpointer, fall back to memory if not available
try:
    from langgraph.checkpoint.sqlite import SqliteSaver
    SQLITE_CHECKPOINTER_AVAILABLE = True
except ImportError:
    try:
        from langgraph.checkpoint.memory import MemorySaver
        SQLITE_CHECKPOINTER_AVAILABLE = False
    except ImportError:
        SQLITE_CHECKPOINTER_AVAILABLE = False

from state import InvoiceState, create_initial_state
from workflow_builder import (
    DynamicWorkflowBuilder, 
    WorkflowConfig, 
    build_workflow_from_config,
    load_workflow_config
)
from process_parser import ProcessParser, load_and_parse_workflow
import database as db
from bigtool import get_tool_selections

logger = logging.getLogger(__name__)

# Database path for checkpointing
CHECKPOINT_DB = "checkpoints.db"


class InvoiceWorkflowRunner:
    """
    Runner class for the invoice processing workflow.
    
    Now uses DynamicWorkflowBuilder to construct the graph from workflow.json,
    making the system truly configuration-driven.
    """
    
    def __init__(self, config_path: str = "workflow.json", use_checkpointing: bool = False):
        """
        Initialize the workflow runner.
        
        Args:
            config_path: Path to workflow.json configuration
            use_checkpointing: Whether to use LangGraph native checkpointing
        """
        self.config_path = config_path
        self.use_checkpointing = use_checkpointing
        self.builder: Optional[DynamicWorkflowBuilder] = None
        self.config: Optional[WorkflowConfig] = None
        self.graph = None
        
        self._initialize()
    
    def _initialize(self):
        """Initialize the workflow from configuration"""
        try:
            # Create the builder (loads and parses workflow.json)
            self.builder = DynamicWorkflowBuilder(self.config_path)
            self.config = self.builder.config
            
            # Build the graph from configuration
            self.graph = self.builder.build()
            
            logger.info(f"✅ Workflow initialized: {self.config.name} v{self.config.version}")
            logger.info(f"   Stages: {len(self.config.stages)}")
            logger.info(f"   Match Threshold: {self.config.match_threshold}")
            logger.info(f"   Tolerance: {self.config.two_way_tolerance_pct}%")
            
            # Validate configuration
            issues = self.builder.validate_config()
            if issues:
                logger.warning(f"⚠️ Configuration issues: {issues}")
            
        except FileNotFoundError:
            logger.error(f"❌ Configuration file not found: {self.config_path}")
            logger.info("🔄 Falling back to hardcoded workflow...")
            self._build_fallback_graph()
        except Exception as e:
            logger.error(f"❌ Failed to initialize workflow: {e}")
            logger.info("🔄 Falling back to hardcoded workflow...")
            self._build_fallback_graph()
    
    def _build_fallback_graph(self):
        """Build the hardcoded workflow as fallback"""
        from nodes import (
            intake_node,
            understand_node,
            prepare_node,
            retrieve_node,
            match_two_way_node,
            checkpoint_hitl_node,
            hitl_decision_node,
            reconcile_node,
            approve_node,
            posting_node,
            notify_node,
            complete_node,
            route_after_match,
            route_after_hitl_decision
        )
        
        workflow = StateGraph(InvoiceState)
        
        # Add all nodes
        workflow.add_node("intake", intake_node)
        workflow.add_node("understand", understand_node)
        workflow.add_node("prepare", prepare_node)
        workflow.add_node("retrieve", retrieve_node)
        workflow.add_node("match_two_way", match_two_way_node)
        workflow.add_node("checkpoint_hitl", checkpoint_hitl_node)
        workflow.add_node("hitl_decision", hitl_decision_node)
        workflow.add_node("reconcile", reconcile_node)
        workflow.add_node("approve", approve_node)
        workflow.add_node("posting", posting_node)
        workflow.add_node("notify", notify_node)
        workflow.add_node("complete", complete_node)
        
        # Set entry point
        workflow.set_entry_point("intake")
        
        # Add linear edges
        workflow.add_edge("intake", "understand")
        workflow.add_edge("understand", "prepare")
        workflow.add_edge("prepare", "retrieve")
        workflow.add_edge("retrieve", "match_two_way")
        
        # Conditional routing after match
        workflow.add_conditional_edges(
            "match_two_way",
            route_after_match,
            {
                "reconcile": "reconcile",
                "checkpoint_hitl": "checkpoint_hitl"
            }
        )
        
        # HITL flow
        workflow.add_edge("checkpoint_hitl", "hitl_decision")
        workflow.add_conditional_edges(
            "hitl_decision",
            route_after_hitl_decision,
            {
                "reconcile": "reconcile",
                "complete": "complete"
            }
        )
        
        # Happy path continuation
        workflow.add_edge("reconcile", "approve")
        workflow.add_edge("approve", "posting")
        workflow.add_edge("posting", "notify")
        workflow.add_edge("notify", "complete")
        workflow.add_edge("complete", END)
        
        self.graph = workflow.compile()
        logger.info("✅ Fallback workflow built successfully")
    
    async def process_invoice(self, invoice_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Process an invoice through the workflow.
        
        Args:
            invoice_data: Invoice payload
            
        Returns:
            Final workflow state
        """
        # Create initial state
        initial_state = create_initial_state(invoice_data)
        
        logger.info(f"🚀 Starting workflow for invoice: {invoice_data.get('invoice_id')}")
        logger.info(f"   Using config: {self.config.name if self.config else 'fallback'}")
        
        try:
            # Run the workflow
            final_state = await self._run_workflow(initial_state)
            
            logger.info(f"✅ Workflow completed. Status: {final_state.get('status')}")
            
            return final_state
            
        except Exception as e:
            logger.error(f"❌ Workflow failed: {str(e)}")
            return {
                **initial_state,
                "status": "FAILED",
                "error": str(e)
            }
    
    def run(self, invoice_data: Dict[str, Any]) -> Dict[str, Any]:
        """
        Synchronous wrapper for process_invoice.
        
        Args:
            invoice_data: Invoice payload
            
        Returns:
            Final workflow state
        """
        import asyncio
        
        # Check if we're already in an async context
        try:
            loop = asyncio.get_running_loop()
            # We're in an async context, create a new task
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor() as pool:
                future = pool.submit(asyncio.run, self.process_invoice(invoice_data))
                return future.result()
        except RuntimeError:
            # No running loop, safe to use asyncio.run
            return asyncio.run(self.process_invoice(invoice_data))
    
    async def _run_workflow(self, initial_state: Dict[str, Any]) -> Dict[str, Any]:
        """Execute the workflow graph"""
        result = None
        
        # Use async iteration if available
        try:
            async for state in self.graph.astream(initial_state):
                result = state
                
                # Log progress
                for node_name, node_output in state.items():
                    if isinstance(node_output, dict):
                        current_stage = node_output.get("current_stage", "")
                        status = node_output.get("status", "")
                        
                        if current_stage:
                            logger.info(f"   📍 Stage: {current_stage}")
                        
                        # Check for HITL pause
                        if status == "PAUSED":
                            logger.info(f"   ⏸️ Workflow paused for human review")
                            return node_output
        except Exception as e:
            # Fall back to sync invocation
            logger.warning(f"Async stream failed, using sync invoke: {e}")
            result = self.graph.invoke(initial_state)
        
        # Get final state from result
        if result:
            # Handle nested state from stream
            if isinstance(result, dict):
                for key, value in result.items():
                    if isinstance(value, dict) and "status" in value:
                        return value
                return result
        
        return initial_state
    
    async def resume_workflow(
        self, 
        checkpoint_id: str, 
        decision: str, 
        reviewer_id: str,
        notes: str = ""
    ) -> Dict[str, Any]:
        """
        Resume a paused workflow after human decision.
        
        Args:
            checkpoint_id: The checkpoint to resume from
            decision: Human decision (ACCEPT or REJECT)
            reviewer_id: ID of the reviewer
            notes: Optional reviewer notes
            
        Returns:
            Final workflow state
        """
        # Load checkpoint state
        checkpoint = db.get_checkpoint(checkpoint_id)
        if not checkpoint:
            raise ValueError(f"Checkpoint not found: {checkpoint_id}")
        
        # Get stored state - note: get_checkpoint returns "state" not "state_blob"
        stored_state = checkpoint.get("state", {})
        
        # If state is still a string, parse it
        if isinstance(stored_state, str):
            import json
            stored_state = json.loads(stored_state)
        
        # Inject human decision
        stored_state["human_decision"] = decision
        stored_state["reviewer_id"] = reviewer_id
        stored_state["reviewer_notes"] = notes
        stored_state["current_stage"] = "HITL_DECISION"
        stored_state["status"] = "RESUMED"
        
        # Get payload from stored state
        payload = stored_state.get("invoice_payload", {})
        
        # Fallback: if invoice_payload is empty, try to reconstruct from checkpoint
        if not payload or not payload.get("amount"):
            payload = {
                "invoice_id": checkpoint.get("invoice_id"),
                "vendor_name": checkpoint.get("vendor_name"),
                "amount": checkpoint.get("amount", 0)
            }
            stored_state["invoice_payload"] = payload
        
        logger.info(f"")
        logger.info(f"{'='*60}")
        logger.info(f"🔄 RESUMING WORKFLOW AFTER HUMAN REVIEW")
        logger.info(f"{'='*60}")
        logger.info(f"   📄 Invoice: {payload.get('invoice_id')}")
        logger.info(f"   💰 Amount: ${payload.get('amount', 0):,.2f}")
        logger.info(f"   👤 Reviewer: {reviewer_id}")
        logger.info(f"   📋 Decision: {decision}")
        logger.info(f"   🎫 Checkpoint: {checkpoint_id}")
        logger.info(f"{'='*60}")
        
        # Continue from HITL_DECISION
        try:
            # Run remaining workflow stages
            if decision == "ACCEPT":
                # Run reconcile -> approve -> posting -> notify -> complete
                from nodes import (
                    reconcile_node, approve_node, posting_node, 
                    notify_node, complete_node
                )
                
                state = stored_state
                
                # These are sync functions (they use run_async internally)
                for node_name, node_func in [
                    ("RECONCILE", reconcile_node),
                    ("APPROVE", approve_node),
                    ("POSTING", posting_node),
                    ("NOTIFY", notify_node),
                    ("COMPLETE", complete_node)
                ]:
                    logger.info(f"   📍 Running stage: {node_name}")
                    # Don't await - these return dicts directly
                    result = node_func(state)
                    # Merge result into state
                    state = {**state, **result}
                
                # Send completion email
                await self._send_completion_email(state, decision, reviewer_id)
                
                return state
            else:
                # Rejected - run complete only
                from nodes import complete_node
                
                stored_state["status"] = "MANUAL_HANDOFF"
                stored_state["workflow_status"] = "REJECTED"
                
                # Don't await - it returns a dict directly
                state = complete_node(stored_state)
                state = {**stored_state, **state}
                
                # Send rejection email
                await self._send_completion_email(state, decision, reviewer_id)
                
                return state
                
        except Exception as e:
            logger.error(f"❌ Resume failed: {str(e)}")
            import traceback
            traceback.print_exc()
            return {
                **stored_state,
                "status": "FAILED",
                "error": str(e)
            }
    
    async def _send_completion_email(self, state: Dict[str, Any], decision: str, reviewer_id: str):
        """Send email notification after workflow completion"""
        try:
            from real_apis import RealAPIManager
            api = RealAPIManager()
            
            payload = state.get("invoice_payload", {})
            invoice_id = payload.get("invoice_id", "Unknown")
            vendor_name = payload.get("vendor_name", "Unknown")
            amount = payload.get("amount", 0)
            
            if decision == "ACCEPT":
                subject = f"✅ Invoice {invoice_id} - APPROVED & Processed"
                status_color = "#10b981"
                status_text = "APPROVED"
                status_icon = "✅"
                extra_info = f"""
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>ERP Transaction:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{state.get('erp_txn_id', 'N/A')}</td>
                </tr>
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Payment ID:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{state.get('scheduled_payment_id', 'N/A')}</td>
                </tr>
                """
            else:
                subject = f"❌ Invoice {invoice_id} - REJECTED"
                status_color = "#ef4444"
                status_text = "REJECTED"
                status_icon = "❌"
                extra_info = f"""
                <tr>
                    <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Rejection Notes:</strong></td>
                    <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{state.get('reviewer_notes', 'No notes provided')}</td>
                </tr>
                """
            
            html_body = f"""
            <html>
            <body style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto;">
                <div style="background: linear-gradient(135deg, {status_color}, #0d9488); padding: 20px; border-radius: 10px;">
                    <h1 style="color: white; margin: 0;">{status_icon} Invoice Review Complete</h1>
                </div>
                <div style="padding: 20px; background: #f8fafc; border-radius: 0 0 10px 10px;">
                    <div style="background: {status_color}; color: white; padding: 10px 20px; border-radius: 5px; display: inline-block; margin-bottom: 20px;">
                        <strong>{status_text}</strong>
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
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0; font-weight: bold;">${amount:,.2f}</td>
                        </tr>
                        <tr>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Reviewed By:</strong></td>
                            <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{reviewer_id}</td>
                        </tr>
                        {extra_info}
                    </table>
                    
                    <p style="color: #64748b; font-size: 12px;">
                        This is an automated notification from the Invoice Processing System.
                    </p>
                </div>
            </body>
            </html>
            """
            
            result = await api.send_email({
                "subject": subject,
                "html_body": html_body
            })
            
            if result.get("success"):
                logger.info(f"   📧 Completion email sent! ID: {result.get('message_id')}")
            else:
                logger.warning(f"   ⚠️ Failed to send completion email: {result.get('error')}")
                
        except Exception as e:
            logger.warning(f"   ⚠️ Could not send completion email: {e}")
    
    def resume(
        self,
        checkpoint_id: str,
        decision: str,
        reviewer_id: str,
        notes: str = ""
    ) -> Dict[str, Any]:
        """
        Synchronous wrapper for resume_workflow.
        
        Args:
            checkpoint_id: The checkpoint to resume from
            decision: Human decision (ACCEPT or REJECT)
            reviewer_id: ID of the reviewer
            notes: Optional reviewer notes
            
        Returns:
            Final workflow state
        """
        import asyncio
        
        # Check if we're already in an async context
        try:
            loop = asyncio.get_running_loop()
            # We're in an async context, create a new task
            import concurrent.futures
            with concurrent.futures.ThreadPoolExecutor() as pool:
                future = pool.submit(
                    asyncio.run, 
                    self.resume_workflow(checkpoint_id, decision, reviewer_id, notes)
                )
                return future.result()
        except RuntimeError:
            # No running loop, safe to use asyncio.run
            return asyncio.run(self.resume_workflow(checkpoint_id, decision, reviewer_id, notes))
    
    def get_workflow_visualization(self) -> str:
        """Get ASCII visualization of the workflow"""
        if self.builder:
            return self.builder.get_workflow_visualization()
        else:
            return self._get_fallback_visualization()
    
    def _get_fallback_visualization(self) -> str:
        """Return hardcoded visualization for fallback mode"""
        return """
╔═══════════════════════════════════════════════════════════════════════════════╗
║              INVOICE PROCESSING WORKFLOW (Fallback Mode)                       ║
╠═══════════════════════════════════════════════════════════════════════════════╣
║                                                                               ║
║   [INTAKE] → [UNDERSTAND] → [PREPARE] → [RETRIEVE] → [MATCH_TWO_WAY]         ║
║                                                              │                ║
║                                                    ┌─────────┴─────────┐      ║
║                                                    │                   │      ║
║                                               [MATCHED]           [FAILED]    ║
║                                                    │                   │      ║
║                                                    ▼                   ▼      ║
║                                              [RECONCILE]     [CHECKPOINT_HITL]║
║                                                    │                   │      ║
║                                                    │                   ▼      ║
║                                                    │          [HITL_DECISION] ║
║                                                    │                   │      ║
║                                                    │         ┌─────────┴────┐ ║
║                                                    │         │              │ ║
║                                                    │    [ACCEPT]       [REJECT]║
║                                                    │         │              │ ║
║                                                    ◄─────────┘              ▼ ║
║                                                    │                  [COMPLETE]║
║                                                    ▼                        │ ║
║   [APPROVE] → [POSTING] → [NOTIFY] → [COMPLETE] → [END]  ◄─────────────────┘ ║
║                                                                               ║
╚═══════════════════════════════════════════════════════════════════════════════╝
        """
    
    def get_config_summary(self) -> Dict[str, Any]:
        """Get summary of current configuration"""
        if self.config:
            return {
                "name": self.config.name,
                "version": self.config.version,
                "description": self.config.description,
                "stages": self.config.stage_ids,
                "match_threshold": self.config.match_threshold,
                "tolerance_pct": self.config.two_way_tolerance_pct,
                "bigtool_pools": self.config.bigtool_pools,
                "config_source": self.config_path
            }
        else:
            return {
                "name": "InvoiceProcessing_v1",
                "version": "1.0",
                "description": "Fallback hardcoded workflow",
                "stages": [
                    "INTAKE", "UNDERSTAND", "PREPARE", "RETRIEVE",
                    "MATCH_TWO_WAY", "CHECKPOINT_HITL", "HITL_DECISION",
                    "RECONCILE", "APPROVE", "POSTING", "NOTIFY", "COMPLETE"
                ],
                "match_threshold": 0.90,
                "tolerance_pct": 5,
                "config_source": "fallback"
            }


# =============================================================================
# Convenience Functions (for backward compatibility)
# =============================================================================

def build_invoice_graph() -> StateGraph:
    """
    Build the LangGraph workflow for invoice processing.
    
    DEPRECATED: Use InvoiceWorkflowRunner instead.
    This function is kept for backward compatibility.
    """
    logger.warning("build_invoice_graph() is deprecated. Use InvoiceWorkflowRunner instead.")
    return build_workflow_from_config("workflow.json")


# Create global workflow runner instance
workflow_runner = InvoiceWorkflowRunner(use_checkpointing=False)
