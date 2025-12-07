"""
Invoice Processing API
FastAPI application exposing the LangGraph workflow and human review endpoints.
Features real-time stage progress streaming via Server-Sent Events (SSE).
"""

import logging
import json
import os
import asyncio
from typing import Dict, Any, List, Optional
from datetime import datetime
from contextlib import asynccontextmanager
from collections import deque
import threading

from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import HTMLResponse, FileResponse, StreamingResponse
from pydantic import BaseModel

from graph import InvoiceWorkflowRunner, load_workflow_config
from state import InvoiceState
import database as db
from bigtool import get_tool_selections, bigtool
from event_stream import event_stream

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


# =============================================================================
# UNIFIED ACTIVITY LOG SYSTEM
# =============================================================================

# Thread-safe activity log with max 500 entries
_activity_log = deque(maxlen=500)
_log_lock = threading.Lock()

def add_activity_log(
    message: str,
    log_type: str = "info",  # info, stage, tool, success, error, warning
    source: str = "system",  # manual, email, api, system
    invoice_id: str = None,
    metadata: Dict[str, Any] = None
):
    """
    Add an entry to the unified activity log.
    This can be called from anywhere in the codebase.
    """
    entry = {
        "timestamp": datetime.utcnow().isoformat(),
        "message": message,
        "type": log_type,
        "source": source,
        "invoice_id": invoice_id,
        "metadata": metadata or {}
    }
    
    with _log_lock:
        _activity_log.append(entry)
    
    # Also log to standard logger
    log_prefix = f"[{source.upper()}] "
    if invoice_id:
        log_prefix += f"[{invoice_id}] "
    
    if log_type == "error":
        logger.error(f"{log_prefix}{message}")
    elif log_type == "warning":
        logger.warning(f"{log_prefix}{message}")
    else:
        logger.info(f"{log_prefix}{message}")

def get_activity_logs(limit: int = 100, source: str = None, invoice_id: str = None) -> List[Dict]:
    """Get recent activity logs with optional filtering."""
    with _log_lock:
        logs = list(_activity_log)
    
    # Filter by source if specified
    if source:
        logs = [l for l in logs if l.get("source") == source]
    
    # Filter by invoice_id if specified
    if invoice_id:
        logs = [l for l in logs if l.get("invoice_id") == invoice_id]
    
    # Return most recent entries
    return logs[-limit:][::-1]  # Reverse to show newest first

def clear_activity_logs():
    """Clear all activity logs."""
    with _log_lock:
        _activity_log.clear()


# =============================================================================
# Pydantic Models
# =============================================================================

class LineItem(BaseModel):
    desc: str
    qty: float
    unit_price: float
    total: float


class InvoicePayload(BaseModel):
    invoice_id: str
    vendor_name: str
    vendor_tax_id: str = ""
    invoice_date: str
    due_date: str
    amount: float
    currency: str = "USD"
    line_items: List[LineItem] = []
    attachments: List[str] = []


class HumanDecisionRequest(BaseModel):
    checkpoint_id: str
    decision: str  # ACCEPT or REJECT
    notes: str = ""
    reviewer_id: str


class WorkflowResponse(BaseModel):
    success: bool
    message: str
    data: Dict[str, Any] = {}


# =============================================================================
# Application Setup
# =============================================================================

# Global workflow runner
workflow_runner: Optional[InvoiceWorkflowRunner] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Application lifespan - startup and shutdown"""
    global workflow_runner
    
    # Startup
    logger.info("🚀 Starting Invoice Processing API...")
    
    # Initialize database
    db.init_database()
    
    # Initialize workflow runner
    workflow_runner = InvoiceWorkflowRunner(use_checkpointing=False)
    
    logger.info("✅ Application started successfully")
    
    yield
    
    # Shutdown
    logger.info("👋 Shutting down Invoice Processing API...")


app = FastAPI(
    title="Invoice Processing API",
    description="LangGraph-based invoice processing workflow with HITL support",
    version="1.0.0",
    lifespan=lifespan
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# =============================================================================
# API Endpoints
# =============================================================================

@app.get("/", response_class=HTMLResponse)
async def root():
    """Serve the main UI page"""
    html_content = """
    <!DOCTYPE html>
    <html>
    <head>
        <title>Invoice Processing - LangGraph Agent</title>
        <style>
            * { box-sizing: border-box; margin: 0; padding: 0; }
            
            :root {
                --primary: #0d9488;
                --primary-dark: #0f766e;
                --primary-light: #14b8a6;
                --secondary: #0ea5e9;
                --accent: #f59e0b;
                --success: #10b981;
                --danger: #ef4444;
                --warning: #f59e0b;
                --bg-dark: #0f172a;
                --bg-card: #1e293b;
                --bg-input: #334155;
                --text-primary: #f1f5f9;
                --text-secondary: #94a3b8;
                --border: #475569;
            }
            
            body { 
                font-family: 'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; 
                background: var(--bg-dark); 
                color: var(--text-primary); 
                min-height: 100vh;
            }
            
            .container { max-width: 1400px; margin: 0 auto; padding: 20px; }
            
            /* Header */
            header { 
                background: linear-gradient(135deg, var(--primary-dark) 0%, var(--secondary) 100%); 
                padding: 25px 30px; 
                border-radius: 16px; 
                margin-bottom: 25px;
                display: flex;
                justify-content: space-between;
                align-items: center;
            }
            header h1 { font-size: 1.8em; font-weight: 700; display: flex; align-items: center; gap: 12px; }
            header .subtitle { opacity: 0.9; font-size: 0.95em; margin-top: 5px; }
            header .status-indicator { 
                display: flex; 
                align-items: center; 
                gap: 8px; 
                background: rgba(255,255,255,0.15); 
                padding: 8px 16px; 
                border-radius: 30px;
                font-size: 0.9em;
            }
            header .status-dot { 
                width: 10px; 
                height: 10px; 
                background: var(--success); 
                border-radius: 50%; 
                animation: pulse 2s infinite;
            }
            @keyframes pulse {
                0%, 100% { opacity: 1; }
                50% { opacity: 0.5; }
            }
            
            /* Tabs */
            .tabs-container {
                background: var(--bg-card);
                border-radius: 12px;
                padding: 6px;
                margin-bottom: 25px;
                display: inline-flex;
                gap: 4px;
            }
            .tab {
                padding: 12px 24px;
                background: transparent;
                border: none;
                border-radius: 8px;
                color: var(--text-secondary);
                cursor: pointer;
                font-size: 0.95em;
                font-weight: 500;
                transition: all 0.2s;
                display: flex;
                align-items: center;
                gap: 8px;
            }
            .tab:hover { color: var(--text-primary); background: var(--bg-input); }
            .tab.active { 
                background: var(--primary); 
                color: white;
                box-shadow: 0 2px 8px rgba(13, 148, 136, 0.3);
            }
            .tab .badge {
                background: var(--danger);
                color: white;
                padding: 2px 8px;
                border-radius: 10px;
                font-size: 0.75em;
                font-weight: 600;
            }
            
            /* Tab Content */
            .tab-content { display: none; }
            .tab-content.active { display: block; }
            
            /* Cards */
            .card { 
                background: var(--bg-card); 
                border-radius: 16px; 
                padding: 25px; 
                border: 1px solid var(--border);
            }
            .card h2 { 
                color: var(--primary-light); 
                margin-bottom: 20px; 
                font-size: 1.2em;
                font-weight: 600;
                display: flex; 
                align-items: center; 
                gap: 10px; 
            }
            
            /* Grid Layout */
            .grid { display: grid; grid-template-columns: 1fr 1fr; gap: 25px; }
            .grid-3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 20px; }
            
            /* Forms */
            .form-group { margin-bottom: 18px; }
            .form-group label { 
                display: block; 
                margin-bottom: 6px; 
                color: var(--text-secondary); 
                font-size: 0.9em;
                font-weight: 500;
            }
            .form-group input, .form-group textarea, .form-group select { 
                width: 100%; 
                padding: 12px 14px; 
                border: 1px solid var(--border); 
                border-radius: 10px; 
                background: var(--bg-input); 
                color: var(--text-primary);
                font-size: 0.95em;
                transition: border-color 0.2s, box-shadow 0.2s;
            }
            .form-group input:focus, .form-group textarea:focus, .form-group select:focus { 
                outline: none; 
                border-color: var(--primary); 
                box-shadow: 0 0 0 3px rgba(13, 148, 136, 0.2);
            }
            .form-row { display: grid; grid-template-columns: 1fr 1fr; gap: 15px; }
            
            /* Buttons */
            button { 
                background: linear-gradient(135deg, var(--primary) 0%, var(--primary-dark) 100%); 
                color: white; 
                padding: 12px 24px; 
                border: none; 
                border-radius: 10px; 
                cursor: pointer; 
                font-size: 0.95em;
                font-weight: 500;
                transition: transform 0.2s, box-shadow 0.2s; 
                display: inline-flex;
                align-items: center;
                gap: 8px;
            }
            button:hover { transform: translateY(-2px); box-shadow: 0 4px 12px rgba(13, 148, 136, 0.3); }
            button:disabled { opacity: 0.5; cursor: not-allowed; transform: none; }
            button:active { transform: translateY(0); }
            
            .btn-secondary { background: var(--bg-input); border: 1px solid var(--border); }
            .btn-secondary:hover { background: var(--border); box-shadow: none; }
            .btn-success { background: linear-gradient(135deg, var(--success) 0%, #059669 100%); }
            .btn-danger { background: linear-gradient(135deg, var(--danger) 0%, #dc2626 100%); }
            .btn-sm { padding: 8px 16px; font-size: 0.85em; }
            
            /* Log */
            .log { 
                background: var(--bg-dark); 
                border-radius: 10px; 
                padding: 15px; 
                max-height: 450px; 
                overflow-y: auto; 
                font-family: 'JetBrains Mono', 'Fira Code', monospace; 
                font-size: 0.85em; 
                border: 1px solid var(--border);
            }
            .log-entry { 
                padding: 8px 12px; 
                border-radius: 6px;
                margin-bottom: 6px;
                display: flex;
                align-items: flex-start;
                gap: 10px;
            }
            .log-entry .time { color: var(--text-secondary); font-size: 0.85em; min-width: 70px; }
            .log-entry .source { 
                color: var(--primary); 
                font-size: 0.75em; 
                font-weight: 600; 
                background: rgba(13, 148, 136, 0.2); 
                padding: 2px 6px; 
                border-radius: 4px; 
                margin-right: 8px;
            }
            .log-entry.stage { background: rgba(13, 148, 136, 0.1); border-left: 3px solid var(--primary); }
            .log-entry.tool { background: rgba(16, 185, 129, 0.1); border-left: 3px solid var(--success); }
            .log-entry.success { background: rgba(16, 185, 129, 0.1); border-left: 3px solid var(--success); }
            .log-entry.error { background: rgba(239, 68, 68, 0.1); border-left: 3px solid var(--danger); }
            .log-entry.warning { background: rgba(245, 158, 11, 0.1); border-left: 3px solid #f59e0b; }
            .log-entry.info { background: rgba(14, 165, 233, 0.1); border-left: 3px solid var(--secondary); }
            
            /* Review Items */
            .review-item { 
                background: var(--bg-dark); 
                border: 1px solid var(--border); 
                border-radius: 12px; 
                padding: 20px; 
                margin-bottom: 15px;
                transition: border-color 0.2s;
            }
            .review-item:hover { border-color: var(--primary); }
            .review-item-header { display: flex; justify-content: space-between; align-items: flex-start; margin-bottom: 15px; }
            .review-item h3 { color: var(--text-primary); font-size: 1.1em; display: flex; align-items: center; gap: 8px; }
            .review-item .amount { 
                font-size: 1.4em; 
                font-weight: 700;
                color: var(--success);
                background: rgba(16, 185, 129, 0.1);
                padding: 5px 12px;
                border-radius: 8px;
            }
            .review-item .meta { color: var(--text-secondary); font-size: 0.9em; margin: 5px 0; }
            .review-item .reason { 
                background: rgba(245, 158, 11, 0.1); 
                border-left: 3px solid var(--warning);
                padding: 10px 15px;
                border-radius: 6px;
                margin: 15px 0;
                font-size: 0.9em;
            }
            .review-actions { display: flex; gap: 10px; align-items: center; margin-top: 15px; }
            .review-actions input { flex: 1; }
            
            /* Empty State */
            .empty-state {
                text-align: center;
                padding: 40px;
                color: var(--text-secondary);
            }
            .empty-state .icon { font-size: 3em; margin-bottom: 15px; opacity: 0.5; }
            .empty-state p { font-size: 1em; }
            
            /* Tool Selection */
            .tool-grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(280px, 1fr)); gap: 15px; }
            .tool-card {
                background: var(--bg-dark);
                border: 1px solid var(--border);
                border-radius: 10px;
                padding: 15px;
            }
            .tool-card .capability { 
                color: var(--secondary); 
                font-weight: 600; 
                font-size: 0.85em;
                text-transform: uppercase;
                letter-spacing: 0.5px;
            }
            .tool-card .selected { font-size: 1.1em; margin: 8px 0; color: var(--text-primary); }
            .tool-card .reason { color: var(--text-secondary); font-size: 0.85em; }
            
            /* Status Badges */
            .status-badge { 
                display: inline-flex; 
                align-items: center;
                gap: 6px;
                padding: 5px 12px; 
                border-radius: 20px; 
                font-size: 0.8em;
                font-weight: 600;
            }
            .status-running { background: rgba(14, 165, 233, 0.2); color: var(--secondary); }
            .status-paused { background: rgba(245, 158, 11, 0.2); color: var(--warning); }
            .status-completed { background: rgba(16, 185, 129, 0.2); color: var(--success); }
            .status-failed { background: rgba(239, 68, 68, 0.2); color: var(--danger); }
            
            /* Status dot animation */
            .status-dot {
                width: 8px;
                height: 8px;
                border-radius: 50%;
                background: currentColor;
                animation: pulse-dot 1.5s infinite;
            }
            @keyframes pulse-dot {
                0%, 100% { opacity: 1; transform: scale(1); }
                50% { opacity: 0.5; transform: scale(0.8); }
            }
            
            /* Log entry animation */
            .log-entry {
                animation: slideIn 0.3s ease-out;
            }
            @keyframes slideIn {
                from { opacity: 0; transform: translateX(-10px); }
                to { opacity: 1; transform: translateX(0); }
            }
            
            /* Stats */
            .stats-row { display: grid; grid-template-columns: repeat(4, 1fr); gap: 15px; margin-bottom: 25px; }
            .stat-card {
                background: var(--bg-card);
                border-radius: 12px;
                padding: 20px;
                border: 1px solid var(--border);
            }
            .stat-card .label { color: var(--text-secondary); font-size: 0.85em; margin-bottom: 5px; }
            .stat-card .value { font-size: 1.8em; font-weight: 700; color: var(--text-primary); }
            .stat-card.primary .value { color: var(--primary-light); }
            .stat-card.success .value { color: var(--success); }
            .stat-card.warning .value { color: var(--warning); }
            
            /* Workflow Viz */
            #workflow-viz { 
                font-family: 'JetBrains Mono', monospace; 
                font-size: 0.65em; 
                line-height: 1.4;
                background: var(--bg-dark);
                padding: 20px;
                border-radius: 10px;
                overflow-x: auto;
                border: 1px solid var(--border);
            }
            
            /* Config Display */
            .config-item {
                display: flex;
                justify-content: space-between;
                padding: 12px 0;
                border-bottom: 1px solid var(--border);
            }
            .config-item:last-child { border-bottom: none; }
            .config-item .key { color: var(--text-secondary); }
            .config-item .value { color: var(--primary-light); font-weight: 600; }
            
            /* Scrollbar */
            ::-webkit-scrollbar { width: 8px; height: 8px; }
            ::-webkit-scrollbar-track { background: var(--bg-dark); border-radius: 4px; }
            ::-webkit-scrollbar-thumb { background: var(--border); border-radius: 4px; }
            ::-webkit-scrollbar-thumb:hover { background: var(--text-secondary); }
            
            /* Stage Progress Tracker */
            .stage-tracker {
                display: flex;
                align-items: center;
                justify-content: flex-start;
                gap: 4px;
                padding: 15px;
                background: var(--bg-dark);
                border-radius: 10px;
                overflow-x: auto;
                border: 1px solid var(--border);
            }
            .stage-item {
                display: flex;
                flex-direction: column;
                align-items: center;
                min-width: 60px;
                padding: 8px;
                border-radius: 8px;
                background: var(--bg-card);
                border: 2px solid var(--border);
                transition: all 0.3s ease;
            }
            .stage-item .stage-icon { font-size: 1.2em; margin-bottom: 4px; }
            .stage-item .stage-name { font-size: 0.65em; font-weight: 600; color: var(--text-secondary); text-transform: uppercase; }
            .stage-item .stage-status { font-size: 0.6em; color: var(--text-secondary); margin-top: 2px; }
            
            .stage-item.pending { opacity: 0.5; }
            .stage-item.running {
                border-color: var(--secondary);
                background: rgba(14, 165, 233, 0.1);
                animation: stage-pulse 1s infinite;
            }
            .stage-item.running .stage-status { color: var(--secondary); }
            .stage-item.completed {
                border-color: var(--success);
                background: rgba(16, 185, 129, 0.1);
            }
            .stage-item.completed .stage-status { color: var(--success); }
            .stage-item.paused {
                border-color: var(--warning);
                background: rgba(245, 158, 11, 0.1);
            }
            .stage-item.paused .stage-status { color: var(--warning); }
            .stage-item.skipped {
                opacity: 0.4;
                border-style: dashed;
            }
            .stage-item.hitl { border-color: var(--warning); }
            
            .stage-connector {
                width: 15px;
                height: 2px;
                background: var(--border);
                flex-shrink: 0;
            }
            .stage-connector.active { background: var(--success); }
            .stage-connector.conditional { background: var(--warning); border-style: dashed; }
            
            @keyframes stage-pulse {
                0%, 100% { box-shadow: 0 0 0 0 rgba(14, 165, 233, 0.4); }
                50% { box-shadow: 0 0 0 6px rgba(14, 165, 233, 0); }
            }
            
            /* Live Log Entries */
            .log-entry.stage-start {
                background: rgba(14, 165, 233, 0.1);
                border-left: 3px solid var(--secondary);
            }
            .log-entry.stage-end {
                background: rgba(16, 185, 129, 0.1);
                border-left: 3px solid var(--success);
            }
            .log-entry.tool-select {
                background: rgba(245, 158, 11, 0.1);
                border-left: 3px solid var(--warning);
            }
            .log-entry.mcp-call {
                background: rgba(139, 92, 246, 0.1);
                border-left: 3px solid #8b5cf6;
            }
        </style>
    </head>
    <body>
        <div class="container">
            <!-- Header -->
            <header>
                <div>
                    <h1>⚡ Invoice Processing Agent</h1>
                    <p class="subtitle">LangGraph Workflow with Human-In-The-Loop (HITL)</p>
                </div>
                <div class="status-indicator">
                    <span class="status-dot"></span>
                    <span>System Online</span>
                </div>
            </header>
            
            <!-- Stats Row -->
            <div class="stats-row">
                <div class="stat-card primary">
                    <div class="label">Match Threshold</div>
                    <div class="value" id="stat-threshold">90%</div>
                </div>
                <div class="stat-card">
                    <div class="label">Total Stages</div>
                    <div class="value">12</div>
                </div>
                <div class="stat-card warning" id="pending-stat">
                    <div class="label">Pending Reviews</div>
                    <div class="value" id="stat-pending">0</div>
                </div>
                <div class="stat-card success">
                    <div class="label">Tools Selected</div>
                    <div class="value" id="stat-tools">0</div>
                </div>
            </div>
            
            <!-- Tabs -->
            <div class="tabs-container">
                <button class="tab active" onclick="switchTab('process')">
                    📥 Process Invoice
                </button>
                <button class="tab" onclick="switchTab('review')" id="review-tab">
                    👤 Human Review
                    <span class="badge" id="review-badge" style="display: none;">0</span>
                </button>
                <button class="tab" onclick="switchTab('tools')">
                    🔧 Tool Selections
                </button>
                <button class="tab" onclick="switchTab('email')">
                    📧 Email Trigger
                </button>
                <button class="tab" onclick="switchTab('workflow')">
                    🗺️ Workflow
                </button>
                <button class="tab" onclick="switchTab('erp')">
                    🏢 ERP Data
                </button>
            </div>
            
            <!-- Tab: Process Invoice -->
            <div class="tab-content active" id="tab-process">
                <div class="grid">
                    <div class="card">
                        <h2>📥 Submit Invoice</h2>
                        <form id="invoice-form">
                            <div class="form-row">
                                <div class="form-group">
                                    <label>Invoice ID</label>
                                    <input type="text" id="invoice_id" value="INV-2024-001" required>
                                </div>
                                <div class="form-group">
                                    <label>Amount ($)</label>
                                    <input type="number" id="amount" value="15000" step="0.01" required>
                                </div>
                            </div>
                            <div class="form-group">
                                <label>Vendor Name</label>
                                <input type="text" id="vendor_name" value="Acme Corporation" required>
                            </div>
                            <div class="form-group">
                                <label>Vendor Tax ID</label>
                                <input type="text" id="vendor_tax_id" value="TAX-123456789">
                            </div>
                            <div class="form-row">
                                <div class="form-group">
                                    <label>Invoice Date</label>
                                    <input type="date" id="invoice_date" value="2024-01-15" required>
                                </div>
                                <div class="form-group">
                                    <label>Due Date</label>
                                    <input type="date" id="due_date" value="2024-02-15" required>
                                </div>
                            </div>
                            <div class="form-group">
                                <label>Test Mode</label>
                                <select id="match_override">
                                    <option value="auto">🔄 Auto - Natural matching</option>
                                    <option value="pass">✅ Force PASS - Match succeeds</option>
                                    <option value="fail">⏸️ Force FAIL - Triggers HITL review</option>
                                </select>
                            </div>
                            <button type="submit" id="submit-btn">
                                <span>🚀</span> Process Invoice
                            </button>
                        </form>
                    </div>
                    
                    <!-- Live Stage Progress Panel -->
                    <div class="card">
                        <h2>
                            ⚡ Live Stage Progress
                            <span class="status-badge status-running" id="workflow-status-badge" style="display: none; margin-left: 10px;">
                                <span class="status-dot"></span> Running
                            </span>
                        </h2>
                        
                        <!-- Stage Progress Tracker -->
                        <div id="stage-progress" style="margin-bottom: 20px;">
                            <div class="stage-tracker">
                                <div class="stage-item" data-stage="INTAKE">
                                    <div class="stage-icon">📥</div>
                                    <div class="stage-name">INTAKE</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="UNDERSTAND">
                                    <div class="stage-icon">🧠</div>
                                    <div class="stage-name">UNDERSTAND</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="PREPARE">
                                    <div class="stage-icon">🛠️</div>
                                    <div class="stage-name">PREPARE</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="RETRIEVE">
                                    <div class="stage-icon">📚</div>
                                    <div class="stage-name">RETRIEVE</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="MATCH_TWO_WAY">
                                    <div class="stage-icon">⚖️</div>
                                    <div class="stage-name">MATCH</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector conditional"></div>
                                <div class="stage-item hitl" data-stage="CHECKPOINT_HITL">
                                    <div class="stage-icon">⏸️</div>
                                    <div class="stage-name">HITL</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="RECONCILE">
                                    <div class="stage-icon">📘</div>
                                    <div class="stage-name">RECONCILE</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="APPROVE">
                                    <div class="stage-icon">🔄</div>
                                    <div class="stage-name">APPROVE</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="POSTING">
                                    <div class="stage-icon">🏃</div>
                                    <div class="stage-name">POSTING</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="NOTIFY">
                                    <div class="stage-icon">✉️</div>
                                    <div class="stage-name">NOTIFY</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                                <div class="stage-connector"></div>
                                <div class="stage-item" data-stage="COMPLETE">
                                    <div class="stage-icon">✅</div>
                                    <div class="stage-name">COMPLETE</div>
                                    <div class="stage-status">Pending</div>
                                </div>
                            </div>
                        </div>
                        
                        <!-- Live Execution Log - Enhanced -->
                        <h3 style="color: var(--text-primary); margin: 15px 0 10px; font-size: 1.1em; display: flex; align-items: center; gap: 10px;">
                            📋 Live Execution Log
                            <span id="workflow-status-badge" class="status-badge status-running" style="display: none;">
                                <span class="status-dot"></span> Ready
                            </span>
                            <button class="btn-secondary btn-sm" onclick="clearLiveLog()" style="margin-left: auto; padding: 4px 8px; font-size: 0.75em;">
                                🗑️ Clear
                            </button>
                        </h3>
                        <div class="log" id="live-log" style="max-height: 400px; min-height: 200px; background: linear-gradient(135deg, var(--bg-dark) 0%, #0f1419 100%); border: 1px solid var(--primary); box-shadow: 0 0 10px rgba(13, 148, 136, 0.1);">
                            <div class="log-entry info">
                                <span class="time">Ready</span>
                                <span>🎯 Submit an invoice to see real-time stage progress via SSE...</span>
                            </div>
                        </div>
                        <div style="display: flex; gap: 15px; margin-top: 10px; font-size: 0.75em; color: var(--text-secondary);">
                            <span>🔵 Stage Start</span>
                            <span>✅ Stage Complete</span>
                            <span>🔧 Tool Selection</span>
                            <span>📡 MCP Call</span>
                            <span>⚠️ Warning</span>
                        </div>
                    </div>
                </div>
                
                <!-- Activity Log Section -->
                <div class="card" style="margin-top: 20px;">
                    <h2>
                        📋 Activity Log (All Sources)
                        <span style="margin-left: auto; display: flex; gap: 10px; align-items: center;">
                            <span style="font-size: 0.75em; color: var(--text-secondary);">Auto-refresh: 5s</span>
                            <button class="btn-secondary btn-sm" onclick="loadActivityLogs()">
                                🔄 Refresh
                            </button>
                            <button class="btn-secondary btn-sm" onclick="clearLogs()">
                                🗑️ Clear
                            </button>
                        </span>
                    </h2>
                    <div class="log" id="execution-log">
                        <div class="log-entry info">
                            <span class="time">Ready</span>
                            <span>System initialized. Logs from all sources (Manual, Email, API) appear here.</span>
                        </div>
                    </div>
                </div>
            </div>
            
            <!-- Tab: Human Review -->
            <div class="tab-content" id="tab-review">
                <div class="card">
                    <h2>
                        👤 Human Review Queue
                        <button class="btn-secondary btn-sm" onclick="loadPendingReviews()" style="margin-left: auto;">
                            🔄 Refresh
                        </button>
                    </h2>
                    <div id="review-queue">
                        <div class="empty-state">
                            <div class="icon">📭</div>
                            <p>No pending reviews</p>
                            <p style="font-size: 0.85em; margin-top: 5px;">Process an invoice with "Force FAIL" to trigger HITL</p>
                        </div>
                    </div>
                </div>
            </div>
            
            <!-- Tab: Tool Selections -->
            <div class="tab-content" id="tab-tools">
                <div class="card">
                    <h2>
                        🔧 Bigtool Tool Selections
                        <button class="btn-secondary btn-sm" onclick="loadToolSelections()" style="margin-left: auto;">
                            🔄 Refresh
                        </button>
                    </h2>
                    <p style="color: var(--text-secondary); margin-bottom: 20px; font-size: 0.9em;">
                        Bigtool dynamically selects the best tool from each capability pool based on availability and preferences.
                    </p>
                    <div class="tool-grid" id="tool-selections">
                        <div class="empty-state">
                            <div class="icon">🔧</div>
                            <p>No tool selections yet</p>
                            <p style="font-size: 0.85em; margin-top: 5px;">Process an invoice to see which tools are selected</p>
                        </div>
                    </div>
                </div>
            </div>
            
            <!-- Tab: Workflow -->
            <div class="tab-content" id="tab-workflow">
                <div class="grid">
                    <div class="card">
                        <h2>⚙️ Workflow Configuration</h2>
                        <p style="color: var(--text-secondary); margin-bottom: 15px; font-size: 0.9em;">
                            Values loaded from workflow.json
                        </p>
                        <div id="config-display">
                            <div class="config-item">
                                <span class="key">Workflow Name</span>
                                <span class="value" id="cfg-name">Loading...</span>
                            </div>
                            <div class="config-item">
                                <span class="key">Version</span>
                                <span class="value" id="cfg-version">-</span>
                            </div>
                            <div class="config-item">
                                <span class="key">Match Threshold</span>
                                <span class="value" id="cfg-threshold">-</span>
                            </div>
                            <div class="config-item">
                                <span class="key">Tolerance %</span>
                                <span class="value" id="cfg-tolerance">-</span>
                            </div>
                            <div class="config-item">
                                <span class="key">Total Stages</span>
                                <span class="value" id="cfg-stages">-</span>
                            </div>
                        </div>
                    </div>
                    <div class="card">
                        <h2>🗺️ Workflow Visualization</h2>
                        <pre id="workflow-viz">Loading...</pre>
                    </div>
                </div>
            </div>
            
            <!-- Tab: ERP Data -->
            <!-- Tab: Email Trigger -->
            <div class="tab-content" id="tab-email">
                <div class="grid">
                    <div class="card">
                        <h2>📧 Email-Triggered Processing</h2>
                        <p style="color: var(--text-secondary); margin-bottom: 20px; font-size: 0.9em;">
                            Send an invoice via email to automatically trigger the processing pipeline.
                            The system will parse the email, extract invoice data, run the workflow, and send notification emails.
                        </p>
                        
                        <div style="background: var(--bg-dark); border-radius: 10px; padding: 20px; margin-bottom: 20px;">
                            <h3 style="color: var(--primary-light); margin-bottom: 15px;">📬 How It Works</h3>
                            <ol style="color: var(--text-secondary); line-height: 2; padding-left: 20px;">
                                <li>Send email with invoice to the webhook endpoint</li>
                                <li>System parses email to extract invoice data</li>
                                <li>Sends "Processing Started" notification</li>
                                <li>Runs the full 12-stage workflow</li>
                                <li>Sends result: "Completed" or "Review Required"</li>
                            </ol>
                        </div>
                        
                        <h3 style="color: var(--text-primary); margin: 20px 0 15px;">🧪 Test Email Trigger</h3>
                        <form id="email-trigger-form">
                            <div class="form-row">
                                <div class="form-group">
                                    <label>Sender Email</label>
                                    <input type="email" id="email_sender" value="vendor@example.com" required>
                                </div>
                                <div class="form-group">
                                    <label>Sender Name</label>
                                    <input type="text" id="email_sender_name" value="John Vendor">
                                </div>
                            </div>
                            <div class="form-group">
                                <label>Email Subject</label>
                                <input type="text" id="email_subject" value="Invoice #INV-2024-EMAIL-001 - Acme Corp">
                            </div>
                            <div class="form-group">
                                <label>Email Body</label>
                                <textarea id="email_body" rows="5" placeholder="Invoice details...">Invoice Submission

Invoice #: INV-2024-EMAIL-001
Vendor: Acme Corporation
Amount: $15,000.00
Date: 2024-01-15
Due: 2024-02-15

Please process this invoice for payment.

Thanks,
John Vendor
Acme Corporation</textarea>
                            </div>
                            <div class="form-group">
                                <label>Test Mode</label>
                                <select id="email_test_mode">
                                    <option value="auto">🔄 Auto - Natural matching</option>
                                    <option value="fail">⏸️ Force FAIL - Triggers HITL (sends "Review Required" email)</option>
                                </select>
                            </div>
                            <button type="submit" id="email-trigger-btn">
                                <span>📧</span> Simulate Email Trigger
                            </button>
                        </form>
                    </div>
                    
                    <div class="card">
                        <h2>📋 Email Processing Log</h2>
                        <div class="log" id="email-log">
                            <div class="log-entry info">
                                <span class="time">Ready</span>
                                <span>Email trigger system ready. Test by sending a simulated email.</span>
                            </div>
                        </div>
                        
                        <h3 style="color: var(--text-primary); margin: 25px 0 15px;">
                            📬 Processed Emails
                            <button class="btn-secondary btn-sm" onclick="loadProcessedEmails()" style="margin-left: 10px;">
                                🔄 Refresh
                            </button>
                        </h3>
                        <div id="processed-emails">
                            <div class="empty-state" style="padding: 20px;">
                                <p>No emails processed yet</p>
                            </div>
                        </div>
                    </div>
                </div>
                
                <!-- IMAP Configuration -->
                <div class="card" style="margin-top: 20px;">
                    <h2>📬 IMAP Email Receiver (Recommended)</h2>
                    <p style="color: var(--text-secondary); margin-bottom: 15px;">
                        Connect to your email inbox to automatically fetch and process invoice emails.
                    </p>
                    
                    <div class="grid">
                        <div>
                            <form id="imap-config-form">
                                <div class="form-group">
                                    <label>Email Provider</label>
                                    <select id="imap_provider">
                                        <option value="gmail">📧 Gmail (imap.gmail.com)</option>
                                        <option value="outlook">📧 Outlook / Office 365</option>
                                        <option value="yahoo">📧 Yahoo Mail</option>
                                        <option value="custom">⚙️ Custom IMAP Server</option>
                                    </select>
                                </div>
                                <div class="form-row">
                                    <div class="form-group">
                                        <label>Email Address</label>
                                        <input type="email" id="imap_email" placeholder="invoices@yourcompany.com" required>
                                    </div>
                                    <div class="form-group">
                                        <label>Password / App Password</label>
                                        <input type="password" id="imap_password" placeholder="••••••••" required>
                                    </div>
                                </div>
                                <div id="custom-imap-fields" style="display: none;">
                                    <div class="form-row">
                                        <div class="form-group">
                                            <label>IMAP Host</label>
                                            <input type="text" id="imap_host" placeholder="imap.yourdomain.com">
                                        </div>
                                        <div class="form-group">
                                            <label>Port</label>
                                            <input type="number" id="imap_port" value="993">
                                        </div>
                                    </div>
                                </div>
                                <div class="form-group">
                                    <label>Folder to Monitor</label>
                                    <input type="text" id="imap_folder" value="INBOX">
                                </div>
                                <button type="submit" id="imap-config-btn">
                                    <span>🔗</span> Connect & Test
                                </button>
                            </form>
                        </div>
                        
                        <div>
                            <div style="background: var(--bg-dark); border-radius: 10px; padding: 20px;">
                                <h3 style="color: var(--primary-light); margin-bottom: 15px;">📊 IMAP Status</h3>
                                <div id="imap-status">
                                    <div class="config-item">
                                        <span class="key">Status</span>
                                        <span class="value" id="imap-status-text">Not Configured</span>
                                    </div>
                                    <div class="config-item">
                                        <span class="key">Polling</span>
                                        <span class="value" id="imap-polling-text">Stopped</span>
                                    </div>
                                    <div class="config-item">
                                        <span class="key">Last Check</span>
                                        <span class="value" id="imap-last-check">-</span>
                                    </div>
                                    <div class="config-item">
                                        <span class="key">Emails Processed</span>
                                        <span class="value" id="imap-emails-count">0</span>
                                    </div>
                                </div>
                                <div style="margin-top: 15px; display: flex; gap: 10px;">
                                    <button class="btn-success btn-sm" id="imap-start-btn" onclick="startIMAPPolling()" disabled>
                                        ▶️ Start Polling
                                    </button>
                                    <button class="btn-danger btn-sm" id="imap-stop-btn" onclick="stopIMAPPolling()" disabled>
                                        ⏹️ Stop
                                    </button>
                                    <button class="btn-secondary btn-sm" onclick="checkEmailsNow()">
                                        🔄 Check Now
                                    </button>
                                </div>
                            </div>
                            
                            <div style="background: rgba(13, 148, 136, 0.1); border-left: 3px solid var(--primary); padding: 15px; border-radius: 6px; margin-top: 15px;">
                                <strong>💡 Gmail Setup:</strong>
                                <ol style="margin-top: 10px; padding-left: 20px; color: var(--text-secondary); font-size: 0.9em; line-height: 1.8;">
                                    <li>Enable 2-Step Verification in Google Account</li>
                                    <li>Go to Security → App Passwords</li>
                                    <li>Generate password for "Mail"</li>
                                    <li>Use that 16-character password here</li>
                                </ol>
                            </div>
                        </div>
                    </div>
                </div>
                
                <div class="card" style="margin-top: 20px;">
                    <h2>⚙️ Webhook Alternative</h2>
                    <p style="color: var(--text-secondary); margin-bottom: 15px;">
                        Alternatively, configure your email service to POST incoming emails to this webhook:
                    </p>
                    <div style="background: var(--bg-dark); padding: 15px; border-radius: 8px; font-family: monospace;">
                        <strong>Webhook URL:</strong> <span style="color: var(--primary-light);">POST /webhook/email</span>
                    </div>
                    <div class="grid-3" style="margin-top: 20px;">
                        <div class="tool-card">
                            <div class="capability">Resend</div>
                            <div class="selected">Inbound Emails</div>
                            <div class="reason">Configure webhook in Resend dashboard</div>
                        </div>
                        <div class="tool-card">
                            <div class="capability">SendGrid</div>
                            <div class="selected">Inbound Parse</div>
                            <div class="reason">Set up Inbound Parse webhook</div>
                        </div>
                        <div class="tool-card">
                            <div class="capability">Mailgun</div>
                            <div class="selected">Routes</div>
                            <div class="reason">Create a route to forward emails</div>
                        </div>
                    </div>
                </div>
            </div>
            
            <!-- Tab: ERP Data -->
            <div class="tab-content" id="tab-erp">
                <div class="grid">
                    <div class="card">
                        <h2>
                            📋 Purchase Orders
                            <button class="btn-secondary btn-sm" onclick="loadERPData('purchase-orders')" style="margin-left: auto;">
                                🔄 Refresh
                            </button>
                        </h2>
                        <div id="erp-pos" style="max-height: 400px; overflow-y: auto;">
                            <div class="empty-state">
                                <div class="icon">📋</div>
                                <p>Click refresh to load POs</p>
                            </div>
                        </div>
                    </div>
                    <div class="card">
                        <h2>
                            💰 Scheduled Payments
                            <button class="btn-secondary btn-sm" onclick="loadERPData('payments')" style="margin-left: auto;">
                                🔄 Refresh
                            </button>
                        </h2>
                        <div id="erp-payments" style="max-height: 400px; overflow-y: auto;">
                            <div class="empty-state">
                                <div class="icon">💰</div>
                                <p>Click refresh to load payments</p>
                            </div>
                        </div>
                    </div>
                </div>
            </div>
        </div>
        
        <script>
            const API_BASE = '';
            
            // Tab switching
            function switchTab(tabName) {
                // Update tab buttons
                document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
                event.currentTarget.classList.add('active');
                
                // Update tab content
                document.querySelectorAll('.tab-content').forEach(c => c.classList.remove('active'));
                document.getElementById(`tab-${tabName}`).classList.add('active');
                
                // Load data for specific tabs
                if (tabName === 'review') loadPendingReviews();
                if (tabName === 'tools') loadToolSelections();
                if (tabName === 'workflow') loadWorkflowConfig();
            }
            
            // Load workflow visualization
            async function loadWorkflowViz() {
                try {
                    const resp = await fetch(`${API_BASE}/workflow/visualization`);
                    const data = await resp.json();
                    document.getElementById('workflow-viz').textContent = data.visualization;
                } catch (e) {
                    console.error('Failed to load visualization:', e);
                }
            }
            
            // Load workflow config
            async function loadWorkflowConfig() {
                try {
                    const resp = await fetch(`${API_BASE}/workflow/config`);
                    const data = await resp.json();
                    if (data.success && data.config) {
                        const cfg = data.config;
                        document.getElementById('cfg-name').textContent = cfg.workflow_name || 'N/A';
                        document.getElementById('cfg-version').textContent = cfg.version || 'N/A';
                        document.getElementById('cfg-threshold').textContent = (cfg.config?.match_threshold * 100) + '%' || 'N/A';
                        document.getElementById('cfg-tolerance').textContent = cfg.config?.two_way_tolerance_pct + '%' || 'N/A';
                        document.getElementById('cfg-stages').textContent = cfg.stages?.length || 'N/A';
                        document.getElementById('stat-threshold').textContent = (cfg.config?.match_threshold * 100) + '%';
                    }
                } catch (e) {
                    console.error('Failed to load config:', e);
                }
                loadWorkflowViz();
            }
            
            // Add log entry (local)
            function addLog(message, type = 'info') {
                const log = document.getElementById('execution-log');
                const entry = document.createElement('div');
                entry.className = `log-entry ${type}`;
                const time = new Date().toLocaleTimeString('en-US', { hour12: false });
                entry.innerHTML = `<span class="time">${time}</span><span>${message}</span>`;
                log.appendChild(entry);
                log.scrollTop = log.scrollHeight;
            }
            
            // Fetch and display unified activity logs
            async function loadActivityLogs() {
                try {
                    const response = await fetch(`${API_BASE}/activity/logs?limit=50`);
                    const data = await response.json();
                    
                    const log = document.getElementById('execution-log');
                    log.innerHTML = '';  // Clear existing logs
                    
                    if (data.logs && data.logs.length > 0) {
                        data.logs.forEach(entry => {
                            const div = document.createElement('div');
                            div.className = `log-entry ${entry.type || 'info'}`;
                            const time = new Date(entry.timestamp).toLocaleTimeString('en-US', { hour12: false });
                            const sourceTag = entry.source ? `[${entry.source.toUpperCase()}]` : '';
                            div.innerHTML = `<span class="time">${time}</span><span class="source">${sourceTag}</span><span>${entry.message}</span>`;
                            log.appendChild(div);
                        });
                    } else {
                        log.innerHTML = '<div class="log-entry info">No activity logs yet. Submit an invoice or check emails to see logs.</div>';
                    }
                    
                    log.scrollTop = log.scrollHeight;
                } catch (error) {
                    console.error('Failed to load activity logs:', error);
                }
            }
            
            // Auto-refresh logs every 5 seconds
            setInterval(loadActivityLogs, 5000);
            
            // Clear activity logs
            async function clearLogs() {
                try {
                    await fetch(`${API_BASE}/activity/logs`, { method: 'DELETE' });
                    document.getElementById('execution-log').innerHTML = '<div class="log-entry info"><span class="time">Cleared</span><span>Activity logs cleared.</span></div>';
                } catch (error) {
                    console.error('Failed to clear logs:', error);
                }
            }
            
            // Clear live log
            function clearLiveLog() {
                document.getElementById('live-log').innerHTML = '<div class="log-entry info"><span class="time">Cleared</span><span>Live log cleared. Submit an invoice to see progress...</span></div>';
                resetStageProgress();
            }
            
            // Reset stage progress tracker
            function resetStageProgress() {
                document.querySelectorAll('.stage-item').forEach(item => {
                    item.classList.remove('running', 'completed', 'paused', 'skipped');
                    item.classList.add('pending');
                    item.querySelector('.stage-status').textContent = 'Pending';
                });
                document.querySelectorAll('.stage-connector').forEach(conn => {
                    conn.classList.remove('active');
                });
                document.getElementById('workflow-status-badge').style.display = 'none';
            }
            
            // Update stage progress
            function updateStageProgress(stage, status, details = {}) {
                const stageItem = document.querySelector(`.stage-item[data-stage="${stage}"]`);
                if (!stageItem) return;
                
                // Remove all status classes
                stageItem.classList.remove('pending', 'running', 'completed', 'paused', 'skipped');
                
                // Add new status
                stageItem.classList.add(status);
                
                // Update status text
                const statusEl = stageItem.querySelector('.stage-status');
                if (status === 'running') {
                    statusEl.textContent = 'Running...';
                } else if (status === 'completed') {
                    statusEl.textContent = details.duration_ms ? `${details.duration_ms}ms` : 'Done';
                } else if (status === 'paused') {
                    statusEl.textContent = 'HITL';
                } else {
                    statusEl.textContent = status.charAt(0).toUpperCase() + status.slice(1);
                }
                
                // Update connector before this stage
                const prevConnector = stageItem.previousElementSibling;
                if (prevConnector && prevConnector.classList.contains('stage-connector')) {
                    if (status === 'completed' || status === 'running') {
                        prevConnector.classList.add('active');
                    }
                }
            }
            
            // Add live log entry
            function addLiveLog(message, type = 'info', stage = '') {
                const log = document.getElementById('live-log');
                const entry = document.createElement('div');
                entry.className = `log-entry ${type}`;
                const time = new Date().toLocaleTimeString('en-US', { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
                const stageTag = stage ? `<span class="source">[${stage}]</span>` : '';
                entry.innerHTML = `<span class="time">${time}</span>${stageTag}<span>${message}</span>`;
                log.appendChild(entry);
                log.scrollTop = log.scrollHeight;
                
                // Keep only last 50 entries
                while (log.children.length > 50) {
                    log.removeChild(log.firstChild);
                }
            }
            
            // SSE Event Source for real-time updates
            let eventSource = null;
            let currentJobId = null;
            
            function connectSSE() {
                if (eventSource) {
                    eventSource.close();
                }
                
                eventSource = new EventSource(`${API_BASE}/events/stream`);
                
                eventSource.onmessage = (event) => {
                    try {
                        const data = JSON.parse(event.data);
                        handleSSEEvent(data);
                    } catch (e) {
                        console.error('Failed to parse SSE event:', e);
                    }
                };
                
                eventSource.onerror = (error) => {
                    console.error('SSE error:', error);
                    // Reconnect after 3 seconds
                    setTimeout(connectSSE, 3000);
                };
            }
            
            function handleSSEEvent(event) {
                // Only process events for current job or global events
                if (event.job_id && currentJobId && event.job_id !== currentJobId) {
                    return;
                }
                
                switch (event.type) {
                    case 'job_start':
                        addLiveLog(`🚀 Job started: ${event.invoice_id}`, 'stage-start');
                        document.getElementById('workflow-status-badge').style.display = 'inline-flex';
                        document.getElementById('workflow-status-badge').className = 'status-badge status-running';
                        document.getElementById('workflow-status-badge').innerHTML = '<span class="status-dot"></span> Running';
                        break;
                        
                    case 'job_end':
                        if (event.status === 'COMPLETED') {
                            addLiveLog(`🎉 Job completed successfully!`, 'stage-end');
                            document.getElementById('workflow-status-badge').className = 'status-badge status-completed';
                            document.getElementById('workflow-status-badge').innerHTML = '✅ Completed';
                        } else if (event.status === 'PAUSED') {
                            addLiveLog(`⏸️ Job paused for human review`, 'warning');
                            document.getElementById('workflow-status-badge').className = 'status-badge status-paused';
                            document.getElementById('workflow-status-badge').innerHTML = '⏸️ Paused';
                        }
                        break;
                        
                    case 'stage_start':
                        updateStageProgress(event.stage, 'running');
                        addLiveLog(`▶️ ${event.description || event.stage}`, 'stage-start', event.stage);
                        break;
                        
                    case 'stage_end':
                        updateStageProgress(event.stage, event.status === 'success' ? 'completed' : 'paused', event);
                        const duration = event.duration_ms ? ` (${event.duration_ms}ms)` : '';
                        addLiveLog(`✅ ${event.stage} completed${duration}`, 'stage-end', event.stage);
                        break;
                        
                    case 'tool_selection':
                        addLiveLog(`🔧 BigTool: ${event.capability} → ${event.tool} [${event.mcp_server}]`, 'tool-select', event.stage);
                        break;
                        
                    case 'mcp_call':
                        if (event.status === 'calling') {
                            addLiveLog(`📡 MCP [${event.server}]: ${event.ability}...`, 'mcp-call');
                        } else {
                            addLiveLog(`📡 MCP [${event.server}]: ${event.ability} ✓`, 'mcp-call');
                        }
                        break;
                        
                    case 'checkpoint':
                        updateStageProgress('CHECKPOINT_HITL', 'paused');
                        addLiveLog(`⏸️ Checkpoint created: ${event.checkpoint_id}`, 'warning');
                        addLiveLog(`📋 Reason: ${event.reason}`, 'warning');
                        break;
                        
                    case 'log':
                        addLiveLog(event.message, event.level, event.stage);
                        break;
                }
            }
            
            // Connect SSE on page load
            connectSSE();
            
            // Submit invoice form with SSE progress tracking
            document.getElementById('invoice-form').addEventListener('submit', async (e) => {
                e.preventDefault();
                
                const btn = document.getElementById('submit-btn');
                btn.disabled = true;
                btn.innerHTML = '<span>⏳</span> Processing...';
                
                // Reset progress
                resetStageProgress();
                clearLiveLog();
                
                const matchOverride = document.getElementById('match_override').value;
                let amount = parseFloat(document.getElementById('amount').value);
                
                if (matchOverride === 'fail') {
                    amount = amount * 1.2;
                    addLiveLog('⚠️ Test mode: Forcing match FAILURE for HITL', 'warning');
                }
                
                const payload = {
                    invoice_id: document.getElementById('invoice_id').value,
                    vendor_name: document.getElementById('vendor_name').value,
                    vendor_tax_id: document.getElementById('vendor_tax_id').value,
                    amount: amount,
                    invoice_date: document.getElementById('invoice_date').value,
                    due_date: document.getElementById('due_date').value,
                    currency: 'USD',
                    line_items: [
                        { desc: 'Consulting Services', qty: 100, unit_price: 150, total: amount }
                    ],
                    attachments: ['invoice.pdf']
                };
                
                addLiveLog(`📥 Invoice: ${payload.invoice_id} | Amount: $${payload.amount.toLocaleString()}`, 'info');
                addLog('🚀 Starting invoice processing...', 'stage');
                addLog(`Invoice: ${payload.invoice_id} | Amount: $${payload.amount.toLocaleString()}`, 'info');
                
                try {
                    const response = await fetch(`${API_BASE}/workflow/process`, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(payload)
                    });
                    
                    const result = await response.json();
                    
                    if (result.success) {
                        const data = result.data;
                        currentJobId = data.job_id;
                        
                        // Update stage progress from completed stages
                        if (data.completed_stages) {
                            data.completed_stages.forEach(stage => {
                                updateStageProgress(stage, 'completed');
                                addLog(`✅ ${stage}`, 'stage');
                            });
                        }
                        
                        if (data.workflow_status === 'PAUSED') {
                            addLog(`⏸️ PAUSED - Human review required`, 'error');
                            addLog(`Checkpoint: ${data.hitl_checkpoint_id}`, 'tool');
                            addLiveLog(`⏸️ Workflow paused - go to Human Review tab`, 'warning');
                            updatePendingCount();
                            // Auto-switch to review tab
                            document.querySelector('.tab:nth-child(2)').click();
                        } else if (data.workflow_status === 'COMPLETED') {
                            addLog(`🎉 COMPLETED`, 'stage');
                            addLiveLog(`🎉 All stages completed successfully!`, 'stage-end');
                        }
                        
                        loadToolSelections();
                    } else {
                        addLog(`❌ Error: ${result.message}`, 'error');
                        addLiveLog(`❌ Error: ${result.message}`, 'error');
                    }
                } catch (error) {
                    addLog(`❌ Error: ${error.message}`, 'error');
                    addLiveLog(`❌ Error: ${error.message}`, 'error');
                }
                
                btn.disabled = false;
                btn.innerHTML = '<span>🚀</span> Process Invoice';
            });
            
            // Load pending reviews
            async function loadPendingReviews() {
                try {
                    const response = await fetch(`${API_BASE}/human-review/pending`);
                    const data = await response.json();
                    
                    const container = document.getElementById('review-queue');
                    const count = data.items?.length || 0;
                    
                    updatePendingBadge(count);
                    
                    if (count > 0) {
                        container.innerHTML = data.items.map(item => `
                            <div class="review-item">
                                <div class="review-item-header">
                                    <h3>📄 ${item.invoice_id}</h3>
                                    <div class="amount">$${item.amount?.toLocaleString()}</div>
                                </div>
                                <p class="meta"><strong>Vendor:</strong> ${item.vendor_name}</p>
                                <p class="meta"><strong>Created:</strong> ${new Date(item.created_at).toLocaleString()}</p>
                                <div class="reason">
                                    <strong>⚠️ Reason:</strong> ${item.reason_for_hold}
                                </div>
                                <div class="review-actions">
                                    <input type="text" id="notes-${item.checkpoint_id}" placeholder="Add reviewer notes...">
                                    <button class="btn-success btn-sm" onclick="submitDecision('${item.checkpoint_id}', 'ACCEPT')">
                                        ✅ Accept
                                    </button>
                                    <button class="btn-danger btn-sm" onclick="submitDecision('${item.checkpoint_id}', 'REJECT')">
                                        ❌ Reject
                                    </button>
                                </div>
                            </div>
                        `).join('');
                    } else {
                        container.innerHTML = `
                            <div class="empty-state">
                                <div class="icon">📭</div>
                                <p>No pending reviews</p>
                            </div>
                        `;
                    }
                } catch (error) {
                    console.error('Failed to load reviews:', error);
                }
            }
            
            function updatePendingBadge(count) {
                const badge = document.getElementById('review-badge');
                const stat = document.getElementById('stat-pending');
                stat.textContent = count;
                if (count > 0) {
                    badge.textContent = count;
                    badge.style.display = 'inline';
                } else {
                    badge.style.display = 'none';
                }
            }
            
            async function updatePendingCount() {
                try {
                    const response = await fetch(`${API_BASE}/human-review/pending`);
                    const data = await response.json();
                    updatePendingBadge(data.items?.length || 0);
                } catch (e) {}
            }
            
            // Submit human decision
            async function submitDecision(checkpointId, decision) {
                const notes = document.getElementById(`notes-${checkpointId}`)?.value || '';
                
                addLog(`👤 Decision: ${decision}`, 'stage');
                
                try {
                    const response = await fetch(`${API_BASE}/human-review/decision`, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({
                            checkpoint_id: checkpointId,
                            decision: decision,
                            notes: notes,
                            reviewer_id: 'demo-user'
                        })
                    });
                    
                    const result = await response.json();
                    
                    if (result.next_stage) {
                        if (decision === 'ACCEPT') {
                            addLog('🔄 Resuming workflow...', 'stage');
                            
                            const resumeResponse = await fetch(`${API_BASE}/workflow/resume`, {
                                method: 'POST',
                                headers: { 'Content-Type': 'application/json' },
                                body: JSON.stringify({
                                    checkpoint_id: checkpointId,
                                    decision: decision,
                                    notes: notes,
                                    reviewer_id: 'demo-user'
                                })
                            });
                            
                            const resumeResult = await resumeResponse.json();
                            
                            if (resumeResult.success) {
                                const data = resumeResult.data;
                                if (data.completed_stages) {
                                    const newStages = ['RECONCILE', 'APPROVE', 'POSTING', 'NOTIFY', 'COMPLETE'];
                                    data.completed_stages.forEach(stage => {
                                        if (newStages.includes(stage)) {
                                            addLog(`✅ ${stage}`, 'stage');
                                        }
                                    });
                                }
                                addLog(`🎉 Workflow completed after approval`, 'stage');
                            }
                        } else {
                            addLog('🚫 Invoice rejected - Manual handoff', 'error');
                        }
                    }
                    
                    loadPendingReviews();
                    loadToolSelections();
                } catch (error) {
                    addLog(`❌ Error: ${error.message}`, 'error');
                }
            }
            
            // Load tool selections
            async function loadToolSelections() {
                try {
                    const response = await fetch(`${API_BASE}/bigtool/selections`);
                    const data = await response.json();
                    
                    const container = document.getElementById('tool-selections');
                    const count = data.selections?.length || 0;
                    document.getElementById('stat-tools').textContent = count;
                    
                    if (count > 0) {
                        container.innerHTML = data.selections.map(sel => `
                            <div class="tool-card">
                                <div class="capability">${sel.capability}</div>
                                <div class="selected">🔧 ${sel.selected}</div>
                                <div class="reason">${sel.reason}</div>
                            </div>
                        `).join('');
                    } else {
                        container.innerHTML = `
                            <div class="empty-state">
                                <div class="icon">🔧</div>
                                <p>No tool selections yet</p>
                            </div>
                        `;
                    }
                } catch (error) {
                    console.error('Failed to load tool selections:', error);
                }
            }
            
            // Load ERP Data
            async function loadERPData(type) {
                try {
                    if (type === 'purchase-orders') {
                        const response = await fetch(`${API_BASE}/erp/purchase-orders`);
                        const data = await response.json();
                        const container = document.getElementById('erp-pos');
                        
                        if (data.purchase_orders?.length > 0) {
                            container.innerHTML = data.purchase_orders.map(po => `
                                <div class="tool-card" style="margin-bottom: 10px;">
                                    <div class="capability">${po.po_number}</div>
                                    <div class="selected">${po.vendor_name}</div>
                                    <div class="reason">$${po.total_amount?.toLocaleString()} | ${po.status}</div>
                                </div>
                            `).join('');
                        }
                    } else if (type === 'payments') {
                        const response = await fetch(`${API_BASE}/erp/payments`);
                        const data = await response.json();
                        const container = document.getElementById('erp-payments');
                        
                        if (data.payments?.length > 0) {
                            container.innerHTML = data.payments.map(p => `
                                <div class="tool-card" style="margin-bottom: 10px;">
                                    <div class="capability">${p.payment_id}</div>
                                    <div class="selected">$${p.amount?.toLocaleString()}</div>
                                    <div class="reason">${p.vendor_name} | ${p.scheduled_date}</div>
                                </div>
                            `).join('');
                        } else {
                            container.innerHTML = '<div class="empty-state"><p>No scheduled payments</p></div>';
                        }
                    }
                } catch (error) {
                    console.error('Failed to load ERP data:', error);
                }
            }
            
            // ============ Email Trigger Functions ============
            
            function addEmailLog(message, type = 'info') {
                const log = document.getElementById('email-log');
                const entry = document.createElement('div');
                entry.className = `log-entry ${type}`;
                const time = new Date().toLocaleTimeString('en-US', { hour12: false });
                entry.innerHTML = `<span class="time">${time}</span><span>${message}</span>`;
                log.appendChild(entry);
                log.scrollTop = log.scrollHeight;
            }
            
            // Email trigger form submission
            document.getElementById('email-trigger-form').addEventListener('submit', async (e) => {
                e.preventDefault();
                
                const btn = document.getElementById('email-trigger-btn');
                btn.disabled = true;
                btn.innerHTML = '<span>⏳</span> Processing...';
                
                const testMode = document.getElementById('email_test_mode').value;
                let body = document.getElementById('email_body').value;
                
                // Modify amount in body to force HITL if needed
                if (testMode === 'fail') {
                    body = body.replace(/\$[\d,]+\.?\d*/g, '$99,999.99');
                    addEmailLog('⚠️ Test mode: Forcing HITL trigger', 'tool');
                }
                
                const payload = {
                    sender_email: document.getElementById('email_sender').value,
                    sender_name: document.getElementById('email_sender_name').value,
                    subject: document.getElementById('email_subject').value,
                    body: body
                };
                
                addEmailLog('📧 Receiving email...', 'stage');
                addEmailLog(`From: ${payload.sender_name} <${payload.sender_email}>`, 'info');
                addEmailLog(`Subject: ${payload.subject}`, 'info');
                
                try {
                    const response = await fetch(`${API_BASE}/email/trigger-test`, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(payload)
                    });
                    
                    const result = await response.json();
                    
                    if (result.success) {
                        addEmailLog(`📄 Invoice extracted: ${result.invoice_id}`, 'stage');
                        addEmailLog(`📤 Email sent: "Processing Started"`, 'tool');
                        
                        if (result.status === 'PAUSED') {
                            addEmailLog(`⏸️ HITL Triggered - Review Required`, 'error');
                            addEmailLog(`📤 Email sent: "Review Required"`, 'tool');
                            addEmailLog(`Checkpoint: ${result.checkpoint_id}`, 'info');
                            // Update pending reviews badge
                            updatePendingCount();
                        } else if (result.status === 'COMPLETED') {
                            addEmailLog(`✅ Processing Complete`, 'stage');
                            addEmailLog(`📤 Email sent: "Processing Complete"`, 'tool');
                        }
                        
                        addEmailLog(`🎉 Email workflow finished: ${result.status}`, 'stage');
                        loadProcessedEmails();
                    } else {
                        addEmailLog(`❌ Error: ${result.message}`, 'error');
                    }
                } catch (error) {
                    addEmailLog(`❌ Error: ${error.message}`, 'error');
                }
                
                btn.disabled = false;
                btn.innerHTML = '<span>📧</span> Simulate Email Trigger';
            });
            
            // Load processed emails
            async function loadProcessedEmails() {
                try {
                    const response = await fetch(`${API_BASE}/email/processed`);
                    const data = await response.json();
                    
                    const container = document.getElementById('processed-emails');
                    
                    if (data.total > 0) {
                        const emails = Object.entries(data.processed_emails);
                        container.innerHTML = emails.map(([invoiceId, info]) => `
                            <div class="tool-card" style="margin-bottom: 10px;">
                                <div class="capability">${invoiceId}</div>
                                <div class="selected">${info.sender_email}</div>
                                <div class="reason">Status: ${info.status} | ${new Date(info.processed_at).toLocaleString()}</div>
                            </div>
                        `).join('');
                    } else {
                        container.innerHTML = '<div class="empty-state" style="padding: 20px;"><p>No emails processed yet</p></div>';
                    }
                } catch (error) {
                    console.error('Failed to load processed emails:', error);
                }
            }
            
            // ============ IMAP Configuration Functions ============
            
            // Show/hide custom IMAP fields
            document.getElementById('imap_provider').addEventListener('change', function() {
                const customFields = document.getElementById('custom-imap-fields');
                customFields.style.display = this.value === 'custom' ? 'block' : 'none';
            });
            
            // IMAP configuration form
            document.getElementById('imap-config-form').addEventListener('submit', async (e) => {
                e.preventDefault();
                
                const btn = document.getElementById('imap-config-btn');
                btn.disabled = true;
                btn.innerHTML = '<span>⏳</span> Connecting...';
                
                const payload = {
                    provider: document.getElementById('imap_provider').value,
                    email: document.getElementById('imap_email').value,
                    password: document.getElementById('imap_password').value,
                    host: document.getElementById('imap_host')?.value || '',
                    port: parseInt(document.getElementById('imap_port')?.value) || 993,
                    folder: document.getElementById('imap_folder').value
                };
                
                try {
                    const response = await fetch(`${API_BASE}/email/imap/configure`, {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify(payload)
                    });
                    
                    const result = await response.json();
                    
                    if (result.success) {
                        addEmailLog(`✅ IMAP connected: ${payload.email}`, 'stage');
                        document.getElementById('imap-status-text').textContent = 'Connected';
                        document.getElementById('imap-status-text').style.color = 'var(--success)';
                        document.getElementById('imap-start-btn').disabled = false;
                        btn.innerHTML = '<span>✅</span> Connected';
                    } else {
                        addEmailLog(`❌ IMAP error: ${result.detail || 'Connection failed'}`, 'error');
                        btn.innerHTML = '<span>🔗</span> Connect & Test';
                    }
                } catch (error) {
                    addEmailLog(`❌ Error: ${error.message}`, 'error');
                    btn.innerHTML = '<span>🔗</span> Connect & Test';
                }
                
                btn.disabled = false;
            });
            
            // Start IMAP polling
            async function startIMAPPolling() {
                const btn = document.getElementById('imap-start-btn');
                btn.disabled = true;
                btn.innerHTML = '⏳ Starting...';
                
                try {
                    addEmailLog('🔄 Starting IMAP polling...', 'info');
                    
                    const response = await fetch(`${API_BASE}/email/imap/start?interval=30`, {
                        method: 'POST'
                    });
                    
                    if (!response.ok) {
                        const errorText = await response.text();
                        throw new Error(`HTTP ${response.status}: ${errorText}`);
                    }
                    
                    const result = await response.json();
                    
                    if (result.success) {
                        addEmailLog('▶️ IMAP polling started (every 30s)', 'stage');
                        document.getElementById('imap-polling-text').textContent = 'Running';
                        document.getElementById('imap-polling-text').style.color = 'var(--success)';
                        btn.innerHTML = '▶️ Start Polling';
                        btn.disabled = true;
                        document.getElementById('imap-stop-btn').disabled = false;
                    } else {
                        throw new Error(result.detail || result.message || 'Failed to start polling');
                    }
                } catch (error) {
                    addEmailLog(`❌ Polling Error: ${error.message}`, 'error');
                    btn.innerHTML = '▶️ Start Polling';
                    btn.disabled = false;
                    alert(`Failed to start polling: ${error.message}`);
                }
            }
            
            // Stop IMAP polling
            async function stopIMAPPolling() {
                try {
                    const response = await fetch(`${API_BASE}/email/imap/stop`, {
                        method: 'POST'
                    });
                    const result = await response.json();
                    
                    if (result.success) {
                        addEmailLog('⏹️ IMAP polling stopped', 'info');
                        document.getElementById('imap-polling-text').textContent = 'Stopped';
                        document.getElementById('imap-polling-text').style.color = 'var(--text-secondary)';
                        document.getElementById('imap-start-btn').disabled = false;
                        document.getElementById('imap-stop-btn').disabled = true;
                    }
                } catch (error) {
                    addEmailLog(`❌ Error: ${error.message}`, 'error');
                }
            }
            
            // Check emails now
            async function checkEmailsNow() {
                const btn = event.target;
                const originalText = btn.innerHTML;
                btn.innerHTML = '⏳ Checking...';
                btn.disabled = true;
                
                addEmailLog('🔄 Checking for new emails...', 'info');
                
                try {
                    const response = await fetch(`${API_BASE}/email/imap/check-now`, {
                        method: 'POST'
                    });
                    
                    if (!response.ok) {
                        const errorData = await response.json();
                        throw new Error(errorData.detail || `HTTP ${response.status}`);
                    }
                    
                    const result = await response.json();
                    
                    if (result.success) {
                        if (result.emails_found === 0) {
                            addEmailLog('📭 No new unread emails found', 'info');
                        } else {
                            addEmailLog(`📬 Found ${result.emails_found} new emails`, 'stage');
                            
                            if (result.results) {
                                result.results.forEach(r => {
                                    addEmailLog(`   📄 ${r.invoice_id} from ${r.from} - ${r.status}`, 'tool');
                                });
                            }
                        }
                        
                        loadIMAPStatus();
                        loadProcessedEmails();
                        updatePendingCount();
                    } else {
                        addEmailLog(`❌ Error: ${result.detail || 'Check failed'}`, 'error');
                    }
                } catch (error) {
                    addEmailLog(`❌ Error: ${error.message}`, 'error');
                    alert(`Check failed: ${error.message}`);
                } finally {
                    btn.innerHTML = originalText;
                    btn.disabled = false;
                }
            }
            
            // Load IMAP status
            async function loadIMAPStatus() {
                try {
                    const response = await fetch(`${API_BASE}/email/imap/status`);
                    const data = await response.json();
                    
                    document.getElementById('imap-status-text').textContent = data.configured ? 'Connected' : 'Not Configured';
                    document.getElementById('imap-status-text').style.color = data.configured ? 'var(--success)' : 'var(--text-secondary)';
                    
                    document.getElementById('imap-polling-text').textContent = data.running ? 'Running' : 'Stopped';
                    document.getElementById('imap-polling-text').style.color = data.running ? 'var(--success)' : 'var(--text-secondary)';
                    
                    document.getElementById('imap-last-check').textContent = data.last_check ? new Date(data.last_check).toLocaleString() : '-';
                    document.getElementById('imap-emails-count').textContent = data.emails_processed || 0;
                    
                    document.getElementById('imap-start-btn').disabled = !data.configured || data.running;
                    document.getElementById('imap-stop-btn').disabled = !data.running;
                } catch (error) {
                    console.error('Failed to load IMAP status:', error);
                }
            }
            
            // Initialize
            loadWorkflowConfig();
            loadPendingReviews();
            loadIMAPStatus();
            loadActivityLogs();  // Load unified logs on startup
        </script>
    </body>
    </html>
    """
    return html_content


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "timestamp": datetime.utcnow().isoformat()}


@app.get("/workflow/config")
async def get_workflow_config():
    """Get the workflow configuration"""
    try:
        config = load_workflow_config()
        return {"success": True, "config": config}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/workflow/config-summary")
async def get_workflow_config_summary():
    """
    Get summary of workflow configuration and where each value is used.
    Shows how workflow.json drives the application behavior.
    """
    global workflow_runner
    
    if not workflow_runner:
        raise HTTPException(status_code=500, detail="Workflow not initialized")
    
    config_summary = workflow_runner.get_config_summary()
    
    return {
        "success": True,
        "config_source": "workflow.json",
        "summary": config_summary,
        "usage_map": {
            "match_threshold": {
                "value": config_summary.get("match_threshold"),
                "used_in": ["MATCH_TWO_WAY node", "CHECKPOINT_HITL reason", "route_after_match function"],
                "description": "Score threshold for automatic approval vs HITL routing"
            },
            "tolerance_pct": {
                "value": config_summary.get("tolerance_pct"),
                "used_in": ["MATCH_TWO_WAY node", "compute_match_score MCP ability"],
                "description": "Allowed percentage difference between invoice and PO amounts"
            },
            "stages": {
                "value": config_summary.get("stages"),
                "used_in": ["DynamicWorkflowBuilder.build()", "Graph node registration"],
                "description": "List of workflow stages - dynamically builds LangGraph from this"
            },
            "bigtool_pools": {
                "value": config_summary.get("bigtool_pools"),
                "used_in": ["Bigtool.select_tool()", "Each stage's tool selection"],
                "description": "Available tool pools for dynamic tool selection"
            }
        },
        "dynamic_build_flow": [
            "1. WorkflowConfig loads workflow.json",
            "2. DynamicWorkflowBuilder parses stages array",
            "3. For each stage, node function is mapped from registry",
            "4. Edges are built based on stage order + conditional routes",
            "5. Config values (threshold, tolerance) are injected into nodes",
            "6. Graph is compiled and ready for execution"
        ]
    }


@app.get("/workflow/visualization")
async def get_workflow_visualization():
    """Get workflow visualization"""
    return {
        "visualization": workflow_runner.get_workflow_visualization() if workflow_runner else "Not initialized"
    }


# Store for tracking background jobs
_active_jobs: Dict[str, Dict[str, Any]] = {}
_jobs_lock = threading.Lock()

def run_workflow_background(job_id: str, invoice_dict: Dict[str, Any], invoice_id: str):
    """Run workflow in background thread with real-time event emission"""
    global workflow_runner
    
    try:
        # Start event streaming for this job
        event_stream.start_job(job_id, invoice_id, {
            "amount": invoice_dict.get("amount"),
            "vendor": invoice_dict.get("vendor_name")
        })
        
        # Small delay to ensure SSE connection is ready
        import time
        time.sleep(0.1)
        
        # Run the workflow (this will emit events from nodes.py)
        result = workflow_runner.run(invoice_dict)
        
        # Log the result
        status = result.get('workflow_status', 'UNKNOWN')
        
        # End event streaming
        event_stream.end_job(job_id, status, {
            "completed_stages": result.get('completed_stages', []),
            "match_score": result.get('match_score')
        })
        
        # Update job status
        with _jobs_lock:
            _active_jobs[job_id] = {
                "status": status,
                "result": result,
                "completed_at": datetime.utcnow().isoformat()
            }
        
        if status == "COMPLETED":
            add_activity_log(
                f"✅ Workflow completed for {invoice_id}",
                log_type="success",
                source="manual",
                invoice_id=invoice_id
            )
        elif status == "PAUSED":
            add_activity_log(
                f"⏸️ Workflow paused for human review: {invoice_id}",
                log_type="warning",
                source="manual",
                invoice_id=invoice_id
            )
            
    except Exception as e:
        logger.error(f"Background workflow error: {e}")
        with _jobs_lock:
            _active_jobs[job_id] = {
                "status": "FAILED",
                "error": str(e),
                "completed_at": datetime.utcnow().isoformat()
            }
        event_stream.end_job(job_id, "FAILED", {"error": str(e)})


@app.post("/workflow/process", response_model=WorkflowResponse)
async def process_invoice(payload: InvoicePayload, background_tasks: BackgroundTasks):
    """
    Process an invoice through the workflow.
    
    This will run the invoice through all stages until completion
    or until it pauses for human review.
    
    Real-time progress is streamed via SSE at /events/stream
    """
    global workflow_runner
    
    if not workflow_runner:
        workflow_runner = InvoiceWorkflowRunner(use_checkpointing=False)
    
    try:
        # Clear previous tool selections for clean demo
        bigtool.clear_log()
        
        # Convert Pydantic model to dict
        invoice_dict = payload.model_dump()
        
        # Generate job ID for event tracking
        job_id = f"JOB-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}-{payload.invoice_id}"
        
        # Initialize job tracking
        with _jobs_lock:
            _active_jobs[job_id] = {
                "status": "RUNNING",
                "started_at": datetime.utcnow().isoformat()
            }
        
        # Log the start of processing
        add_activity_log(
            f"🚀 Starting workflow for invoice {payload.invoice_id}",
            log_type="stage",
            source="manual",
            invoice_id=payload.invoice_id,
            metadata={"amount": payload.amount, "vendor": payload.vendor_name}
        )
        
        # Run the workflow in background for real-time SSE updates
        import concurrent.futures
        executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        executor.submit(run_workflow_background, job_id, invoice_dict, payload.invoice_id)
        
        # Wait a moment for workflow to start and emit initial events
        await asyncio.sleep(0.2)
        
        # Poll for completion (with timeout)
        max_wait = 60  # 60 seconds max
        poll_interval = 0.3  # 300ms
        elapsed = 0
        
        result = None
        while elapsed < max_wait:
            await asyncio.sleep(poll_interval)
            elapsed += poll_interval
            
            with _jobs_lock:
                job_info = _active_jobs.get(job_id, {})
                if job_info.get("status") in ["COMPLETED", "PAUSED", "FAILED"]:
                    result = job_info.get("result", {})
                    result["job_id"] = job_id
                    result["workflow_status"] = job_info.get("status")
                    break
        
        if result is None:
            # Timeout - check one more time
            with _jobs_lock:
                job_info = _active_jobs.get(job_id, {})
                result = job_info.get("result", {"workflow_status": "TIMEOUT"})
                result["job_id"] = job_id
        
        status = result.get('workflow_status', 'UNKNOWN')
        
        return WorkflowResponse(
            success=True,
            message=f"Workflow status: {status}",
            data=result
        )
        
    except Exception as e:
        add_activity_log(
            f"❌ Error processing {payload.invoice_id}: {str(e)}",
            log_type="error",
            source="manual",
            invoice_id=payload.invoice_id
        )
        logger.error(f"Error processing invoice: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/workflow/resume", response_model=WorkflowResponse)
async def resume_workflow(request: HumanDecisionRequest):
    """Resume workflow after human decision"""
    global workflow_runner
    
    if not workflow_runner:
        workflow_runner = InvoiceWorkflowRunner(use_checkpointing=False)
    
    try:
        result = workflow_runner.resume(
            checkpoint_id=request.checkpoint_id,
            decision=request.decision,
            reviewer_id=request.reviewer_id,
            notes=request.notes
        )
        
        return WorkflowResponse(
            success=True,
            message=f"Workflow resumed. Status: {result.get('workflow_status', 'UNKNOWN')}",
            data=result
        )
        
    except Exception as e:
        logger.error(f"Error resuming workflow: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/workflow/job/{job_id}")
async def get_job_status(job_id: str):
    """Get status of a background job"""
    with _jobs_lock:
        job_info = _active_jobs.get(job_id)
    
    if not job_info:
        raise HTTPException(status_code=404, detail=f"Job not found: {job_id}")
    
    return {
        "job_id": job_id,
        "status": job_info.get("status"),
        "result": job_info.get("result"),
        "started_at": job_info.get("started_at"),
        "completed_at": job_info.get("completed_at"),
        "error": job_info.get("error")
    }


@app.get("/workflow/jobs")
async def list_jobs(limit: int = 10):
    """List recent jobs"""
    with _jobs_lock:
        jobs = list(_active_jobs.items())[-limit:]
    
    return {
        "jobs": [
            {
                "job_id": job_id,
                "status": info.get("status"),
                "started_at": info.get("started_at"),
                "completed_at": info.get("completed_at")
            }
            for job_id, info in jobs
        ]
    }

# =============================================================================
# Server-Sent Events (SSE) for Real-Time Stage Progress
# =============================================================================

@app.get("/events/stream")
async def event_stream_sse():
    """
    SSE endpoint for real-time workflow event streaming.
    Clients can connect to this endpoint to receive live updates
    as invoices are processed through stages.
    """
    async def generate():
        queue = await event_stream.subscribe()
        try:
            while True:
                try:
                    # Wait for event with timeout
                    event = await asyncio.wait_for(queue.get(), timeout=30.0)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    # Send keepalive
                    yield f": keepalive\n\n"
        except asyncio.CancelledError:
            pass
        finally:
            event_stream.unsubscribe(queue)
    
    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no"
        }
    )


@app.get("/events/recent")
async def get_recent_events(limit: int = 50, job_id: str = None):
    """Get recent events, optionally filtered by job_id"""
    events = event_stream.get_recent_events(limit=limit, job_id=job_id)
    return {"events": events, "count": len(events)}


@app.delete("/events")
async def clear_events():
    """Clear all events"""
    event_stream.clear_events()
    return {"success": True, "message": "Events cleared"}


# =============================================================================
# Human Review API Endpoints (as per contract)
# =============================================================================

@app.get("/human-review/pending")
async def list_pending_reviews():
    """
    List all pending human reviews.
    Contract: GET /human-review/pending
    """
    try:
        items = db.get_pending_reviews()
        return {"items": items}
    except Exception as e:
        logger.error(f"Error listing pending reviews: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/human-review/decision")
async def submit_human_decision(request: HumanDecisionRequest):
    """
    Submit a human review decision.
    Contract: POST /human-review/decision
    
    Also sends email notification to the original sender (if email triggered).
    """
    try:
        if request.decision not in ["ACCEPT", "REJECT"]:
            raise HTTPException(
                status_code=400, 
                detail="Decision must be 'ACCEPT' or 'REJECT'"
            )
        
        # Get invoice_id from checkpoint before submitting decision
        checkpoint = db.get_checkpoint(request.checkpoint_id)
        invoice_id = checkpoint.get("invoice_id") if checkpoint else None
        
        result = db.submit_decision(
            checkpoint_id=request.checkpoint_id,
            decision=request.decision,
            reviewer_id=request.reviewer_id,
            notes=request.notes
        )
        
        # Send email notification if this was an email-triggered invoice
        if invoice_id:
            try:
                from email_trigger import email_trigger_service
                await email_trigger_service.notify_review_completed(
                    invoice_id=invoice_id,
                    decision=request.decision,
                    reviewer_id=request.reviewer_id
                )
            except Exception as e:
                logger.warning(f"Could not send review notification email: {e}")
        
        return {
            "resume_token": result.get("resume_token"),
            "next_stage": result.get("next_stage")
        }
        
    except Exception as e:
        logger.error(f"Error submitting decision: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/human-review/{checkpoint_id}")
async def get_review_details(checkpoint_id: str):
    """Get details for a specific review"""
    try:
        checkpoint = db.get_checkpoint(checkpoint_id)
        if not checkpoint:
            raise HTTPException(status_code=404, detail="Checkpoint not found")
        return checkpoint
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Error getting review details: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


# =============================================================================
# Bigtool Endpoints
# =============================================================================

@app.get("/bigtool/selections")
async def get_bigtool_selections():
    """Get all tool selections made by Bigtool"""
    return {"selections": get_tool_selections()}


@app.get("/bigtool/pools")
async def get_bigtool_pools():
    """Get available tool pools"""
    return {"pools": bigtool.TOOL_POOLS}


# =============================================================================
# Audit & Logging Endpoints
# =============================================================================

@app.get("/audit/log")
async def get_audit_log(invoice_id: Optional[str] = None):
    """Get audit log entries"""
    try:
        entries = db.get_audit_log(invoice_id)
        return {"entries": entries}
    except Exception as e:
        logger.error(f"Error getting audit log: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/activity/logs")
async def get_activity_logs_endpoint(
    limit: int = 100,
    source: Optional[str] = None,
    invoice_id: Optional[str] = None
):
    """
    Get unified activity logs from all sources.
    
    Args:
        limit: Maximum number of entries to return (default 100)
        source: Filter by source (manual, email, api, system)
        invoice_id: Filter by invoice ID
    
    Returns:
        List of activity log entries (newest first)
    """
    logs = get_activity_logs(limit=limit, source=source, invoice_id=invoice_id)
    return {"logs": logs, "count": len(logs)}


@app.delete("/activity/logs")
async def clear_activity_logs_endpoint():
    """Clear all activity logs."""
    clear_activity_logs()
    return {"success": True, "message": "Activity logs cleared"}


# =============================================================================
# Mock ERP Endpoints (View ERP Data)
# =============================================================================

@app.get("/erp/vendors")
async def get_erp_vendors():
    """Get all vendors from Mock ERP"""
    try:
        from mock_erp import mock_erp
        conn = mock_erp._get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM erp_vendors")
        rows = cursor.fetchall()
        conn.close()
        return {"vendors": [dict(row) for row in rows]}
    except Exception as e:
        logger.error(f"Error getting vendors: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/erp/purchase-orders")
async def get_erp_purchase_orders():
    """Get all Purchase Orders from Mock ERP"""
    try:
        from mock_erp import mock_erp
        conn = mock_erp._get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM erp_purchase_orders ORDER BY created_date DESC")
        rows = cursor.fetchall()
        conn.close()
        
        pos = []
        for row in rows:
            po = dict(row)
            if po.get('line_items'):
                import json
                po['line_items'] = json.loads(po['line_items'])
            pos.append(po)
        
        return {"purchase_orders": pos}
    except Exception as e:
        logger.error(f"Error getting POs: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/erp/journal-entries")
async def get_erp_journal_entries(invoice_id: Optional[str] = None):
    """Get Journal Entries from Mock ERP"""
    try:
        from mock_erp import mock_erp
        conn = mock_erp._get_connection()
        cursor = conn.cursor()
        
        if invoice_id:
            cursor.execute("SELECT * FROM erp_journal_entries WHERE invoice_id = ? ORDER BY entry_date DESC", (invoice_id,))
        else:
            cursor.execute("SELECT * FROM erp_journal_entries ORDER BY entry_date DESC LIMIT 50")
        
        rows = cursor.fetchall()
        conn.close()
        return {"journal_entries": [dict(row) for row in rows]}
    except Exception as e:
        logger.error(f"Error getting journal entries: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/erp/payments")
async def get_erp_payments():
    """Get Scheduled Payments from Mock ERP"""
    try:
        from mock_erp import mock_erp
        payments = mock_erp.get_scheduled_payments()
        return {"payments": payments}
    except Exception as e:
        logger.error(f"Error getting payments: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/erp/accounts-payable")
async def get_erp_accounts_payable():
    """Get Accounts Payable from Mock ERP"""
    try:
        from mock_erp import mock_erp
        conn = mock_erp._get_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT * FROM erp_accounts_payable ORDER BY created_at DESC")
        rows = cursor.fetchall()
        conn.close()
        return {"accounts_payable": [dict(row) for row in rows]}
    except Exception as e:
        logger.error(f"Error getting AP: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/erp/transaction-summary/{invoice_id}")
async def get_erp_transaction_summary(invoice_id: str):
    """Get complete transaction summary for an invoice"""
    try:
        from mock_erp import mock_erp
        summary = mock_erp.get_transaction_summary(invoice_id)
        return {"summary": summary}
    except Exception as e:
        logger.error(f"Error getting transaction summary: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))


# =============================================================================
# Email Trigger Endpoints
# =============================================================================

class EmailWebhookPayload(BaseModel):
    """Payload for incoming email webhook"""
    from_email: str = ""
    sender: str = ""
    to: str = ""
    subject: str = ""
    text: str = ""
    html: str = ""
    attachments: List[Dict[str, Any]] = []
    # Additional fields for different email providers
    body: str = ""
    from_name: str = ""


class TestEmailPayload(BaseModel):
    """Payload for testing email trigger"""
    sender_email: str
    sender_name: str = ""
    subject: str = "Invoice Submission"
    body: str = ""
    invoice_id: str = ""
    vendor_name: str = ""
    amount: float = 0


@app.post("/webhook/email")
async def email_webhook(payload: EmailWebhookPayload, background_tasks: BackgroundTasks):
    """
    Webhook endpoint for incoming emails.
    
    This endpoint receives emails from services like:
    - Resend Inbound
    - SendGrid Inbound Parse
    - Mailgun Routes
    - Postmark Inbound
    
    When an email is received:
    1. Parse the email for invoice data
    2. Auto-trigger the invoice processing workflow
    3. Send notification emails based on result
    """
    from email_trigger import email_trigger_service
    
    logger.info("📧 Received email webhook")
    
    # Convert payload to dict
    email_data = {
        "from": payload.from_email or payload.sender,
        "sender": payload.sender or payload.from_email,
        "to": payload.to,
        "subject": payload.subject,
        "text": payload.text or payload.body,
        "body": payload.body or payload.text,
        "html": payload.html,
        "attachments": payload.attachments
    }
    
    # Process in background to return quickly to webhook
    async def process_email():
        result = await email_trigger_service.process_incoming_email(
            email_data, 
            base_url="http://localhost:8000"
        )
        logger.info(f"📧 Email processing result: {result}")
    
    background_tasks.add_task(asyncio.create_task, process_email())
    
    # Return immediately (webhook best practice)
    return {"status": "received", "message": "Email queued for processing"}


@app.post("/email/trigger-test")
async def test_email_trigger(payload: TestEmailPayload):
    """
    Test endpoint to simulate an incoming invoice email.
    
    Use this to test the email trigger flow without setting up actual email webhooks.
    """
    from email_trigger import email_trigger_service
    
    logger.info(f"📧 Test email trigger from: {payload.sender_email}")
    
    # Build test email body if not provided
    body = payload.body
    if not body:
        body = f"""
        Invoice Submission
        
        Invoice #: {payload.invoice_id or 'AUTO-GENERATED'}
        Vendor: {payload.vendor_name or 'Test Vendor'}
        Amount: ${payload.amount or 15000}
        
        Please process this invoice.
        
        Regards,
        {payload.sender_name or 'Test User'}
        """
    
    # Build email data
    email_data = {
        "from": f"{payload.sender_name} <{payload.sender_email}>",
        "sender": payload.sender_email,
        "subject": payload.subject,
        "text": body,
        "body": body,
        "attachments": []
    }
    
    # Process the email
    result = await email_trigger_service.process_incoming_email(
        email_data,
        base_url="http://localhost:8000"
    )
    
    return {
        "success": result.get("success", False),
        "message": result.get("message", ""),
        "invoice_id": result.get("invoice_id"),
        "status": result.get("status"),
        "email_sent": result.get("email_sent"),
        "checkpoint_id": result.get("checkpoint_id")
    }


@app.get("/email/processed")
async def get_processed_emails():
    """Get list of emails that have been processed"""
    from email_trigger import email_trigger_service
    
    return {
        "processed_emails": email_trigger_service.processed_emails,
        "total": len(email_trigger_service.processed_emails)
    }


@app.post("/email/notify-review-complete")
async def notify_review_complete(invoice_id: str, decision: str, reviewer_id: str):
    """
    Send notification email when a review is completed.
    Called after human review decision.
    """
    from email_trigger import email_trigger_service
    
    success = await email_trigger_service.notify_review_completed(
        invoice_id=invoice_id,
        decision=decision,
        reviewer_id=reviewer_id
    )
    
    return {"success": success, "message": "Notification sent" if success else "No email found for invoice"}


# =============================================================================
# IMAP Email Receiver Endpoints
# =============================================================================

class IMAPConfigRequest(BaseModel):
    """IMAP configuration request"""
    provider: str = "gmail"  # gmail, outlook, yahoo, custom
    email: str
    password: str
    host: str = ""  # Only for custom provider
    port: int = 993
    folder: str = "INBOX"


# Store for IMAP status
imap_polling_task = None
imap_status = {
    "configured": False,
    "running": False,
    "email": None,
    "provider": None,
    "last_check": None,
    "emails_processed": 0
}


@app.post("/email/imap/configure")
async def configure_imap(config: IMAPConfigRequest):
    """
    Configure IMAP email receiver.
    
    This sets up the system to poll an email inbox for incoming invoices.
    
    Providers:
    - gmail: Uses imap.gmail.com (requires App Password)
    - outlook: Uses outlook.office365.com
    - yahoo: Uses imap.mail.yahoo.com
    - custom: Use your own IMAP host
    """
    from email_receiver import email_receiver_service
    
    try:
        if config.provider == "custom" and not config.host:
            raise HTTPException(status_code=400, detail="Host required for custom provider")
        
        email_receiver_service.configure_imap(
            provider=config.provider if config.provider != "custom" else None,
            host=config.host if config.provider == "custom" else None,
            email_address=config.email,
            password=config.password,
            folder=config.folder
        )
        
        # Test connection
        if email_receiver_service.imap_receiver.connect():
            email_receiver_service.imap_receiver.disconnect()
            
            imap_status["configured"] = True
            imap_status["email"] = config.email
            imap_status["provider"] = config.provider
            
            return {
                "success": True,
                "message": f"IMAP configured successfully for {config.email}",
                "provider": config.provider
            }
        else:
            raise HTTPException(status_code=400, detail="Failed to connect to IMAP server. Check credentials.")
            
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"IMAP configuration error: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/email/imap/start")
async def start_imap_polling(background_tasks: BackgroundTasks, interval: int = 30):
    """
    Start polling for emails.
    
    Args:
        interval: Check interval in seconds (default 30)
    """
    global imap_polling_task
    from email_receiver import email_receiver_service
    
    logger.info(f"📧 IMAP Start Polling requested...")
    logger.info(f"   Configured: {imap_status['configured']}")
    logger.info(f"   Running: {imap_status['running']}")
    
    if not imap_status["configured"]:
        logger.error("❌ IMAP not configured!")
        raise HTTPException(status_code=400, detail="IMAP not configured. Call /email/imap/configure first.")
    
    if imap_status["running"]:
        logger.info("⏩ Already polling")
        return {"success": True, "message": "Already polling"}
    
    # Set running status IMMEDIATELY (before async task)
    imap_status["running"] = True
    
    async def poll_emails():
        global imap_status
        
        try:
            logger.info(f"🚀 Starting email polling loop...")
            await email_receiver_service.start(interval_seconds=interval)
        except asyncio.CancelledError:
            logger.info("📧 Polling cancelled")
        except Exception as e:
            logger.error(f"❌ Polling error: {e}")
            import traceback
            traceback.print_exc()
        finally:
            imap_status["running"] = False
            logger.info("📧 Polling stopped")
    
    # Start polling in background
    imap_polling_task = asyncio.create_task(poll_emails())
    
    logger.info(f"✅ Polling started for {imap_status['email']} every {interval}s")
    
    return {
        "success": True,
        "message": f"Started polling {imap_status['email']} every {interval}s"
    }


@app.post("/email/imap/stop")
async def stop_imap_polling():
    """Stop polling for emails"""
    global imap_polling_task
    from email_receiver import email_receiver_service
    
    email_receiver_service.stop()
    
    if imap_polling_task:
        imap_polling_task.cancel()
        imap_polling_task = None
    
    imap_status["running"] = False
    
    return {"success": True, "message": "Polling stopped"}


@app.get("/email/imap/status")
async def get_imap_status():
    """Get current IMAP polling status"""
    return {
        "configured": imap_status["configured"],
        "running": imap_status["running"],
        "email": imap_status["email"],
        "provider": imap_status["provider"],
        "last_check": imap_status["last_check"],
        "emails_processed": imap_status["emails_processed"]
    }


@app.post("/email/imap/check-now")
async def check_emails_now():
    """Manually check for new emails once"""
    from email_receiver import email_receiver_service
    
    if not imap_status["configured"]:
        raise HTTPException(status_code=400, detail="IMAP not configured")
    
    try:
        receiver = email_receiver_service.imap_receiver
        
        if not receiver.connect():
            raise HTTPException(status_code=500, detail="Failed to connect to IMAP")
        
        emails = receiver.fetch_unread_emails(limit=5)
        
        results = []
        for email_msg in emails:
            # Process each email
            result = await email_receiver_service.process_email_to_invoice(email_msg)
            receiver.mark_as_processed(email_msg)
            
            results.append({
                "from": email_msg.from_email,
                "subject": email_msg.subject,
                "invoice_id": result.get("invoice_id"),
                "status": result.get("status")
            })
            
            imap_status["emails_processed"] += 1
        
        receiver.disconnect()
        imap_status["last_check"] = datetime.now().isoformat()
        
        return {
            "success": True,
            "emails_found": len(emails),
            "results": results
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Check emails error: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# =============================================================================
# Run the application
# =============================================================================

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
