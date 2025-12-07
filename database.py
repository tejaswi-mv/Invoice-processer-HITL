"""
Database Module - Checkpoint Persistence
Handles storing and retrieving workflow checkpoints for HITL.
"""

import sqlite3
import json
import logging
from typing import Dict, Any, List, Optional
from datetime import datetime
from contextlib import contextmanager

logger = logging.getLogger(__name__)

DATABASE_PATH = "demo.db"


def init_database():
    """Initialize the database with required tables"""
    conn = sqlite3.connect(DATABASE_PATH)
    cursor = conn.cursor()
    
    # Checkpoints table for HITL
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS checkpoints (
            checkpoint_id TEXT PRIMARY KEY,
            invoice_id TEXT NOT NULL,
            vendor_name TEXT,
            amount REAL,
            state_blob TEXT NOT NULL,
            status TEXT DEFAULT 'PENDING',
            reason_for_hold TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT,
            reviewer_id TEXT,
            reviewer_notes TEXT,
            decision TEXT
        )
    """)
    
    # Human review queue
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS human_review_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            checkpoint_id TEXT NOT NULL,
            invoice_id TEXT NOT NULL,
            vendor_name TEXT,
            amount REAL,
            reason_for_hold TEXT,
            review_url TEXT,
            created_at TEXT NOT NULL,
            status TEXT DEFAULT 'PENDING',
            FOREIGN KEY (checkpoint_id) REFERENCES checkpoints(checkpoint_id)
        )
    """)
    
    # Audit log
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS audit_log (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            invoice_id TEXT,
            checkpoint_id TEXT,
            action TEXT NOT NULL,
            actor TEXT,
            details TEXT,
            timestamp TEXT NOT NULL
        )
    """)
    
    # Completed workflows
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS completed_workflows (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            invoice_id TEXT NOT NULL,
            final_status TEXT NOT NULL,
            final_payload TEXT,
            completed_at TEXT NOT NULL
        )
    """)
    
    conn.commit()
    conn.close()
    logger.info("✅ Database initialized successfully")


@contextmanager
def get_db_connection():
    """Context manager for database connections"""
    conn = sqlite3.connect(DATABASE_PATH)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def save_checkpoint(
    checkpoint_id: str,
    invoice_id: str,
    vendor_name: str,
    amount: float,
    state: Dict[str, Any],
    reason: str
) -> Dict[str, Any]:
    """Save a workflow checkpoint for human review"""
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        now = datetime.utcnow().isoformat()
        state_blob = json.dumps(state, default=str)
        review_url = f"/human-review/{checkpoint_id}"
        
        # Insert checkpoint
        cursor.execute("""
            INSERT INTO checkpoints 
            (checkpoint_id, invoice_id, vendor_name, amount, state_blob, status, reason_for_hold, created_at)
            VALUES (?, ?, ?, ?, ?, 'PENDING', ?, ?)
        """, (checkpoint_id, invoice_id, vendor_name, amount, state_blob, reason, now))
        
        # Add to review queue
        cursor.execute("""
            INSERT INTO human_review_queue
            (checkpoint_id, invoice_id, vendor_name, amount, reason_for_hold, review_url, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (checkpoint_id, invoice_id, vendor_name, amount, reason, review_url, now))
        
        # Audit log
        cursor.execute("""
            INSERT INTO audit_log (invoice_id, checkpoint_id, action, actor, details, timestamp)
            VALUES (?, ?, 'CHECKPOINT_CREATED', 'SYSTEM', ?, ?)
        """, (invoice_id, checkpoint_id, json.dumps({"reason": reason}), now))
        
        conn.commit()
        
    logger.info(f"💾 Checkpoint saved: {checkpoint_id}")
    
    return {
        "checkpoint_id": checkpoint_id,
        "review_url": review_url,
        "created_at": now
    }


def get_checkpoint(checkpoint_id: str) -> Optional[Dict[str, Any]]:
    """Retrieve a checkpoint by ID"""
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT * FROM checkpoints WHERE checkpoint_id = ?
        """, (checkpoint_id,))
        
        row = cursor.fetchone()
        if row:
            return {
                "checkpoint_id": row["checkpoint_id"],
                "invoice_id": row["invoice_id"],
                "vendor_name": row["vendor_name"],
                "amount": row["amount"],
                "state": json.loads(row["state_blob"]),
                "status": row["status"],
                "reason_for_hold": row["reason_for_hold"],
                "created_at": row["created_at"],
                "updated_at": row["updated_at"],
                "reviewer_id": row["reviewer_id"],
                "reviewer_notes": row["reviewer_notes"],
                "decision": row["decision"]
            }
    
    return None


def get_pending_reviews() -> List[Dict[str, Any]]:
    """Get all pending human reviews"""
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute("""
            SELECT * FROM human_review_queue 
            WHERE status = 'PENDING'
            ORDER BY created_at DESC
        """)
        
        rows = cursor.fetchall()
        return [{
            "checkpoint_id": row["checkpoint_id"],
            "invoice_id": row["invoice_id"],
            "vendor_name": row["vendor_name"],
            "amount": row["amount"],
            "reason_for_hold": row["reason_for_hold"],
            "review_url": row["review_url"],
            "created_at": row["created_at"]
        } for row in rows]


def submit_decision(
    checkpoint_id: str,
    decision: str,
    reviewer_id: str,
    notes: str = ""
) -> Dict[str, Any]:
    """Submit a human review decision"""
    
    now = datetime.utcnow().isoformat()
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        
        # Update checkpoint
        cursor.execute("""
            UPDATE checkpoints 
            SET status = ?, decision = ?, reviewer_id = ?, reviewer_notes = ?, updated_at = ?
            WHERE checkpoint_id = ?
        """, (decision, decision, reviewer_id, notes, now, checkpoint_id))
        
        # Update queue
        cursor.execute("""
            UPDATE human_review_queue
            SET status = ?
            WHERE checkpoint_id = ?
        """, (decision, checkpoint_id))
        
        # Get the checkpoint for invoice_id
        cursor.execute("SELECT invoice_id FROM checkpoints WHERE checkpoint_id = ?", (checkpoint_id,))
        row = cursor.fetchone()
        invoice_id = row["invoice_id"] if row else "unknown"
        
        # Audit log
        cursor.execute("""
            INSERT INTO audit_log (invoice_id, checkpoint_id, action, actor, details, timestamp)
            VALUES (?, ?, ?, ?, ?, ?)
        """, (invoice_id, checkpoint_id, f'DECISION_{decision}', reviewer_id, json.dumps({"notes": notes}), now))
        
        conn.commit()
    
    logger.info(f"✅ Decision submitted: {checkpoint_id} -> {decision}")
    
    # Determine next stage
    if decision.upper() == "ACCEPT":
        next_stage = "RECONCILE"
        resume_token = f"RESUME-{checkpoint_id}-{now}"
    else:
        next_stage = "MANUAL_HANDOFF"
        resume_token = None
    
    return {
        "checkpoint_id": checkpoint_id,
        "decision": decision,
        "next_stage": next_stage,
        "resume_token": resume_token,
        "timestamp": now
    }


def save_completed_workflow(invoice_id: str, status: str, final_payload: Dict[str, Any]):
    """Save a completed workflow"""
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        now = datetime.utcnow().isoformat()
        
        cursor.execute("""
            INSERT INTO completed_workflows (invoice_id, final_status, final_payload, completed_at)
            VALUES (?, ?, ?, ?)
        """, (invoice_id, status, json.dumps(final_payload, default=str), now))
        
        cursor.execute("""
            INSERT INTO audit_log (invoice_id, action, actor, details, timestamp)
            VALUES (?, 'WORKFLOW_COMPLETED', 'SYSTEM', ?, ?)
        """, (invoice_id, json.dumps({"status": status}), now))
        
        conn.commit()
    
    logger.info(f"✅ Workflow completed: {invoice_id} -> {status}")


def get_audit_log(invoice_id: Optional[str] = None) -> List[Dict[str, Any]]:
    """Get audit log entries"""
    
    with get_db_connection() as conn:
        cursor = conn.cursor()
        
        if invoice_id:
            cursor.execute("""
                SELECT * FROM audit_log WHERE invoice_id = ? ORDER BY timestamp DESC
            """, (invoice_id,))
        else:
            cursor.execute("SELECT * FROM audit_log ORDER BY timestamp DESC LIMIT 100")
        
        rows = cursor.fetchall()
        return [{
            "id": row["id"],
            "invoice_id": row["invoice_id"],
            "checkpoint_id": row["checkpoint_id"],
            "action": row["action"],
            "actor": row["actor"],
            "details": json.loads(row["details"]) if row["details"] else {},
            "timestamp": row["timestamp"]
        } for row in rows]


# Initialize database on module import
init_database()
