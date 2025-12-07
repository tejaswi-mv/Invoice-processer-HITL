"""
Real-time Event Streaming for Invoice Processing
Provides SSE (Server-Sent Events) for live stage progress updates.
"""

import asyncio
import json
import logging
from typing import Dict, Any, List, Optional
from datetime import datetime
from collections import deque
import threading

logger = logging.getLogger(__name__)


class EventStream:
    """
    Manages real-time event streaming for workflow execution.
    Supports multiple concurrent listeners via SSE.
    """
    
    def __init__(self, max_events: int = 1000):
        self._events: deque = deque(maxlen=max_events)
        self._listeners: List[asyncio.Queue] = []
        self._lock = threading.Lock()
        self._current_job_id: Optional[str] = None
        
    def start_job(self, job_id: str, invoice_id: str, metadata: Dict[str, Any] = None):
        """Start a new processing job"""
        self._current_job_id = job_id
        self.emit({
            "type": "job_start",
            "job_id": job_id,
            "invoice_id": invoice_id,
            "timestamp": datetime.utcnow().isoformat(),
            "metadata": metadata or {}
        })
        
    def end_job(self, job_id: str, status: str, result: Dict[str, Any] = None):
        """End the current processing job"""
        self.emit({
            "type": "job_end",
            "job_id": job_id,
            "status": status,
            "timestamp": datetime.utcnow().isoformat(),
            "result": result or {}
        })
        self._current_job_id = None
        
    def emit_stage_start(self, stage: str, mode: str = "deterministic", 
                         description: str = "", job_id: str = None):
        """Emit stage start event"""
        self.emit({
            "type": "stage_start",
            "stage": stage,
            "mode": mode,
            "description": description,
            "job_id": job_id or self._current_job_id,
            "timestamp": datetime.utcnow().isoformat()
        })
        
    def emit_stage_end(self, stage: str, status: str = "success", 
                       duration_ms: int = 0, details: Dict[str, Any] = None,
                       job_id: str = None):
        """Emit stage completion event"""
        self.emit({
            "type": "stage_end",
            "stage": stage,
            "status": status,
            "duration_ms": duration_ms,
            "details": details or {},
            "job_id": job_id or self._current_job_id,
            "timestamp": datetime.utcnow().isoformat()
        })
        
    def emit_tool_selection(self, capability: str, tool: str, 
                            server: str = "", reason: str = "",
                            job_id: str = None):
        """Emit BigTool tool selection event"""
        self.emit({
            "type": "tool_selection",
            "capability": capability,
            "tool": tool,
            "mcp_server": server,
            "reason": reason,
            "job_id": job_id or self._current_job_id,
            "timestamp": datetime.utcnow().isoformat()
        })
        
    def emit_mcp_call(self, server: str, ability: str, 
                      status: str = "calling", result: Any = None,
                      job_id: str = None):
        """Emit MCP client call event"""
        self.emit({
            "type": "mcp_call",
            "server": server,
            "ability": ability,
            "status": status,
            "result": result,
            "job_id": job_id or self._current_job_id,
            "timestamp": datetime.utcnow().isoformat()
        })
        
    def emit_checkpoint(self, checkpoint_id: str, reason: str,
                        invoice_id: str = "", job_id: str = None):
        """Emit HITL checkpoint event"""
        self.emit({
            "type": "checkpoint",
            "checkpoint_id": checkpoint_id,
            "reason": reason,
            "invoice_id": invoice_id,
            "job_id": job_id or self._current_job_id,
            "timestamp": datetime.utcnow().isoformat()
        })
        
    def emit_log(self, message: str, level: str = "info", 
                 stage: str = "", job_id: str = None):
        """Emit general log message"""
        self.emit({
            "type": "log",
            "message": message,
            "level": level,
            "stage": stage,
            "job_id": job_id or self._current_job_id,
            "timestamp": datetime.utcnow().isoformat()
        })
        
    def emit(self, event: Dict[str, Any]):
        """Emit an event to all listeners"""
        with self._lock:
            self._events.append(event)
            # Notify all listeners
            for queue in self._listeners:
                try:
                    queue.put_nowait(event)
                except asyncio.QueueFull:
                    pass  # Skip if queue is full
                    
    def get_recent_events(self, limit: int = 50, 
                          job_id: str = None) -> List[Dict[str, Any]]:
        """Get recent events, optionally filtered by job_id"""
        with self._lock:
            events = list(self._events)
            
        if job_id:
            events = [e for e in events if e.get("job_id") == job_id]
            
        return events[-limit:]
    
    def clear_events(self):
        """Clear all events"""
        with self._lock:
            self._events.clear()
            
    async def subscribe(self) -> asyncio.Queue:
        """Subscribe to event stream"""
        queue = asyncio.Queue(maxsize=100)
        with self._lock:
            self._listeners.append(queue)
        return queue
    
    def unsubscribe(self, queue: asyncio.Queue):
        """Unsubscribe from event stream"""
        with self._lock:
            if queue in self._listeners:
                self._listeners.remove(queue)


# Global event stream instance
event_stream = EventStream()


# Convenience functions for emitting events
def emit_stage_start(stage: str, mode: str = "deterministic", description: str = ""):
    """Emit stage start event"""
    event_stream.emit_stage_start(stage, mode, description)
    

def emit_stage_end(stage: str, status: str = "success", 
                   duration_ms: int = 0, details: Dict[str, Any] = None):
    """Emit stage completion event"""
    event_stream.emit_stage_end(stage, status, duration_ms, details)
    

def emit_tool_selection(capability: str, tool: str, 
                        server: str = "", reason: str = ""):
    """Emit BigTool tool selection event"""
    event_stream.emit_tool_selection(capability, tool, server, reason)
    

def emit_mcp_call(server: str, ability: str, 
                  status: str = "calling", result: Any = None):
    """Emit MCP client call event"""
    event_stream.emit_mcp_call(server, ability, status, result)
    

def emit_log(message: str, level: str = "info", stage: str = ""):
    """Emit general log message"""
    event_stream.emit_log(message, level, stage)
    

def emit_checkpoint(checkpoint_id: str, reason: str, invoice_id: str = ""):
    """Emit HITL checkpoint event"""
    event_stream.emit_checkpoint(checkpoint_id, reason, invoice_id)
