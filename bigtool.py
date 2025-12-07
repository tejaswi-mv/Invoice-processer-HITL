"""
BigTool Orchestrator - Invoice Processing Assessment
Intelligently selects tools from a pool based on capability and context.

This module implements the BigTool pattern for dynamic tool selection:
- Selects the best tool/API from a pool for each capability
- Supports prioritized tool selection
- Logs all tool selections for audit trail
- Integrates with MCP clients (COMMON/ATLAS servers)

Real APIs supported:
- OCR: ocr_space (OCR.space API)
- Email: resend (Resend API)
- Notification: slack, discord (webhooks)
- Enrichment: hunter_io (Hunter.io API)
- ERP: mock_erp (SAP/NetSuite would be used in production)
"""

import logging
from typing import Dict, List, Any, Optional
from datetime import datetime
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)


# =============================================================================
# Tool Pool Configuration
# =============================================================================

# Tool pools - maps capability to available tools
TOOL_POOLS: Dict[str, List[str]] = {
    "ocr": ["ocr_space", "google_vision", "tesseract", "aws_textract"],
    "enrichment": ["hunter_io", "clearbit", "people_data_labs", "vendor_db"],
    "erp_connector": ["mock_erp", "sap_sandbox", "netsuite"],
    "db": ["sqlite", "postgres", "dynamodb"],
    "email": ["resend", "sendgrid", "ses", "smartlead"],
    "notification": ["slack", "discord", "email"],
    "storage": ["local_fs", "s3", "gcs"]
}

# Preferred tools (what we actually have API keys for)
TOOL_PREFERENCES: Dict[str, str] = {
    "ocr": "ocr_space",           # OCR.space - free tier
    "enrichment": "hunter_io",     # Hunter.io - free tier
    "erp_connector": "mock_erp",   # Mock for demo
    "db": "sqlite",                # Local SQLite
    "email": "resend",             # Resend - free tier
    "notification": "slack",       # Slack webhook
    "storage": "local_fs"          # Local filesystem
}

# Tool descriptions for logging and UI
TOOL_DESCRIPTIONS: Dict[str, str] = {
    "ocr_space": "OCR.space - Real API (free tier: 25k requests/month)",
    "google_vision": "Google Cloud Vision - Real API (paid)",
    "tesseract": "Tesseract - Open source OCR (local)",
    "aws_textract": "AWS Textract - Real API (paid)",
    "hunter_io": "Hunter.io - Real API (free tier: 25 requests/month)",
    "clearbit": "Clearbit - Real API (paid)",
    "people_data_labs": "People Data Labs - Real API (paid)",
    "vendor_db": "Internal Vendor Database",
    "resend": "Resend - Real Email API (free tier: 100 emails/day)",
    "sendgrid": "SendGrid - Real Email API (paid)",
    "ses": "AWS SES - Real Email API (paid)",
    "smartlead": "SmartLead - Real Email API (paid)",
    "slack": "Slack Webhook - Real API (free)",
    "discord": "Discord Webhook - Real API (free)",
    "mock_erp": "Mock ERP - Demo mode (use SAP/NetSuite in production)",
    "sap_sandbox": "SAP Sandbox - Real API (enterprise)",
    "netsuite": "NetSuite - Real API (enterprise)",
    "sqlite": "SQLite - Local database",
    "postgres": "PostgreSQL - Production database",
    "dynamodb": "AWS DynamoDB - Cloud database",
    "local_fs": "Local filesystem storage",
    "s3": "AWS S3 - Cloud storage",
    "gcs": "Google Cloud Storage"
}

# MCP Server routing - which server handles which tool
MCP_SERVER_ROUTING: Dict[str, str] = {
    # COMMON Server - Internal operations
    "validate_schema": "COMMON",
    "persist_raw_invoice": "COMMON",
    "parse_line_items": "COMMON",
    "normalize_vendor": "COMMON",
    "compute_flags": "COMMON",
    "compute_match_score": "COMMON",
    "create_checkpoint": "COMMON",
    "build_accounting_entries": "COMMON",
    "create_audit_log": "COMMON",
    "sqlite": "COMMON",
    "local_fs": "COMMON",
    
    # ATLAS Server - External integrations
    "ocr_space": "ATLAS",
    "google_vision": "ATLAS",
    "aws_textract": "ATLAS",
    "hunter_io": "ATLAS",
    "clearbit": "ATLAS",
    "people_data_labs": "ATLAS",
    "resend": "ATLAS",
    "sendgrid": "ATLAS",
    "ses": "ATLAS",
    "slack": "ATLAS",
    "discord": "ATLAS",
    "mock_erp": "ATLAS",
    "sap_sandbox": "ATLAS",
    "netsuite": "ATLAS",
    "s3": "ATLAS",
    "gcs": "ATLAS",
    "postgres": "ATLAS",
    "dynamodb": "ATLAS",
}


@dataclass
class ToolSelection:
    """Record of a tool selection."""
    timestamp: str
    capability: str
    pool: List[str]
    selected: str
    description: str
    context: Dict[str, Any]
    mcp_server: str
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "timestamp": self.timestamp,
            "capability": self.capability,
            "pool": self.pool,
            "selected": self.selected,
            "description": self.description,
            "context": self.context,
            "mcp_server": self.mcp_server
        }


class BigToolOrchestrator:
    """
    BigTool Orchestrator - Intelligent Tool Selection
    
    Selects the best tool from a pool based on:
    1. Prioritized tools (user-specified preferences)
    2. Available tools in pool
    3. Context-based selection
    
    Usage:
        bigtool = BigToolOrchestrator()
        tool = bigtool.select("ocr", context={"file_type": "pdf"})
        # Returns: "ocr_space"
        
        # Or for AI-powered selection:
        tools = await bigtool.select_tools_for_prompt(
            prompt="Extract invoice data and validate format",
            prioritized_tools=["extract_invoice_data"],
            available_objects=state["objects"]
        )
    """
    
    def __init__(self, pools: Dict[str, List[str]] = None, preferences: Dict[str, str] = None):
        """
        Initialize BigTool with optional custom pools and preferences.
        
        Args:
            pools: Custom tool pools (defaults to TOOL_POOLS)
            preferences: Custom tool preferences (defaults to TOOL_PREFERENCES)
        """
        self.pools = pools or TOOL_POOLS.copy()
        self.preferences = preferences or TOOL_PREFERENCES.copy()
        self.selection_log: List[ToolSelection] = []
    
    def select(self, capability: str, context: Optional[Dict[str, Any]] = None) -> str:
        """
        Select the best tool for a capability.
        
        Args:
            capability: The capability needed (ocr, email, enrichment, etc.)
            context: Optional context for selection (file_type, priority, etc.)
            
        Returns:
            Selected tool name
            
        Raises:
            ValueError: If capability is unknown
        """
        pool = self.pools.get(capability, [])
        if not pool:
            raise ValueError(f"Unknown capability: {capability}")
        
        context = context or {}
        
        # Check for context-based override
        selected = self._context_based_selection(capability, pool, context)
        
        if not selected:
            # Use preference
            selected = self.preferences.get(capability, pool[0])
        
        description = TOOL_DESCRIPTIONS.get(selected, "Unknown tool")
        mcp_server = MCP_SERVER_ROUTING.get(selected, "COMMON")
        
        # Log selection
        selection = ToolSelection(
            timestamp=datetime.utcnow().isoformat(),
            capability=capability,
            pool=pool,
            selected=selected,
            description=description,
            context=context,
            mcp_server=mcp_server
        )
        self.selection_log.append(selection)
        
        logger.info(f"🔧 BigTool: {capability} → {selected}")
        logger.info(f"   {description}")
        logger.info(f"   Server: {mcp_server}")
        
        return selected
    
    def _context_based_selection(
        self, 
        capability: str, 
        pool: List[str], 
        context: Dict[str, Any]
    ) -> Optional[str]:
        """
        Select tool based on context.
        
        Context keys that affect selection:
        - priority: "high", "low" - affects quality vs speed tradeoff
        - file_type: "pdf", "image" - affects OCR selection
        - production: True/False - affects real vs mock selection
        """
        priority = context.get("priority", "normal")
        file_type = context.get("file_type")
        production = context.get("production", False)
        
        # OCR selection based on file type and priority
        if capability == "ocr":
            if priority == "high" and "google_vision" in pool:
                return "google_vision"
            elif file_type == "pdf" and "ocr_space" in pool:
                return "ocr_space"
        
        # ERP selection based on production flag
        if capability == "erp_connector":
            if production:
                if "sap_sandbox" in pool:
                    return "sap_sandbox"
                elif "netsuite" in pool:
                    return "netsuite"
            else:
                return "mock_erp"
        
        # DB selection based on production flag
        if capability == "db":
            if production and "postgres" in pool:
                return "postgres"
            return "sqlite"
        
        return None
    
    async def select_tools_for_prompt(
        self,
        prompt: str,
        prioritized_tools: List[str] = None,
        available_objects: Dict[str, Any] = None,
        model: str = "gpt-4o-mini",
        provider: str = "OpenAI",
        max_tools: int = 6
    ) -> List[str]:
        """
        Select tools based on prompt analysis (for agentic mode).
        
        This is used when the AI needs to determine which tools to use
        based on a natural language prompt.
        
        Args:
            prompt: The task description
            prioritized_tools: User-specified priority tools
            available_objects: Objects available in state
            model: LLM model to use for analysis (optional)
            provider: LLM provider (optional)
            max_tools: Maximum number of tools to select
            
        Returns:
            List of selected tool names
        """
        prioritized_tools = prioritized_tools or []
        available_objects = available_objects or {}
        
        selected = []
        
        # First, add prioritized tools
        for tool in prioritized_tools[:max_tools]:
            if tool and tool not in selected:
                selected.append(tool)
        
        # Analyze prompt for capabilities needed
        prompt_lower = prompt.lower()
        
        capability_keywords = {
            "ocr": ["ocr", "extract", "scan", "read", "parse document", "attachment"],
            "enrichment": ["enrich", "vendor", "company info", "credit score", "risk"],
            "erp_connector": ["erp", "sap", "netsuite", "purchase order", "po", "grn"],
            "db": ["database", "save", "persist", "checkpoint", "store"],
            "email": ["email", "send mail", "notify vendor"],
            "notification": ["notify", "slack", "discord", "alert", "message"],
            "storage": ["upload", "store file", "attachment", "s3", "gcs"]
        }
        
        for capability, keywords in capability_keywords.items():
            if any(kw in prompt_lower for kw in keywords):
                tool = self.select(capability)
                if tool and tool not in selected and len(selected) < max_tools:
                    selected.append(tool)
        
        logger.info(f"🤖 BigTool selected {len(selected)} tools for prompt")
        logger.info(f"   Tools: {selected}")
        
        return selected
    
    def get_mcp_server(self, tool_name: str) -> str:
        """Get the MCP server that handles a tool."""
        return MCP_SERVER_ROUTING.get(tool_name, "COMMON")
    
    def get_selection_log(self) -> List[Dict[str, Any]]:
        """Get all tool selections made."""
        return [s.to_dict() for s in self.selection_log]
    
    def clear_log(self):
        """Clear selection log."""
        self.selection_log = []
    
    def get_pools(self) -> Dict[str, List[str]]:
        """Get all available tool pools."""
        return self.pools.copy()
    
    def get_preferences(self) -> Dict[str, str]:
        """Get current tool preferences."""
        return self.preferences.copy()
    
    def set_preference(self, capability: str, tool: str):
        """Set a tool preference for a capability."""
        if capability in self.pools:
            if tool in self.pools[capability]:
                self.preferences[capability] = tool
                logger.info(f"📝 Preference set: {capability} → {tool}")
            else:
                raise ValueError(f"Tool '{tool}' not in pool for capability '{capability}'")
        else:
            raise ValueError(f"Unknown capability: {capability}")
    
    def add_to_pool(self, capability: str, tool: str, description: str = None):
        """Add a tool to a capability pool."""
        if capability not in self.pools:
            self.pools[capability] = []
        
        if tool not in self.pools[capability]:
            self.pools[capability].append(tool)
            if description:
                TOOL_DESCRIPTIONS[tool] = description
            logger.info(f"➕ Added tool: {tool} to {capability} pool")


# =============================================================================
# Global Instance and Convenience Functions
# =============================================================================

# Global instance
bigtool = BigToolOrchestrator()


def select_tool(capability: str, context: Optional[Dict[str, Any]] = None) -> str:
    """Select a tool for a capability."""
    return bigtool.select(capability, context)


def get_tool_selections() -> List[Dict[str, Any]]:
    """Get all tool selections."""
    return bigtool.get_selection_log()


def clear_tool_selections():
    """Clear tool selection log."""
    bigtool.clear_log()


def get_tool_pools() -> Dict[str, List[str]]:
    """Get all tool pools."""
    return bigtool.get_pools()


def get_mcp_server_for_tool(tool_name: str) -> str:
    """Get the MCP server that handles a tool."""
    return bigtool.get_mcp_server(tool_name)


async def select_tools_for_task(
    prompt: str,
    prioritized_tools: List[str] = None,
    context: Dict[str, Any] = None
) -> List[str]:
    """Select tools for a task based on prompt analysis."""
    return await bigtool.select_tools_for_prompt(
        prompt=prompt,
        prioritized_tools=prioritized_tools,
        available_objects=context
    )
