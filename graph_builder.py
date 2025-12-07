"""
Graph Builder - Invoice Processing Assessment
Constructs LangGraph workflow from Blueprint configuration at runtime.

This module follows the dynamic workflow engine pattern:
- Builds LangGraph from parsed Blueprint
- Creates nodes for each stage
- Configures edges and routing
- Supports robotic, agentic, and human execution modes
"""

import logging
from typing import Dict, Any, Callable, List, Optional, Union
from datetime import datetime

from langgraph.graph import StateGraph, END

from state import InvoiceState
from process_parser import ProcessParser, load_and_parse_workflow

logger = logging.getLogger(__name__)


class DynamicNode:
    """
    Dynamic node that executes workflow stages with mode-specific logic.
    
    Supports three execution modes:
    - robotic: Pre-defined tools executed sequentially
    - agentic: AI-powered decision making with tool selection
    - human: Manual review and approval (HITL)
    """
    
    def __init__(
        self, 
        node_name: str, 
        config: Dict[str, Any],
        mcp_client=None,
        bigtool=None
    ):
        self.node_name = node_name
        self.config = config
        self.mcp_client = mcp_client
        self.bigtool = bigtool
        
        self.stage_type = config.get("stage_type", "")
        self.execution_mode = config.get("execution_mode", "robotic")
        self.tools = config.get("tools", [])
        self.prompt = config.get("prompt", "")
        self.output_schema = config.get("output_schema", {})
        self.allow_connectors = config.get("allow_connectors", False)
        
    async def execute(self, state: InvoiceState) -> Dict[str, Any]:
        """
        Execute the node based on its execution mode.
        
        Node Lifecycle:
        1. Update state tracking
        2. Determine execution mode
        3. Execute mode-specific logic
        4. Update state with results
        """
        logger.info(f"{'='*60}")
        logger.info(f"📍 EXECUTING NODE: {self.node_name}")
        logger.info(f"   Mode: {self.execution_mode}")
        logger.info(f"   Stage Type: {self.stage_type}")
        logger.info(f"{'='*60}")
        
        # Update tracking
        state["current_node"] = self.node_name
        state["current_stage"] = self.stage_type
        state["updated_at"] = datetime.utcnow().isoformat()
        
        try:
            if self.execution_mode == "robotic":
                result = await self._execute_robotic(state)
            elif self.execution_mode == "agentic":
                result = await self._execute_agentic(state)
            elif self.execution_mode == "human":
                result = await self._execute_human(state)
            else:
                result = await self._execute_robotic(state)
            
            # Add to execution path
            if "execution_path" not in state:
                state["execution_path"] = []
            state["execution_path"].append(self.node_name)
            
            # Add to node history
            if "node_history" not in state:
                state["node_history"] = []
            state["node_history"].append({
                "node": self.node_name,
                "status": "completed",
                "timestamp": datetime.utcnow().isoformat(),
                "mode": self.execution_mode
            })
            
            return result
            
        except Exception as e:
            logger.error(f"❌ Node {self.node_name} failed: {e}")
            
            # Add error to state
            if "errors" not in state:
                state["errors"] = []
            state["errors"].append({
                "node": self.node_name,
                "error": str(e),
                "timestamp": datetime.utcnow().isoformat()
            })
            
            raise
    
    async def _execute_robotic(self, state: InvoiceState) -> Dict[str, Any]:
        """Execute pre-configured tools in sequence."""
        results = {}
        
        for tool in self.tools:
            tool_name = tool if isinstance(tool, str) else tool.get("name", "")
            
            if not tool_name:
                continue
                
            logger.info(f"   🔧 Executing tool: {tool_name}")
            
            # Prepare parameters from state
            params = self._prepare_parameters(state)
            
            # Execute via MCP client if available
            if self.mcp_client:
                result = await self.mcp_client.execute_tool(tool_name, params)
            else:
                result = {"status": "skipped", "reason": "no_mcp_client"}
            
            # Store result
            key = f"{self.node_name}_{tool_name}"
            if "tool_outputs" not in state:
                state["tool_outputs"] = {}
            state["tool_outputs"][key] = result
            
            results[tool_name] = result
            
            # Update state objects based on tool output
            self._update_state_from_tool(state, tool_name, result)
        
        return results
    
    async def _execute_agentic(self, state: InvoiceState) -> Dict[str, Any]:
        """Execute with AI-powered tool selection and orchestration."""
        # For agentic mode, use BigTool for tool selection
        if self.bigtool:
            selected_tools = await self.bigtool.select_tools_for_prompt(
                prompt=self.prompt,
                prioritized_tools=[t.get("name") if isinstance(t, dict) else t for t in self.tools],
                available_objects=state.get("objects", {}),
            )
            logger.info(f"   🤖 BigTool selected: {selected_tools}")
        else:
            selected_tools = self.tools
        
        # Execute selected tools
        return await self._execute_robotic(state)
    
    async def _execute_human(self, state: InvoiceState) -> Dict[str, Any]:
        """Execute human-in-the-loop review."""
        logger.info(f"   👤 HITL Stage: Awaiting human review")
        
        # In actual implementation, this would pause and wait for human input
        # For now, we return the current state to allow the checkpoint system to handle it
        return {
            "awaiting_human_review": True,
            "stage": self.node_name,
            "timestamp": datetime.utcnow().isoformat()
        }
    
    def _prepare_parameters(self, state: InvoiceState) -> Dict[str, Any]:
        """Prepare parameters for tool execution from state."""
        return {
            "job_id": state.get("job_id"),
            "objects": state.get("objects", {}),
            "invoice_payload": state.get("invoice_payload", {}),
            "stage": self.stage_type,
        }
    
    def _update_state_from_tool(self, state: InvoiceState, tool_name: str, result: Dict[str, Any]):
        """Update state objects based on tool output."""
        if not result or not isinstance(result, dict):
            return
            
        output = result.get("output", result)
        
        # Initialize objects if needed
        if "objects" not in state:
            state["objects"] = {}
        
        # Intelligent state update based on tool name
        tool_lower = tool_name.lower()
        
        if "invoice" in tool_lower and "extract" in tool_lower:
            state["objects"]["invoice_data"] = output
        elif "purchase_order" in tool_lower or "po" in tool_lower:
            state["objects"]["purchase_order"] = output
        elif "vendor" in tool_lower and "enrich" in tool_lower:
            state["objects"]["vendor_profile"] = output
        elif "match" in tool_lower:
            state["objects"]["matching_result"] = output


class GraphBuilder:
    """
    Builds LangGraph workflow from Blueprint configuration.
    
    Usage:
        blueprint = ProcessParser.parse_process_json(workflow_json)
        builder = GraphBuilder()
        builder.set_blueprint(blueprint)
        graph = builder.build()
        compiled = builder.compile()
    """
    
    def __init__(self, mcp_client=None, bigtool=None):
        self.mcp_client = mcp_client
        self.bigtool = bigtool
        self.blueprint: Optional[Dict[str, Any]] = None
        self.connectors: Dict[str, Any] = {}
        self._node_registry: Dict[str, Callable] = {}
        self._workflow: Optional[StateGraph] = None
        
    def set_blueprint(self, blueprint: Dict[str, Any]):
        """Set the blueprint configuration."""
        self.blueprint = blueprint
        logger.info(f"📋 Blueprint set: {blueprint.get('name')}")
        
    def set_connectors(self, connectors: Dict[str, Any]):
        """Set connector configurations for external integrations."""
        self.connectors = connectors
        logger.info(f"🔌 Connectors set: {len(connectors)} configured")
    
    def register_node(self, stage_id: str, node_func: Callable):
        """Register a custom node function for a stage."""
        self._node_registry[stage_id] = node_func
        logger.info(f"📝 Registered node: {stage_id}")
    
    def build_from_blueprint(self, blueprint: Dict[str, Any]) -> StateGraph:
        """Build workflow from provided blueprint."""
        self.set_blueprint(blueprint)
        return self.build()
    
    def build(self) -> StateGraph:
        """
        Build the LangGraph workflow from blueprint.
        
        Building Process:
        1. Create StateGraph
        2. Add nodes for each stage
        3. Configure edges and routing
        4. Return compiled graph
        """
        if not self.blueprint:
            raise ValueError("Blueprint not set. Call set_blueprint() first.")
        
        logger.info(f"🔨 Building workflow: {self.blueprint.get('name')}")
        logger.info(f"   Version: {self.blueprint.get('version')}")
        logger.info(f"   Stages: {len(self.blueprint.get('stages', []))}")
        
        # Create the graph
        self._workflow = StateGraph(InvoiceState)
        
        stages = self.blueprint.get("stages", [])
        stage_configs = self.blueprint.get("stage_configurations", {})
        
        # Step 1: Add all nodes
        for stage_id in stages:
            config = stage_configs.get(stage_id, {})
            node_name = stage_id.lower()
            
            # Check for registered custom node
            if stage_id in self._node_registry:
                node_func = self._node_registry[stage_id]
            else:
                # Create dynamic node
                dynamic_node = DynamicNode(
                    node_name=node_name,
                    config=config,
                    mcp_client=self.mcp_client,
                    bigtool=self.bigtool
                )
                node_func = dynamic_node.execute
            
            self._workflow.add_node(node_name, node_func)
            logger.info(f"   ✅ Added node: {node_name} ({config.get('execution_mode', 'robotic')})")
        
        # Step 2: Set entry point
        if stages:
            entry_point = stages[0].lower()
            self._workflow.set_entry_point(entry_point)
            logger.info(f"   🚀 Entry point: {entry_point}")
        
        # Step 3: Add edges
        self._add_edges(stages, stage_configs)
        
        logger.info(f"✅ Workflow built successfully")
        return self._workflow
    
    def _add_edges(self, stages: List[str], stage_configs: Dict[str, Any]):
        """Add edges based on stage sequence and routing rules."""
        conditional_stages = {"MATCH_TWO_WAY", "HITL_DECISION"}
        
        for i, stage_id in enumerate(stages):
            node_name = stage_id.lower()
            config = stage_configs.get(stage_id, {})
            stage_type = config.get("stage_type", stage_id)
            
            # Handle conditional routing
            if stage_type in conditional_stages:
                self._add_conditional_edges(node_name, stage_type, stage_configs)
                
            # Handle CHECKPOINT_HITL -> HITL_DECISION
            elif stage_type == "CHECKPOINT_HITL":
                self._workflow.add_edge(node_name, "hitl_decision")
                logger.info(f"   ➡️ Edge: {node_name} -> hitl_decision")
                
            # Handle COMPLETE -> END
            elif stage_type == "COMPLETE":
                self._workflow.add_edge(node_name, END)
                logger.info(f"   ➡️ Edge: {node_name} -> END")
                
            # Regular sequential edges
            elif i < len(stages) - 1:
                next_stage = stages[i + 1]
                next_config = stage_configs.get(next_stage, {})
                next_type = next_config.get("stage_type", next_stage)
                
                # Skip if this stage has conditional routing
                if stage_type not in conditional_stages:
                    # Don't add edge if next stage is part of conditional flow
                    if next_type not in ["CHECKPOINT_HITL", "HITL_DECISION"]:
                        self._workflow.add_edge(node_name, next_stage.lower())
                        logger.info(f"   ➡️ Edge: {node_name} -> {next_stage.lower()}")
        
        # Add happy path edges
        self._add_happy_path_edges()
    
    def _add_conditional_edges(self, node_name: str, stage_type: str, stage_configs: Dict[str, Any]):
        """Add conditional edges for routing stages."""
        config = self.blueprint.get("config", {})
        match_threshold = config.get("match_threshold", 0.90)
        auto_approve_threshold = config.get("auto_approve_threshold", 10000.0)
        
        if stage_type == "MATCH_TWO_WAY":
            def route_after_match(state: InvoiceState) -> str:
                match_result = state.get("match_result", "")
                match_score = state.get("match_score", 0)
                
                invoice_payload = state.get("invoice_payload", {})
                amount = invoice_payload.get("amount", 0)
                
                logger.info(f"🔀 Routing: score={match_score}, result={match_result}, amount=${amount:,.2f}")
                
                if match_result != "MATCHED" and match_score < match_threshold:
                    logger.info(f"   ➡️ → checkpoint_hitl (Match FAILED)")
                    return "checkpoint_hitl"
                elif amount > auto_approve_threshold:
                    logger.info(f"   ➡️ → checkpoint_hitl (HIGH VALUE)")
                    return "checkpoint_hitl"
                else:
                    logger.info(f"   ➡️ → reconcile (Auto-approved)")
                    return "reconcile"
            
            self._workflow.add_conditional_edges(
                node_name,
                route_after_match,
                {
                    "reconcile": "reconcile",
                    "checkpoint_hitl": "checkpoint_hitl"
                }
            )
            logger.info(f"   🔀 Conditional edges: {node_name}")
            
        elif stage_type == "HITL_DECISION":
            def route_after_hitl(state: InvoiceState) -> str:
                decision = state.get("human_decision", "")
                logger.info(f"🔀 HITL Routing: decision={decision}")
                
                if decision == "ACCEPT":
                    return "reconcile"
                else:
                    return "complete"
            
            self._workflow.add_conditional_edges(
                node_name,
                route_after_hitl,
                {
                    "reconcile": "reconcile",
                    "complete": "complete"
                }
            )
            logger.info(f"   🔀 Conditional edges: {node_name}")
    
    def _add_happy_path_edges(self):
        """Add edges for the happy path after conditional stages."""
        happy_path = [
            ("reconcile", "approve"),
            ("approve", "posting"),
            ("posting", "notify"),
            ("notify", "complete"),
        ]
        
        for from_node, to_node in happy_path:
            try:
                self._workflow.add_edge(from_node, to_node)
                logger.info(f"   ➡️ Edge: {from_node} -> {to_node}")
            except Exception:
                pass  # Edge might already exist
    
    def compile(self):
        """Compile the workflow for execution."""
        if not self._workflow:
            raise ValueError("Workflow not built. Call build() first.")
        return self._workflow.compile()
    
    def get_visualization(self) -> str:
        """Generate ASCII visualization of the workflow."""
        if not self.blueprint:
            return "No blueprint loaded"
        
        name = self.blueprint.get("name", "Workflow")
        version = self.blueprint.get("version", "1.0")
        stages = self.blueprint.get("stages", [])
        config = self.blueprint.get("config", {})
        
        viz = f"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  {name} v{version}
║  Invoice Processing LangGraph Assessment
╠══════════════════════════════════════════════════════════════════════════════╣
║
║  Configuration:
║    • Match Threshold: {config.get('match_threshold', 0.90)}
║    • Tolerance: {config.get('two_way_tolerance_pct', 5)}%
║    • Auto-approve: ${config.get('auto_approve_threshold', 10000):,.0f}
║
║  Workflow Flow:
║
║    ┌─────────────────────────────────────────────────────────────────────┐
║    │                         INVOICE INPUT                               │
║    └─────────────────────────────────────────────────────────────────────┘
║                                    │
║                                    ▼
"""
        
        for i, stage_id in enumerate(stages):
            stage_configs = self.blueprint.get("stage_configurations", {})
            config = stage_configs.get(stage_id, {})
            mode = config.get("execution_mode", "robotic")
            mode_icon = "🤖" if mode == "robotic" else "🧠" if mode == "agentic" else "👤"
            stage_type = config.get("stage_type", stage_id)
            
            if stage_type == "MATCH_TWO_WAY":
                viz += f"""║                    ┌───────────────────────┐
║                    │  MATCH_TWO_WAY {mode_icon}     │
║                    └───────────────────────┘
║                           │
║              ┌────────────┴────────────┐
║              │                         │
║         [MATCHED]                  [FAILED]
║              │                         │
║              ▼                         ▼
║        ┌──────────┐           ┌─────────────────┐
║        │RECONCILE │           │ CHECKPOINT_HITL │
║        └──────────┘           └─────────────────┘
║              │                         │
║              │                         ▼
║              │                ┌─────────────────┐
║              │                │  HITL_DECISION  │ 👤
║              │                └─────────────────┘
║              │                         │
║              │            ┌────────────┴────────────┐
║              │            │                         │
║              │       [ACCEPT]                  [REJECT]
║              │            │                         │
║              ◄────────────┘                         │
║              │                                      ▼
║              ▼                              ┌───────────┐
║        ┌──────────┐                         │  COMPLETE │
║        │ APPROVE  │                         └───────────┘
║        └──────────┘
║              │
║              ▼
"""
            elif stage_type in ["CHECKPOINT_HITL", "HITL_DECISION", "RECONCILE", "APPROVE"]:
                continue
            elif stage_type == "COMPLETE":
                continue
            elif i < 5:
                viz += f"""║                    ┌───────────────────────┐
║                    │  {stage_type.ljust(15)} {mode_icon}  │
║                    └───────────────────────┘
║                                    │
║                                    ▼
"""
        
        viz += """║        ┌──────────┐
║        │ POSTING  │
║        └──────────┘
║              │
║              ▼
║        ┌──────────┐
║        │  NOTIFY  │
║        └──────────┘
║              │
║              ▼
║        ┌──────────┐
║        │ COMPLETE │
║        └──────────┘
║              │
║              ▼
║           [END]
║
╚══════════════════════════════════════════════════════════════════════════════╝
"""
        return viz


def build_workflow_from_json(config_path: str = "workflow.json", mcp_client=None) -> StateGraph:
    """
    Build LangGraph workflow from JSON configuration file.
    
    Args:
        config_path: Path to workflow.json file
        mcp_client: Optional MCP client for tool execution
        
    Returns:
        Compiled StateGraph ready for execution
    """
    blueprint = load_and_parse_workflow(config_path)
    
    builder = GraphBuilder(mcp_client=mcp_client)
    builder.build_from_blueprint(blueprint)
    
    return builder.compile()
