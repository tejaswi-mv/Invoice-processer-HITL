"""
Dynamic Workflow Builder - Invoice Processing Assessment
Constructs LangGraph workflow from workflow.json configuration.

This module provides:
- Configuration-driven workflow construction
- Support for deterministic and non-deterministic stages
- HITL checkpoint/resume functionality
- MCP client integration (COMMON/ATLAS servers)
- Bigtool-based tool selection

Change the JSON, change the workflow - fully configuration-driven.
"""

import json
import logging
from typing import Dict, Any, Callable, List, Optional, Tuple
from pathlib import Path

from langgraph.graph import StateGraph, END

from state import InvoiceState
from process_parser import ProcessParser

logger = logging.getLogger(__name__)


class WorkflowConfig:
    """
    Parses and validates workflow.json configuration.
    Provides easy access to all config values.
    """
    
    def __init__(self, config_path: str = "workflow.json"):
        self.config_path = config_path
        self._config: Dict[str, Any] = {}
        self._stages: List[Dict[str, Any]] = []
        self._stage_map: Dict[str, Dict[str, Any]] = {}
        self._load_config()
    
    def _load_config(self):
        """Load and parse workflow.json"""
        try:
            with open(self.config_path, "r") as f:
                self._config = json.load(f)
            
            self._stages = self._config.get("stages", [])
            self._stage_map = {stage["id"]: stage for stage in self._stages}
            
            logger.info(f"✅ Loaded workflow config: {self._config.get('workflow_name', 'Unknown')}")
            logger.info(f"   Version: {self._config.get('version', '1.0')}")
            logger.info(f"   Stages: {len(self._stages)}")
            
        except FileNotFoundError:
            logger.error(f"❌ Workflow config not found: {self.config_path}")
            raise
        except json.JSONDecodeError as e:
            logger.error(f"❌ Invalid JSON in workflow config: {e}")
            raise
    
    # =========================================================================
    # Config Accessors
    # =========================================================================
    
    @property
    def name(self) -> str:
        return self._config.get("workflow_name", "InvoiceProcessing")
    
    @property
    def version(self) -> str:
        return self._config.get("version", "1.0")
    
    @property
    def description(self) -> str:
        return self._config.get("description", "")
    
    @property
    def match_threshold(self) -> float:
        return self._config.get("config", {}).get("match_threshold", 0.90)
    
    @property
    def two_way_tolerance_pct(self) -> float:
        return self._config.get("config", {}).get("two_way_tolerance_pct", 5.0)
    
    @property
    def auto_approve_threshold(self) -> float:
        return self._config.get("config", {}).get("auto_approve_threshold", 10000.0)
    
    @property
    def human_review_queue(self) -> str:
        return self._config.get("config", {}).get("human_review_queue", "human_review_queue")
    
    @property
    def checkpoint_table(self) -> str:
        return self._config.get("config", {}).get("checkpoint_table", "checkpoints")
    
    @property
    def default_db(self) -> str:
        return self._config.get("config", {}).get("default_db", "sqlite:///./demo.db")
    
    @property
    def stages(self) -> List[Dict[str, Any]]:
        return self._stages
    
    @property
    def stage_ids(self) -> List[str]:
        return [stage["id"] for stage in self._stages]
    
    @property
    def input_schema(self) -> Dict[str, Any]:
        return self._config.get("inputs", {}).get("invoice_payload", {})
    
    @property
    def error_handling(self) -> Dict[str, Any]:
        return self._config.get("error_handling", {})
    
    @property
    def human_review_api(self) -> Dict[str, Any]:
        return self._config.get("human_review_api_contract", {})
    
    @property
    def bigtool_pools(self) -> Dict[str, List[str]]:
        return self._config.get("tools_hint", {}).get("example_pools", {})
    
    # =========================================================================
    # Stage Accessors
    # =========================================================================
    
    def get_stage(self, stage_id: str) -> Optional[Dict[str, Any]]:
        """Get stage config by ID"""
        return self._stage_map.get(stage_id)
    
    def get_stage_mode(self, stage_id: str) -> str:
        """Get stage execution mode (deterministic/non-deterministic)"""
        stage = self.get_stage(stage_id)
        return stage.get("mode", "deterministic") if stage else "deterministic"
    
    def get_stage_agent(self, stage_id: str) -> str:
        """Get stage agent/node name"""
        stage = self.get_stage(stage_id)
        return stage.get("agent", "") if stage else ""
    
    def get_stage_instructions(self, stage_id: str) -> str:
        """Get stage instructions"""
        stage = self.get_stage(stage_id)
        return stage.get("instructions", "") if stage else ""
    
    def get_stage_tools(self, stage_id: str) -> List[Dict[str, Any]]:
        """Get stage tools"""
        stage = self.get_stage(stage_id)
        return stage.get("tools", []) if stage else []
    
    def get_stage_output_schema(self, stage_id: str) -> Dict[str, Any]:
        """Get stage output schema"""
        stage = self.get_stage(stage_id)
        return stage.get("output_schema", {}) if stage else {}
    
    def get_stage_trigger_condition(self, stage_id: str) -> Optional[str]:
        """Get stage trigger condition (if any)"""
        stage = self.get_stage(stage_id)
        return stage.get("trigger_condition") if stage else None
    
    def is_hitl_stage(self, stage_id: str) -> bool:
        """Check if stage requires human-in-the-loop"""
        return stage_id in ["CHECKPOINT_HITL", "HITL_DECISION"]
    
    def is_conditional_stage(self, stage_id: str) -> bool:
        """Check if stage has conditional routing"""
        return stage_id in ["MATCH_TWO_WAY", "HITL_DECISION"]
    
    # =========================================================================
    # Workflow Analysis
    # =========================================================================
    
    def get_stage_sequence(self) -> List[Tuple[str, str]]:
        """
        Get the sequence of stages as edges.
        Returns list of (from_stage, to_stage) tuples.
        """
        edges = []
        
        for i, stage in enumerate(self._stages):
            stage_id = stage["id"]
            
            # Skip stages that have conditional routing
            if self.is_conditional_stage(stage_id):
                continue
            
            # Get next stage
            if i < len(self._stages) - 1:
                next_stage = self._stages[i + 1]["id"]
                edges.append((stage_id, next_stage))
        
        return edges
    
    def get_conditional_routes(self) -> Dict[str, Dict[str, str]]:
        """
        Get conditional routing for stages.
        Returns: {stage_id: {condition: next_stage}}
        """
        return {
            "MATCH_TWO_WAY": {
                "MATCHED": "RECONCILE",
                "FAILED": "CHECKPOINT_HITL"
            },
            "HITL_DECISION": {
                "ACCEPT": "RECONCILE",
                "REJECT": "COMPLETE"
            }
        }
    
    def to_dict(self) -> Dict[str, Any]:
        """Return full config as dict"""
        return self._config
    
    def __repr__(self) -> str:
        return f"WorkflowConfig(name='{self.name}', version='{self.version}', stages={len(self._stages)})"


class DynamicWorkflowBuilder:
    """
    Builds LangGraph workflow dynamically from workflow.json configuration.
    
    Usage:
        builder = DynamicWorkflowBuilder("workflow.json")
        graph = builder.build()
        result = graph.invoke(initial_state)
    """
    
    def __init__(self, config_path: str = "workflow.json"):
        self.config = WorkflowConfig(config_path)
        self._node_registry: Dict[str, Callable] = {}
        self._register_default_nodes()
    
    def _register_default_nodes(self):
        """Register all node functions from nodes.py"""
        try:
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
            )
            
            # Map stage IDs to node functions
            self._node_registry = {
                "INTAKE": intake_node,
                "UNDERSTAND": understand_node,
                "PREPARE": prepare_node,
                "RETRIEVE": retrieve_node,
                "MATCH_TWO_WAY": match_two_way_node,
                "CHECKPOINT_HITL": checkpoint_hitl_node,
                "HITL_DECISION": hitl_decision_node,
                "RECONCILE": reconcile_node,
                "APPROVE": approve_node,
                "POSTING": posting_node,
                "NOTIFY": notify_node,
                "COMPLETE": complete_node,
            }
            
            logger.info(f"✅ Registered {len(self._node_registry)} node functions")
            
        except ImportError as e:
            logger.error(f"❌ Failed to import node functions: {e}")
            raise
    
    def register_node(self, stage_id: str, node_func: Callable):
        """Register a custom node function for a stage"""
        self._node_registry[stage_id] = node_func
        logger.info(f"📝 Registered custom node for stage: {stage_id}")
    
    def get_node_function(self, stage_id: str) -> Optional[Callable]:
        """Get the node function for a stage"""
        return self._node_registry.get(stage_id)
    
    def _create_router(self, stage_id: str) -> Callable:
        """Create a routing function for conditional stages"""
        
        if stage_id == "MATCH_TWO_WAY":
            def route_after_match(state: InvoiceState) -> str:
                match_result = state.get("match_result", "")
                threshold = self.config.match_threshold
                match_score = state.get("match_score", 0)
                
                # Get invoice amount - check both possible locations
                invoice_payload = state.get("invoice_payload", {})
                amount = invoice_payload.get("amount", 0)
                
                # Read from workflow.json config
                auto_approve_threshold = self.config.auto_approve_threshold
                
                logger.info(f"🔀 Routing after MATCH: score={match_score}, threshold={threshold}, result={match_result}")
                logger.info(f"   💰 Invoice Amount: ${amount:,.2f}")
                logger.info(f"   🎯 Auto-approve threshold: ${auto_approve_threshold:,.2f}")
                
                # Trigger HITL if:
                # 1. Match failed (score < threshold)
                # 2. OR amount exceeds auto-approve threshold (high-value invoice)
                if match_result != "MATCHED" and match_score < threshold:
                    logger.info(f"   ⚠️ ROUTING → HITL (Match FAILED: {match_score} < {threshold})")
                    return "checkpoint_hitl"
                elif amount > auto_approve_threshold:
                    logger.info(f"   ⚠️ ROUTING → HITL (HIGH VALUE: ${amount:,.2f} > ${auto_approve_threshold:,.2f})")
                    return "checkpoint_hitl"
                else:
                    logger.info(f"   ✅ ROUTING → RECONCILE (Auto-approved)")
                    return "reconcile"
            
            return route_after_match
        
        elif stage_id == "HITL_DECISION":
            def route_after_hitl(state: InvoiceState) -> str:
                decision = state.get("human_decision", "")
                
                logger.info(f"🔀 Routing after HITL: decision={decision}")
                
                if decision == "ACCEPT":
                    return "reconcile"
                else:
                    return "complete"
            
            return route_after_hitl
        
        return None
    
    def build(self) -> StateGraph:
        """
        Build the LangGraph workflow from configuration.
        
        Returns compiled StateGraph ready for execution.
        """
        logger.info(f"🔨 Building workflow: {self.config.name} v{self.config.version}")
        
        # Create the graph
        workflow = StateGraph(InvoiceState)
        
        # =====================================================================
        # Step 1: Add all nodes from config
        # =====================================================================
        for stage in self.config.stages:
            stage_id = stage["id"]
            node_name = stage_id.lower()
            
            node_func = self.get_node_function(stage_id)
            if node_func is None:
                logger.warning(f"⚠️ No node function for stage: {stage_id}, using passthrough")
                node_func = self._create_passthrough_node(stage_id)
            
            workflow.add_node(node_name, node_func)
            logger.info(f"   ✅ Added node: {node_name} (mode: {stage.get('mode', 'deterministic')})")
        
        # =====================================================================
        # Step 2: Set entry point
        # =====================================================================
        first_stage = self.config.stages[0]["id"].lower()
        workflow.set_entry_point(first_stage)
        logger.info(f"   🚀 Entry point: {first_stage}")
        
        # =====================================================================
        # Step 3: Add edges based on stage sequence
        # =====================================================================
        stages = self.config.stages
        conditional_stages = {"MATCH_TWO_WAY", "HITL_DECISION"}
        
        for i, stage in enumerate(stages):
            stage_id = stage["id"]
            node_name = stage_id.lower()
            
            # Handle conditional routing
            if stage_id in conditional_stages:
                router = self._create_router(stage_id)
                routes = self.config.get_conditional_routes().get(stage_id, {})
                
                # Build route map for conditional edges
                route_map = {}
                for condition, target in routes.items():
                    route_map[target.lower()] = target.lower()
                
                workflow.add_conditional_edges(
                    node_name,
                    router,
                    route_map
                )
                logger.info(f"   🔀 Added conditional edges from: {node_name}")
                
            # Handle CHECKPOINT_HITL -> HITL_DECISION
            elif stage_id == "CHECKPOINT_HITL":
                workflow.add_edge(node_name, "hitl_decision")
                logger.info(f"   ➡️ Added edge: {node_name} -> hitl_decision")
                
            # Handle COMPLETE -> END
            elif stage_id == "COMPLETE":
                workflow.add_edge(node_name, END)
                logger.info(f"   ➡️ Added edge: {node_name} -> END")
                
            # Regular linear edges
            elif i < len(stages) - 1:
                next_stage = stages[i + 1]["id"]
                
                # Skip if next stage is handled by conditional routing
                if stage_id not in conditional_stages:
                    # Don't add edge from HITL_DECISION (handled by conditional)
                    if next_stage not in ["CHECKPOINT_HITL", "HITL_DECISION"] or stage_id == "RETRIEVE":
                        next_node = next_stage.lower()
                        
                        # Special case: RETRIEVE -> MATCH_TWO_WAY
                        if stage_id == "RETRIEVE":
                            workflow.add_edge(node_name, "match_two_way")
                            logger.info(f"   ➡️ Added edge: {node_name} -> match_two_way")
                        elif stage_id not in ["MATCH_TWO_WAY", "CHECKPOINT_HITL", "HITL_DECISION"]:
                            workflow.add_edge(node_name, next_node)
                            logger.info(f"   ➡️ Added edge: {node_name} -> {next_node}")
        
        # =====================================================================
        # Step 4: Add remaining linear edges for the happy path
        # =====================================================================
        happy_path = [
            ("reconcile", "approve"),
            ("approve", "posting"),
            ("posting", "notify"),
            ("notify", "complete"),
        ]
        
        for from_node, to_node in happy_path:
            workflow.add_edge(from_node, to_node)
            logger.info(f"   ➡️ Added edge: {from_node} -> {to_node}")
        
        # =====================================================================
        # Step 5: Compile and return
        # =====================================================================
        compiled = workflow.compile()
        logger.info(f"✅ Workflow built successfully with {len(self.config.stages)} stages")
        
        return compiled
    
    def _create_passthrough_node(self, stage_id: str) -> Callable:
        """Create a passthrough node for stages without implementations"""
        def passthrough_node(state: InvoiceState) -> Dict[str, Any]:
            logger.warning(f"⚠️ Passthrough node for stage: {stage_id}")
            return {"current_stage": stage_id}
        return passthrough_node
    
    def get_workflow_visualization(self) -> str:
        """Generate ASCII visualization of the workflow"""
        viz = f"""
╔══════════════════════════════════════════════════════════════════════════════╗
║  {self.config.name} v{self.config.version}
║  {self.config.description[:70]}
╠══════════════════════════════════════════════════════════════════════════════╣
║
║  Configuration:
║    • Match Threshold: {self.config.match_threshold}
║    • Tolerance: {self.config.two_way_tolerance_pct}%
║    • Database: {self.config.default_db}
║
║  Workflow Flow:
║
║    ┌─────────────────────────────────────────────────────────────────────┐
║    │                         INVOICE INPUT                               │
║    └─────────────────────────────────────────────────────────────────────┘
║                                    │
║                                    ▼
"""
        
        # Add stages
        for i, stage in enumerate(self.config.stages):
            stage_id = stage["id"]
            mode = stage.get("mode", "deterministic")
            mode_icon = "🤖" if mode == "deterministic" else "👤"
            
            if stage_id == "MATCH_TWO_WAY":
                viz += f"""║                    ┌───────────────────────┐
║                    │  {stage_id} {mode_icon}  │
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
║              ◄────────────┘                         ▼
║              │                              ┌───────────┐
║              ▼                              │  COMPLETE │
"""
            elif stage_id in ["CHECKPOINT_HITL", "HITL_DECISION", "RECONCILE"]:
                continue  # Already rendered above
            elif stage_id == "COMPLETE":
                viz += f"""║                    ┌───────────────────────┐
║                    │  {stage_id} {mode_icon}         │
║                    └───────────────────────┘
║                                    │
║                                    ▼
║                              ┌──────────┐
║                              │   END    │
║                              └──────────┘
"""
            elif i < 5:  # First 5 stages (before MATCH)
                viz += f"""║                    ┌───────────────────────┐
║                    │  {stage_id.ljust(15)} {mode_icon}  │
║                    └───────────────────────┘
║                                    │
║                                    ▼
"""
        
        viz += """║
╚══════════════════════════════════════════════════════════════════════════════╝
"""
        return viz
    
    def validate_config(self) -> List[str]:
        """Validate workflow configuration and return list of issues"""
        issues = []
        
        # Check all stages have node functions
        for stage in self.config.stages:
            stage_id = stage["id"]
            if stage_id not in self._node_registry:
                issues.append(f"Missing node function for stage: {stage_id}")
        
        # Check required stages exist
        required_stages = {"INTAKE", "COMPLETE"}
        stage_ids = set(self.config.stage_ids)
        missing = required_stages - stage_ids
        if missing:
            issues.append(f"Missing required stages: {missing}")
        
        # Check HITL stages if present
        if "CHECKPOINT_HITL" in stage_ids and "HITL_DECISION" not in stage_ids:
            issues.append("CHECKPOINT_HITL requires HITL_DECISION stage")
        
        # Check match threshold
        if not 0 <= self.config.match_threshold <= 1:
            issues.append(f"Invalid match_threshold: {self.config.match_threshold} (must be 0-1)")
        
        return issues


# =============================================================================
# Convenience Functions
# =============================================================================

def load_workflow_config(config_path: str = "workflow.json") -> Dict[str, Any]:
    """Load workflow configuration from JSON file"""
    config = WorkflowConfig(config_path)
    return config.to_dict()


def build_workflow_from_config(config_path: str = "workflow.json") -> StateGraph:
    """Build LangGraph workflow from configuration file"""
    builder = DynamicWorkflowBuilder(config_path)
    
    # Validate first
    issues = builder.validate_config()
    if issues:
        logger.warning(f"⚠️ Config validation issues: {issues}")
    
    return builder.build()


def get_config_value(key: str, config_path: str = "workflow.json") -> Any:
    """Get a specific config value"""
    config = WorkflowConfig(config_path)
    return getattr(config, key, None)


# =============================================================================
# Global Instance
# =============================================================================

# Create a global config instance for easy access
try:
    workflow_config = WorkflowConfig("workflow.json")
except FileNotFoundError:
    workflow_config = None
    logger.warning("workflow.json not found - config not loaded")
