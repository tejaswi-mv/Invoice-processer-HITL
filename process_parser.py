"""
Process Parser - Invoice Processing Assessment
Converts Process JSON (workflow.json) into internal Blueprint and Job formats.

This parser enables configuration-driven workflow construction:
- Process JSON → Blueprint (stages, edges, configs)
- Process Run JSON → Job (connectors, input data)
"""

import json
import logging
import re
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime

logger = logging.getLogger(__name__)


def slugify(text: str) -> str:
    """Convert text to slug format: 'Input Form' -> 'input_form'"""
    slug = text.lower().strip()
    slug = re.sub(r'[^a-z0-9]+', '_', slug)
    slug = slug.strip('_')
    return slug


class ProcessParser:
    """
    Parses Process JSON and Process Run JSON into Blueprint and Job formats.
    
    Blueprint: Workflow structure (stages, edges, configurations)
    Job: Execution context (connectors, input data)
    """
    
    @staticmethod
    def parse_process_json(process_json: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parse Process JSON into Blueprint format.
        
        Input Structure (Process JSON / workflow.json):
        {
            "workflow_name": "InvoiceProcessing_v1",
            "version": "1.0",
            "config": {...},
            "stages": [
                {
                    "id": "INTAKE",
                    "mode": "deterministic",
                    "agent": "IngestNode",
                    "instructions": "...",
                    "tools": [...],
                    "output_schema": {...}
                }
            ]
        }
        
        Output (Blueprint):
        {
            "spine_id": "invoice_processing_v1",
            "name": "InvoiceProcessing_v1",
            "stages": ["intake", "understand", ...],
            "stage_configurations": {...},
            "edges": [...]
        }
        """
        spine = process_json.get("spine", process_json.get("stages", []))
        
        # Generate unique stage IDs
        stage_ids = []
        stage_id_counts = {}
        stage_id_map = {}  # Maps label/id -> generated stage_id
        
        for stage in spine:
            label = stage.get("label", stage.get("id", "unknown"))
            base_slug = slugify(label)
            
            # Ensure uniqueness
            if base_slug in stage_id_counts:
                stage_id_counts[base_slug] += 1
                stage_id = f"{base_slug}_{stage_id_counts[base_slug]}"
            else:
                stage_id_counts[base_slug] = 1
                stage_id = base_slug
            
            stage_ids.append(stage_id)
            stage_id_map[label] = stage_id
            # Also map by original ID if different
            if stage.get("id") and stage.get("id") != label:
                stage_id_map[stage.get("id")] = stage_id
        
        # Build stage configurations
        stage_configurations = {}
        for i, stage in enumerate(spine):
            stage_id = stage_ids[i]
            
            # Extract tools from tools or priority_abilities
            tools = []
            for tool in stage.get("tools", stage.get("priority_abilities", [])):
                if isinstance(tool, dict):
                    tools.append({
                        "name": tool.get("name", tool.get("id", "")),
                        "capability": tool.get("capability"),
                        "action": tool.get("action"),
                        "pool_hint": tool.get("pool_hint", []),
                        "config_ref": tool.get("config_ref")
                    })
                else:
                    tools.append({"name": tool})
            
            # Determine execution mode
            mode = stage.get("mode", stage.get("execution_mode", "deterministic"))
            if mode == "deterministic":
                execution_mode = "robotic"
            elif mode == "non-deterministic":
                execution_mode = "agentic"
            else:
                execution_mode = mode
            
            # Build configuration
            stage_configurations[stage_id] = {
                "stage_type": stage.get("id", stage.get("stage", "UNKNOWN")),
                "label": stage.get("label", stage.get("id", stage_id)),
                "execution_mode": execution_mode,
                "mode": mode,  # Keep original mode for reference
                "tools": tools,
                "prompt": stage.get("instructions", stage.get("user_prompt", "")),
                "input_objects": stage.get("input_objects", []),
                "output_schema": stage.get("output_schema", {}),
                "allow_connectors": stage.get("allow_connectors", False),
                "trigger_condition": stage.get("trigger_condition"),
                "branching": stage.get("branching", []),
                "agent": stage.get("agent", ""),
            }
        
        # Build edges
        edges = ProcessParser._build_edges(spine, stage_ids, stage_id_map)
        
        # Extract config
        config = process_json.get("config", {})
        
        blueprint = {
            "spine_id": slugify(process_json.get("workflow_name", process_json.get("name", "workflow"))),
            "name": process_json.get("workflow_name", process_json.get("name", "Workflow")),
            "description": process_json.get("description", ""),
            "version": process_json.get("version", "1.0"),
            "stages": stage_ids,
            "stage_configurations": stage_configurations,
            "edges": edges,
            "config": {
                "match_threshold": config.get("match_threshold", 0.90),
                "two_way_tolerance_pct": config.get("two_way_tolerance_pct", 5),
                "human_review_queue": config.get("human_review_queue", "human_review_queue"),
                "checkpoint_table": config.get("checkpoint_table", "checkpoints"),
                "default_db": config.get("default_db", "sqlite:///./demo.db"),
                "auto_approve_threshold": config.get("auto_approve_threshold", 10000.0),
            },
            "bigtool_pools": process_json.get("tools_hint", {}).get("example_pools", {}),
            "error_handling": process_json.get("error_handling", {}),
            "human_review_api": process_json.get("human_review_api_contract", {}),
            "inputs": process_json.get("inputs", {}),
        }
        
        logger.info(f"✅ Parsed blueprint: {blueprint['name']} with {len(stage_ids)} stages")
        return blueprint
    
    @staticmethod
    def _build_edges(spine: List[Dict], stage_ids: List[str], stage_id_map: Dict[str, str]) -> List[Dict[str, Any]]:
        """Build edge list from spine configuration."""
        edges = []
        
        for i, stage in enumerate(spine):
            stage_id = stage_ids[i]
            stage_type = stage.get("id", stage.get("stage", ""))
            
            # Check for trigger condition (conditional entry)
            trigger = stage.get("trigger_condition")
            if trigger:
                edges.append({
                    "source": stage_ids[i-1] if i > 0 else None,
                    "target": stage_id,
                    "condition": trigger,
                    "type": "conditional"
                })
            
            # Handle branching/conditional routing
            branching = stage.get("branching", [])
            if branching:
                for branch in branching:
                    target_label = branch.get("target", branch.get("next_stage", ""))
                    target_id = stage_id_map.get(target_label, slugify(target_label))
                    edges.append({
                        "source": stage_id,
                        "target": target_id,
                        "condition": branch.get("condition", branch.get("when", "")),
                        "type": "conditional"
                    })
            
            # Add sequential edge to next stage (unless it has branching)
            if i < len(spine) - 1 and not branching:
                # Check if current stage has conditional routing based on type
                if stage_type in ["MATCH_TWO_WAY", "HITL_DECISION"]:
                    # These have implicit conditional routing
                    continue
                
                next_stage_id = stage_ids[i + 1]
                edges.append({
                    "source": stage_id,
                    "target": next_stage_id,
                    "type": "sequential"
                })
        
        return edges
    
    @staticmethod
    def parse_process_run_json(run_json: Dict[str, Any]) -> Dict[str, Any]:
        """
        Parse Process Run JSON into Job format.
        
        Input Structure (Process Run JSON):
        {
            "app_id": "12edsafdadf",
            "run_id": "123212213",
            "input_object": {
                "payload": {...}
            },
            "object_connector_map": {
                "purchase_order": {
                    "objectId": "35d3947a...",
                    "connector_id": "connector_http_po",
                    "action_id": "Send Request",
                    "config": {...}
                }
            }
        }
        
        Output (Job):
        {
            "job_id": "123212213",
            "app_id": "12edsafdadf",
            "invoice_data": {...},
            "input_objects": [...],
            "connectors": {...}
        }
        """
        # Extract input data
        input_object = run_json.get("input_object", {})
        invoice_data = input_object.get("payload", input_object)
        
        # Process connector map
        connectors = {}
        connector_map = run_json.get("object_connector_map", {})
        
        for object_name, connector_config in connector_map.items():
            connector_id = connector_config.get("connector_id", f"connector_{slugify(object_name)}")
            connectors[connector_id] = {
                "connector_id": connector_id,
                "action": connector_config.get("action_id", "Send Request"),
                "object_name": connector_config.get("objectName", object_name),
                "object_id": connector_config.get("objectId"),
                "object_path": connector_config.get("object_path", ""),
                "config": connector_config.get("config", {}),
            }
        
        job = {
            "job_id": run_json.get("run_id", run_json.get("job_id", f"job-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}")),
            "app_id": run_json.get("app_id", "invoice-processor"),
            "invoice_data": invoice_data,
            "input_objects": list(connector_map.keys()),
            "connectors": connectors,
            "metadata": {
                "created_at": datetime.utcnow().isoformat(),
                "source": run_json.get("source", "api"),
            }
        }
        
        logger.info(f"✅ Parsed job: {job['job_id']} with {len(connectors)} connectors")
        return job
    
    @staticmethod
    def get_stage_by_type(blueprint: Dict[str, Any], stage_type: str) -> Optional[str]:
        """Find stage ID by stage type."""
        for stage_id, config in blueprint.get("stage_configurations", {}).items():
            if config.get("stage_type") == stage_type:
                return stage_id
        return None
    
    @staticmethod
    def get_conditional_routes(blueprint: Dict[str, Any]) -> Dict[str, Dict[str, str]]:
        """
        Get conditional routing for stages.
        Returns: {stage_id: {condition: next_stage}}
        """
        routes = {}
        
        for stage_id, config in blueprint.get("stage_configurations", {}).items():
            stage_type = config.get("stage_type", "")
            
            # Default routing for known conditional stages
            if stage_type == "MATCH_TWO_WAY":
                routes[stage_id] = {
                    "MATCHED": ProcessParser.get_stage_by_type(blueprint, "RECONCILE") or "reconcile",
                    "FAILED": ProcessParser.get_stage_by_type(blueprint, "CHECKPOINT_HITL") or "checkpoint_hitl"
                }
            elif stage_type == "HITL_DECISION":
                routes[stage_id] = {
                    "ACCEPT": ProcessParser.get_stage_by_type(blueprint, "RECONCILE") or "reconcile",
                    "REJECT": ProcessParser.get_stage_by_type(blueprint, "COMPLETE") or "complete"
                }
            
            # Add explicit branching
            for branch in config.get("branching", []):
                if stage_id not in routes:
                    routes[stage_id] = {}
                condition = branch.get("condition", branch.get("when", "default"))
                target = branch.get("target", branch.get("next_stage", ""))
                routes[stage_id][condition] = slugify(target)
        
        return routes


def load_and_parse_workflow(config_path: str = "workflow.json") -> Dict[str, Any]:
    """
    Load workflow.json and parse into Blueprint format.
    
    Args:
        config_path: Path to workflow.json file
        
    Returns:
        Parsed blueprint dictionary
    """
    with open(config_path, "r") as f:
        process_json = json.load(f)
    
    return ProcessParser.parse_process_json(process_json)


def create_job_from_invoice(invoice_payload: Dict[str, Any], connectors: Dict[str, Any] = None) -> Dict[str, Any]:
    """
    Create a Job from invoice payload.
    
    Args:
        invoice_payload: Invoice data
        connectors: Optional connector configurations
        
    Returns:
        Job dictionary ready for workflow execution
    """
    run_json = {
        "input_object": {
            "payload": invoice_payload
        },
        "object_connector_map": connectors or {}
    }
    
    return ProcessParser.parse_process_run_json(run_json)
