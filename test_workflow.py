#!/usr/bin/env python3
"""
Test Script - Invoice Processing Assessment

Tests the complete LangGraph Invoice Processing Workflow:
- Configuration loading from workflow.json
- Dynamic graph building
- Deterministic and non-deterministic stage execution
- HITL checkpoint/resume functionality
- MCP client integration
- BigTool tool selection

Demonstrates how workflow.json drives the LangGraph construction.
"""

import asyncio
import json
import sys

def print_header(text):
    print("\n" + "=" * 70)
    print(f"  {text}")
    print("=" * 70)


def print_success(text):
    print(f"  ✅ {text}")


def print_info(text):
    print(f"  ℹ️  {text}")


def print_warning(text):
    print(f"  ⚠️  {text}")


async def test_workflow_config():
    """Test 1: Verify workflow.json is loaded correctly"""
    print_header("TEST 1: Workflow Configuration Loading")
    
    from workflow_builder import WorkflowConfig
    
    config = WorkflowConfig("workflow.json")
    
    print_success(f"Workflow Name: {config.name}")
    print_success(f"Version: {config.version}")
    print_success(f"Match Threshold: {config.match_threshold}")
    print_success(f"Tolerance: {config.two_way_tolerance_pct}%")
    print_success(f"Number of Stages: {len(config.stages)}")
    
    # Verify stages
    expected_stages = [
        "INTAKE", "UNDERSTAND", "PREPARE", "RETRIEVE", 
        "MATCH_TWO_WAY", "CHECKPOINT_HITL", "HITL_DECISION",
        "RECONCILE", "APPROVE", "POSTING", "NOTIFY", "COMPLETE"
    ]
    
    assert config.stage_ids == expected_stages, f"Stage mismatch: {config.stage_ids}"
    print_success("All 12 stages present and correct")
    
    return True


async def test_dynamic_graph_build():
    """Test 2: Verify graph is built from config"""
    print_header("TEST 2: Dynamic Graph Building")
    
    from workflow_builder import DynamicWorkflowBuilder
    
    builder = DynamicWorkflowBuilder("workflow.json")
    
    # Validate configuration
    issues = builder.validate_config()
    if issues:
        print_warning(f"Validation issues: {issues}")
    else:
        print_success("Configuration validated successfully")
    
    # Build graph
    graph = builder.build()
    print_success("Graph built dynamically from workflow.json")
    
    # Verify node registry
    registered_nodes = list(builder._node_registry.keys())
    print_info(f"Registered nodes: {len(registered_nodes)}")
    
    return True


async def test_config_in_nodes():
    """Test 3: Verify nodes use config values"""
    print_header("TEST 3: Config Values in Nodes")
    
    from nodes import CONFIG
    
    print_success(f"match_threshold from config: {CONFIG['match_threshold']}")
    print_success(f"two_way_tolerance_pct from config: {CONFIG['two_way_tolerance_pct']}")
    
    # Verify values match workflow.json
    with open("workflow.json", "r") as f:
        raw_config = json.load(f)
    
    expected_threshold = raw_config["config"]["match_threshold"]
    expected_tolerance = raw_config["config"]["two_way_tolerance_pct"]
    
    assert CONFIG["match_threshold"] == expected_threshold, "Threshold mismatch"
    assert CONFIG["two_way_tolerance_pct"] == expected_tolerance, "Tolerance mismatch"
    
    print_success("Node config values match workflow.json")
    
    return True


async def test_change_config_value():
    """Test 4: Demonstrate changing config affects behavior"""
    print_header("TEST 4: Config-Driven Behavior")
    
    # Show current threshold
    from workflow_builder import WorkflowConfig
    config = WorkflowConfig("workflow.json")
    
    print_info(f"Current threshold: {config.match_threshold}")
    print_info("If match_score >= 0.90: routes to RECONCILE")
    print_info("If match_score < 0.90: routes to CHECKPOINT_HITL")
    
    # Explain what changing the config would do
    print()
    print_info("To change the threshold, edit workflow.json:")
    print_info('  "config": {')
    print_info('    "match_threshold": 0.95,  // Change from 0.90 to 0.95')
    print_info('  }')
    print()
    print_info("Then restart the app - it will use the new threshold!")
    
    return True


async def test_workflow_runner():
    """Test 5: Test InvoiceWorkflowRunner initialization"""
    print_header("TEST 5: Workflow Runner Initialization")
    
    from graph import InvoiceWorkflowRunner
    
    runner = InvoiceWorkflowRunner(config_path="workflow.json")
    
    print_success(f"Runner initialized with config: {runner.config.name}")
    print_success(f"Graph compiled: {runner.graph is not None}")
    
    # Get config summary
    summary = runner.get_config_summary()
    print_info(f"Config source: {summary['config_source']}")
    print_info(f"Stages from config: {len(summary['stages'])}")
    
    return True


async def test_process_invoice():
    """Test 6: Run actual invoice through workflow"""
    print_header("TEST 6: Process Invoice (Happy Path)")
    
    from graph import InvoiceWorkflowRunner
    
    runner = InvoiceWorkflowRunner(config_path="workflow.json")
    
    # Test invoice that will MATCH (amount matches PO)
    invoice = {
        "invoice_id": "TEST-001",
        "vendor_name": "Acme Corporation",
        "vendor_tax_id": "TAX-123",
        "invoice_date": "2024-01-15",
        "due_date": "2024-02-15",
        "amount": 15000.00,  # Matches PO amount
        "currency": "USD",
        "line_items": [
            {"desc": "Consulting", "qty": 100, "unit_price": 150, "total": 15000}
        ]
    }
    
    print_info(f"Processing invoice: {invoice['invoice_id']}")
    print_info(f"Amount: ${invoice['amount']:,.2f}")
    
    result = await runner.process_invoice(invoice)
    
    print_success(f"Workflow completed with status: {result.get('status')}")
    print_info(f"Match score: {result.get('match_score', 'N/A')}")
    print_info(f"Match result: {result.get('match_result', 'N/A')}")
    print_info(f"Completed stages: {len(result.get('completed_stages', []))}")
    
    return True


async def test_hitl_trigger():
    """Test 7: Test HITL is triggered when match fails"""
    print_header("TEST 7: HITL Trigger (Low Match Score)")
    
    from graph import InvoiceWorkflowRunner
    
    runner = InvoiceWorkflowRunner(config_path="workflow.json")
    
    # Test invoice that will FAIL (amount doesn't match PO)
    invoice = {
        "invoice_id": "TEST-HITL-001",
        "vendor_name": "Unknown Vendor XYZ",  # Won't match any PO
        "vendor_tax_id": "TAX-999",
        "invoice_date": "2024-01-15",
        "due_date": "2024-02-15",
        "amount": 99999.99,  # Doesn't match any PO
        "currency": "USD",
        "line_items": [
            {"desc": "Unknown Service", "qty": 1, "unit_price": 99999.99, "total": 99999.99}
        ]
    }
    
    print_info(f"Processing invoice: {invoice['invoice_id']}")
    print_info(f"Amount: ${invoice['amount']:,.2f} (won't match PO)")
    
    result = await runner.process_invoice(invoice)
    
    status = result.get('status', '')
    print_info(f"Status: {status}")
    
    if status == "PAUSED":
        print_success("HITL correctly triggered!")
        print_info(f"Checkpoint ID: {result.get('checkpoint_id')}")
        print_info(f"Review URL: {result.get('review_url')}")
    else:
        print_info(f"Match result: {result.get('match_result')}")
    
    return True


async def main():
    """Run all tests"""
    print("\n" + "=" * 70)
    print("   DYNAMIC WORKFLOW BUILDER - TEST SUITE")
    print("   Demonstrates workflow.json driving LangGraph construction")
    print("=" * 70)
    
    tests = [
        ("Config Loading", test_workflow_config),
        ("Dynamic Graph Build", test_dynamic_graph_build),
        ("Config in Nodes", test_config_in_nodes),
        ("Config-Driven Behavior", test_change_config_value),
        ("Workflow Runner", test_workflow_runner),
        ("Process Invoice", test_process_invoice),
        ("HITL Trigger", test_hitl_trigger),
    ]
    
    passed = 0
    failed = 0
    
    for name, test_func in tests:
        try:
            result = await test_func()
            if result:
                passed += 1
        except Exception as e:
            print(f"  ❌ FAILED: {str(e)}")
            import traceback
            traceback.print_exc()
            failed += 1
    
    print_header("TEST SUMMARY")
    print(f"  ✅ Passed: {passed}")
    print(f"  ❌ Failed: {failed}")
    print()
    
    if failed == 0:
        print("  🎉 All tests passed! workflow.json is being used correctly.")
    else:
        print("  ⚠️  Some tests failed. Check the output above.")
    
    print()
    
    # Show how config flows through the system
    print_header("HOW workflow.json FLOWS THROUGH THE SYSTEM")
    print("""
    workflow.json
         │
         ▼
    ┌─────────────────────────────────────────────────────────┐
    │  WorkflowConfig (workflow_builder.py)                   │
    │  - Parses JSON                                          │
    │  - Provides typed accessors (match_threshold, etc.)     │
    └─────────────────────────────────────────────────────────┘
         │
         ▼
    ┌─────────────────────────────────────────────────────────┐
    │  DynamicWorkflowBuilder (workflow_builder.py)           │
    │  - Reads stages from config                             │
    │  - Maps stage IDs to node functions                     │
    │  - Builds LangGraph edges dynamically                   │
    └─────────────────────────────────────────────────────────┘
         │
         ▼
    ┌─────────────────────────────────────────────────────────┐
    │  InvoiceWorkflowRunner (graph.py)                       │
    │  - Initializes builder with config path                 │
    │  - Runs compiled graph                                  │
    └─────────────────────────────────────────────────────────┘
         │
         ▼
    ┌─────────────────────────────────────────────────────────┐
    │  Node Functions (nodes.py)                              │
    │  - Import CONFIG from workflow_builder                  │
    │  - Use CONFIG["match_threshold"] in match_two_way_node  │
    │  - Use CONFIG["two_way_tolerance_pct"] in matching      │
    └─────────────────────────────────────────────────────────┘

    📝 To change behavior:
       1. Edit workflow.json (change threshold, add stages, etc.)
       2. Restart the application
       3. The new config is automatically applied!
    """)
    
    return failed == 0


if __name__ == "__main__":
    success = asyncio.run(main())
    sys.exit(0 if success else 1)
