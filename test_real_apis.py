#!/usr/bin/env python3
"""
Test Script - Real APIs
Tests the real API integrations.
"""

import asyncio
import logging
import os
import sys

# Load environment variables
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def print_header(title: str):
    print("\n" + "=" * 70)
    print(f"  {title}")
    print("=" * 70)


def print_status(key: str, value: str):
    status = "✅" if value and not value.startswith("❌") else "❌"
    print(f"   {status} {key}: {value}")


async def test_real_apis():
    """Test all real API integrations"""
    from real_apis import api_manager
    
    print_header("REAL API INTEGRATION TEST")
    
    # Check API keys
    print("\n📋 API Keys Status:")
    keys = {
        "OCR_SPACE_API_KEY": os.getenv("OCR_SPACE_API_KEY", ""),
        "RESEND_API_KEY": os.getenv("RESEND_API_KEY", ""),
        "SLACK_WEBHOOK_URL": os.getenv("SLACK_WEBHOOK_URL", ""),
        "DISCORD_WEBHOOK_URL": os.getenv("DISCORD_WEBHOOK_URL", ""),
        "HUNTER_API_KEY": os.getenv("HUNTER_API_KEY", "")
    }
    
    for key, value in keys.items():
        status = "✅ Set" if value else "❌ Not set (demo mode)"
        print(f"   {key}: {status}")
    
    # Test OCR
    print_header("TEST 1: OCR (OCR.space)")
    ocr_result = await api_manager.ocr_extract({
        "file_url": None  # Will use sample invoice
    })
    print(f"   API: {ocr_result.get('api')}")
    print(f"   Success: {ocr_result.get('success')}")
    print(f"   Text Length: {len(ocr_result.get('text', ''))} chars")
    if ocr_result.get('note'):
        print(f"   Note: {ocr_result.get('note')}")
    
    # Test Enrichment
    print_header("TEST 2: Enrichment (Hunter.io)")
    enrich_result = await api_manager.enrich_vendor({
        "vendor_name": "Anthropic",
        "domain": "anthropic.com"
    })
    print(f"   API: {enrich_result.get('api')}")
    print(f"   Success: {enrich_result.get('success')}")
    print(f"   Data: {enrich_result.get('enrichment_data', {}).get('company_name')}")
    if enrich_result.get('note'):
        print(f"   Note: {enrich_result.get('note')}")
    
    # Test Email
    print_header("TEST 3: Email (Resend)")
    email_result = await api_manager.send_email({
        "to": "test@example.com",
        "subject": "Test Invoice Notification",
        "body": "This is a test email from the invoice processor."
    })
    print(f"   API: {email_result.get('api')}")
    print(f"   Success: {email_result.get('success')}")
    if email_result.get('message_id'):
        print(f"   Message ID: {email_result.get('message_id')}")
    if email_result.get('note'):
        print(f"   Note: {email_result.get('note')}")
    
    # Test Slack
    print_header("TEST 4: Slack Notification")
    slack_result = await api_manager.send_slack_notification({
        "invoice_id": "INV-TEST-001",
        "vendor_name": "Test Vendor",
        "amount": 15000,
        "status": "COMPLETED"
    })
    print(f"   API: {slack_result.get('api')}")
    print(f"   Success: {slack_result.get('success')}")
    if slack_result.get('note'):
        print(f"   Note: {slack_result.get('note')}")
    
    # Test Discord
    print_header("TEST 5: Discord Notification")
    discord_result = await api_manager.send_discord_notification({
        "invoice_id": "INV-TEST-001",
        "vendor_name": "Test Vendor",
        "amount": 15000,
        "status": "COMPLETED"
    })
    print(f"   API: {discord_result.get('api')}")
    print(f"   Success: {discord_result.get('success')}")
    if discord_result.get('note'):
        print(f"   Note: {discord_result.get('note')}")
    
    # Summary
    print_header("API CALLS LOG")
    for call in api_manager.get_api_calls_log():
        status = "✅" if call.get('success') else "❌"
        print(f"   {status} {call.get('capability')} via {call.get('api')}")


async def test_full_workflow():
    """Test full workflow with real APIs"""
    from mcp_clients import execute_ability
    from bigtool import bigtool, clear_tool_selections
    
    print_header("FULL WORKFLOW TEST WITH REAL APIs")
    
    clear_tool_selections()
    
    invoice = {
        "invoice_id": "INV-REAL-001",
        "vendor_name": "Acme Corporation",
        "vendor_tax_id": "TAX-123456789",
        "invoice_date": "2024-01-15",
        "due_date": "2024-02-15",
        "amount": 15000.00,
        "currency": "USD",
        "line_items": [
            {"desc": "Consulting Services", "qty": 100, "unit_price": 150.0, "total": 15000.0}
        ],
        "attachments": ["invoice.pdf"]
    }
    
    print(f"\n📄 Invoice: {invoice['invoice_id']}")
    print(f"   Vendor: {invoice['vendor_name']}")
    print(f"   Amount: ${invoice['amount']:,.2f}")
    
    # Test each ATLAS operation
    print("\n🔍 Testing ATLAS Operations (Real APIs):\n")
    
    # 1. OCR
    print("1️⃣  OCR Extract...")
    ocr = await execute_ability("ATLAS", "ocr_extract", {"attachments": invoice["attachments"]})
    print(f"   → API: {ocr.get('api')} | Confidence: {ocr.get('confidence', 0):.2%}")
    
    # 2. Enrichment
    print("2️⃣  Vendor Enrichment...")
    enrich = await execute_ability("ATLAS", "enrich_vendor", {"vendor_name": invoice["vendor_name"]})
    print(f"   → API: {enrich.get('api')} | Verified: {enrich.get('verified')}")
    
    # 3. Fetch PO
    print("3️⃣  Fetch PO...")
    po = await execute_ability("ATLAS", "fetch_po", {
        "invoice_id": invoice["invoice_id"],
        "line_items": invoice["line_items"]
    })
    print(f"   → API: {po.get('api')} | POs Found: {len(po.get('matched_pos', []))}")
    
    # 4. Post to ERP
    print("4️⃣  Post to ERP...")
    post = await execute_ability("ATLAS", "post_to_erp", {
        "invoice_id": invoice["invoice_id"],
        "accounting_entries": []
    })
    print(f"   → API: {post.get('api')} | TXN: {post.get('erp_txn_id')}")
    
    # 5. Notify Vendor
    print("5️⃣  Notify Vendor (Email)...")
    vendor = await execute_ability("ATLAS", "notify_vendor", {
        "invoice_id": invoice["invoice_id"],
        "vendor_name": invoice["vendor_name"],
        "amount": invoice["amount"]
    })
    print(f"   → API: {vendor.get('api')} | Status: {vendor.get('status')}")
    
    # 6. Notify Finance
    print("6️⃣  Notify Finance (Slack/Discord)...")
    finance = await execute_ability("ATLAS", "notify_finance_team", {
        "invoice_id": invoice["invoice_id"],
        "amount": invoice["amount"],
        "vendor_name": invoice["vendor_name"]
    })
    print(f"   → Channels: {finance.get('channels_notified', 0)} notified")
    
    # Bigtool selections
    print_header("BIGTOOL SELECTIONS")
    for sel in bigtool.get_selection_log():
        print(f"   {sel['capability']} → {sel['selected']}")
        print(f"      {sel['description']}")


def main():
    print("\n" + "🔌 REAL API INTEGRATION TEST " + "🔌")
    print("=" * 70)
    
    try:
        asyncio.run(test_real_apis())
        asyncio.run(test_full_workflow())
        
        print_header("TEST COMPLETE")
        print("\n✅ All API tests completed!")
        print("\nTo enable real APIs, create a .env file with your API keys:")
        print("   cp .env.example .env")
        print("   # Edit .env with your keys")
        
    except Exception as e:
        logger.error(f"Test failed: {str(e)}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
