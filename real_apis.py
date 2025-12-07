"""
Real API Implementations
Actual working APIs for ATLAS server operations.

APIs Used:
- OCR: OCR.space (free tier: 25,000 requests/month)
- Email: Resend (free tier: 100 emails/day)
- Notifications: Slack/Discord webhooks (free)
- Enrichment: Hunter.io (free tier: 25 requests/month)
"""

import os
import json
import logging
import httpx
from typing import Dict, Any, Optional
from datetime import datetime
from abc import ABC, abstractmethod

logger = logging.getLogger(__name__)

# Load environment variables
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


# =============================================================================
# BASE CLASS
# =============================================================================

class RealAPIClient(ABC):
    """Base class for real API clients"""
    
    @abstractmethod
    async def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        pass


# =============================================================================
# OCR API - OCR.space
# Free tier: 25,000 requests/month
# Get key at: https://ocr.space/ocrapi
# =============================================================================

class OCRSpaceAPI(RealAPIClient):
    """
    OCR.space - Free OCR API
    Docs: https://ocr.space/ocrapi
    """
    
    API_URL = "https://api.ocr.space/parse/image"
    
    async def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        api_key = os.getenv("OCR_SPACE_API_KEY")
        
        if not api_key:
            logger.warning("⚠️ OCR_SPACE_API_KEY not set - using demo mode")
            return self._demo_response(params)
        
        async with httpx.AsyncClient(timeout=60.0) as client:
            try:
                # Prepare request data
                data = {
                    "apikey": api_key,
                    "language": "eng",
                    "isOverlayRequired": False,
                    "scale": True,
                    "OCREngine": 2
                }
                
                # Check if we have a URL or base64 content
                if params.get("file_url"):
                    data["url"] = params["file_url"]
                elif params.get("base64_image"):
                    data["base64Image"] = f"data:image/png;base64,{params['base64_image']}"
                else:
                    # Use a sample invoice for demo
                    data["url"] = "https://www.invoicesimple.com/wp-content/uploads/2018/06/Sample-Invoice-printable.png"
                
                logger.info(f"🔍 Calling OCR.space API...")
                response = await client.post(self.API_URL, data=data)
                result = response.json()
                
                if result.get("IsErroredOnProcessing"):
                    error_msg = result.get("ErrorMessage", ["Unknown error"])
                    logger.error(f"❌ OCR.space error: {error_msg}")
                    return {
                        "success": False,
                        "error": str(error_msg),
                        "api": "ocr.space"
                    }
                
                # Extract parsed text
                parsed_text = ""
                confidence = 0.0
                
                if result.get("ParsedResults"):
                    parsed_result = result["ParsedResults"][0]
                    parsed_text = parsed_result.get("ParsedText", "")
                    # OCR.space doesn't return confidence directly, estimate from exit code
                    confidence = 0.95 if parsed_result.get("FileParseExitCode") == 1 else 0.7
                
                logger.info(f"✅ OCR.space extracted {len(parsed_text)} characters")
                
                return {
                    "success": True,
                    "text": parsed_text,
                    "confidence": confidence,
                    "api": "ocr.space",
                    "pages_processed": len(result.get("ParsedResults", []))
                }
                
            except httpx.TimeoutException:
                logger.error("❌ OCR.space timeout")
                return {"success": False, "error": "API timeout", "api": "ocr.space"}
            except Exception as e:
                logger.error(f"❌ OCR.space error: {str(e)}")
                return {"success": False, "error": str(e), "api": "ocr.space"}
    
    def _demo_response(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Demo response when no API key is set"""
        return {
            "success": True,
            "text": """INVOICE
Invoice #: INV-2024-001
Date: January 15, 2024
Due Date: February 15, 2024

Bill To:
Acme Corporation
123 Business Street
New York, NY 10001

Description                 Qty    Unit Price    Amount
---------------------------------------------------------
Consulting Services         100    $150.00       $15,000.00

Subtotal:                                        $15,000.00
Tax (0%):                                        $0.00
Total:                                           $15,000.00

Payment Terms: Net 30
PO Reference: PO-2024-001
""",
            "confidence": 0.95,
            "api": "ocr.space (demo mode)",
            "note": "Set OCR_SPACE_API_KEY for real OCR"
        }


# =============================================================================
# EMAIL API - Gmail SMTP (Recommended)
# Uses your Gmail with App Password - emails go directly to your inbox!
# =============================================================================

class GmailSMTPAPI(RealAPIClient):
    """
    Gmail SMTP - Send emails via your own Gmail account.
    
    This ensures emails arrive in your inbox (no spam filtering issues).
    Uses the same App Password as IMAP receiving.
    """
    
    SMTP_HOST = "smtp.gmail.com"
    SMTP_PORT = 587  # TLS
    
    async def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        email_address = os.getenv("IMAP_EMAIL")
        app_password = os.getenv("IMAP_PASSWORD")
        
        if not email_address or not app_password:
            logger.warning("⚠️ IMAP_EMAIL or IMAP_PASSWORD not set - falling back to Resend")
            return {"success": False, "error": "Gmail SMTP not configured", "api": "gmail_smtp"}
        
        try:
            import smtplib
            from email.mime.text import MIMEText
            from email.mime.multipart import MIMEMultipart
            
            # Build email
            msg = MIMEMultipart("alternative")
            msg["Subject"] = params.get("subject", "Invoice Processing Notification")
            msg["From"] = email_address
            msg["To"] = email_address  # Send to yourself
            
            # Plain text version
            text_body = params.get("body", "Invoice has been processed.")
            part1 = MIMEText(text_body, "plain")
            msg.attach(part1)
            
            # HTML version
            html_body = params.get("html_body") or f"<p>{text_body}</p>"
            part2 = MIMEText(html_body, "html")
            msg.attach(part2)
            
            logger.info(f"📧 Sending email via Gmail SMTP to {email_address}...")
            
            # Send via SMTP (run in thread to not block)
            import asyncio
            loop = asyncio.get_event_loop()
            
            def send_email():
                with smtplib.SMTP(self.SMTP_HOST, self.SMTP_PORT) as server:
                    server.starttls()
                    server.login(email_address, app_password.replace(" ", ""))  # Remove spaces from app password
                    server.sendmail(email_address, email_address, msg.as_string())
                return True
            
            await loop.run_in_executor(None, send_email)
            
            logger.info(f"✅ Email sent via Gmail SMTP!")
            return {
                "success": True,
                "message_id": f"gmail-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}",
                "to": email_address,
                "api": "gmail_smtp"
            }
            
        except Exception as e:
            logger.error(f"❌ Gmail SMTP error: {str(e)}")
            return {"success": False, "error": str(e), "api": "gmail_smtp"}
    
    def _demo_response(self, params: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "success": True,
            "message_id": f"demo-gmail-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}",
            "api": "gmail_smtp (demo mode)",
            "note": "Set IMAP_EMAIL and IMAP_PASSWORD for real emails"
        }


# =============================================================================
# EMAIL API - Resend (Fallback)
# Free tier: 100 emails/day, 3,000/month
# Get key at: https://resend.com
# =============================================================================

class ResendEmailAPI(RealAPIClient):
    """
    Resend - Modern email API
    Docs: https://resend.com/docs
    
    NOTE: Free tier can only send to your own verified email!
    All emails are routed to FINANCE_TEAM_EMAIL or IMAP_EMAIL.
    """
    
    API_URL = "https://api.resend.com/emails"
    
    async def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        api_key = os.getenv("RESEND_API_KEY")
        
        if not api_key:
            logger.warning("⚠️ RESEND_API_KEY not set - using demo mode")
            return self._demo_response(params)
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                from_email = os.getenv("NOTIFICATION_FROM_EMAIL", "onboarding@resend.dev")
                
                # IMPORTANT: Resend free tier can ONLY send to your own email!
                # Always use FINANCE_TEAM_EMAIL or IMAP_EMAIL as recipient
                your_email = os.getenv("FINANCE_TEAM_EMAIL") or os.getenv("IMAP_EMAIL")
                
                if not your_email:
                    logger.warning("⚠️ No FINANCE_TEAM_EMAIL or IMAP_EMAIL set - email will fail")
                    return {
                        "success": False,
                        "error": "No recipient email configured. Set FINANCE_TEAM_EMAIL in .env",
                        "api": "resend"
                    }
                
                # Get original intended recipient for logging/subject
                original_recipient = params.get("to", "unknown")
                
                # Modify subject to show who this was meant for (if different)
                subject = params.get("subject", "Invoice Processing Notification")
                if original_recipient and original_recipient != your_email:
                    subject = f"[For: {original_recipient}] {subject}"
                
                email_data = {
                    "from": from_email,
                    "to": [your_email],  # Always send to YOUR email on free tier
                    "subject": subject,
                    "html": params.get("html_body") or f"<p>{params.get('body', 'Invoice has been processed.')}</p>",
                    "text": params.get("body", "Invoice has been processed.")
                }
                
                logger.info(f"📧 Sending email via Resend to {your_email} (original: {original_recipient})...")
                
                response = await client.post(
                    self.API_URL,
                    headers={
                        "Authorization": f"Bearer {api_key}",
                        "Content-Type": "application/json"
                    },
                    json=email_data
                )
                
                result = response.json()
                
                if response.status_code in [200, 201]:
                    logger.info(f"✅ Email sent! ID: {result.get('id')}")
                    return {
                        "success": True,
                        "message_id": result.get("id"),
                        "to": your_email,
                        "original_recipient": original_recipient,
                        "api": "resend",
                        "note": "Free tier - all emails sent to your address"
                    }
                else:
                    logger.error(f"❌ Resend error: {result}")
                    return {
                        "success": False,
                        "error": result.get("message", "Email failed"),
                        "api": "resend"
                    }
                    
            except Exception as e:
                logger.error(f"❌ Resend error: {str(e)}")
                return {"success": False, "error": str(e), "api": "resend"}
    
    def _demo_response(self, params: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "success": True,
            "message_id": f"demo-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}",
            "api": "resend (demo mode)",
            "note": "Set RESEND_API_KEY for real emails"
        }


# =============================================================================
# SLACK NOTIFICATIONS
# Free: Create webhook at https://api.slack.com/messaging/webhooks
# =============================================================================

class SlackWebhookAPI(RealAPIClient):
    """
    Slack Incoming Webhook
    Docs: https://api.slack.com/messaging/webhooks
    """
    
    async def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        webhook_url = os.getenv("SLACK_WEBHOOK_URL")
        
        if not webhook_url:
            logger.warning("⚠️ SLACK_WEBHOOK_URL not set - using demo mode")
            return self._demo_response(params)
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                # Build Slack message
                invoice_id = params.get("invoice_id", "N/A")
                vendor = params.get("vendor_name", "Unknown")
                amount = params.get("amount", 0)
                status = params.get("status", "Processed")
                
                message = {
                    "blocks": [
                        {
                            "type": "header",
                            "text": {
                                "type": "plain_text",
                                "text": "📄 Invoice Processing Update",
                                "emoji": True
                            }
                        },
                        {
                            "type": "section",
                            "fields": [
                                {"type": "mrkdwn", "text": f"*Invoice ID:*\n{invoice_id}"},
                                {"type": "mrkdwn", "text": f"*Status:*\n{status}"},
                                {"type": "mrkdwn", "text": f"*Vendor:*\n{vendor}"},
                                {"type": "mrkdwn", "text": f"*Amount:*\n${amount:,.2f}"}
                            ]
                        },
                        {
                            "type": "context",
                            "elements": [
                                {
                                    "type": "mrkdwn",
                                    "text": f"Processed at {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}"
                                }
                            ]
                        }
                    ]
                }
                
                # Add custom message if provided
                if params.get("message"):
                    message["blocks"].insert(1, {
                        "type": "section",
                        "text": {"type": "mrkdwn", "text": params["message"]}
                    })
                
                logger.info(f"🔔 Sending Slack notification...")
                
                response = await client.post(webhook_url, json=message)
                
                if response.status_code == 200:
                    logger.info("✅ Slack notification sent!")
                    return {
                        "success": True,
                        "api": "slack",
                        "status": "sent"
                    }
                else:
                    logger.error(f"❌ Slack error: {response.text}")
                    return {
                        "success": False,
                        "error": response.text,
                        "api": "slack"
                    }
                    
            except Exception as e:
                logger.error(f"❌ Slack error: {str(e)}")
                return {"success": False, "error": str(e), "api": "slack"}
    
    def _demo_response(self, params: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "success": True,
            "api": "slack (demo mode)",
            "note": "Set SLACK_WEBHOOK_URL for real notifications"
        }


# =============================================================================
# DISCORD NOTIFICATIONS
# Free: Create webhook in Discord server settings
# =============================================================================

class DiscordWebhookAPI(RealAPIClient):
    """
    Discord Webhook
    Create in: Server Settings → Integrations → Webhooks
    """
    
    async def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        webhook_url = os.getenv("DISCORD_WEBHOOK_URL")
        
        if not webhook_url:
            logger.warning("⚠️ DISCORD_WEBHOOK_URL not set - using demo mode")
            return self._demo_response(params)
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                invoice_id = params.get("invoice_id", "N/A")
                vendor = params.get("vendor_name", "Unknown")
                amount = params.get("amount", 0)
                status = params.get("status", "Processed")
                
                # Discord embed message
                message = {
                    "embeds": [{
                        "title": "📄 Invoice Processing Update",
                        "color": 5814783,  # Green
                        "fields": [
                            {"name": "Invoice ID", "value": invoice_id, "inline": True},
                            {"name": "Status", "value": status, "inline": True},
                            {"name": "Vendor", "value": vendor, "inline": True},
                            {"name": "Amount", "value": f"${amount:,.2f}", "inline": True}
                        ],
                        "footer": {
                            "text": f"Processed at {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}"
                        }
                    }]
                }
                
                if params.get("message"):
                    message["content"] = params["message"]
                
                logger.info(f"🔔 Sending Discord notification...")
                
                response = await client.post(webhook_url, json=message)
                
                if response.status_code in [200, 204]:
                    logger.info("✅ Discord notification sent!")
                    return {"success": True, "api": "discord", "status": "sent"}
                else:
                    return {"success": False, "error": response.text, "api": "discord"}
                    
            except Exception as e:
                logger.error(f"❌ Discord error: {str(e)}")
                return {"success": False, "error": str(e), "api": "discord"}
    
    def _demo_response(self, params: Dict[str, Any]) -> Dict[str, Any]:
        return {
            "success": True,
            "api": "discord (demo mode)",
            "note": "Set DISCORD_WEBHOOK_URL for real notifications"
        }


# =============================================================================
# VENDOR ENRICHMENT - Hunter.io
# Free tier: 25 requests/month
# Get key at: https://hunter.io
# =============================================================================

class HunterIOAPI(RealAPIClient):
    """
    Hunter.io - Company & Email enrichment
    Docs: https://hunter.io/api-documentation
    """
    
    DOMAIN_SEARCH_URL = "https://api.hunter.io/v2/domain-search"
    COMPANY_SEARCH_URL = "https://api.hunter.io/v2/companies/search"
    
    async def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        api_key = os.getenv("HUNTER_API_KEY")
        
        if not api_key:
            logger.warning("⚠️ HUNTER_API_KEY not set - using demo mode")
            return self._demo_response(params)
        
        async with httpx.AsyncClient(timeout=30.0) as client:
            try:
                vendor_name = params.get("vendor_name", "")
                domain = params.get("domain", "")
                
                # If no domain, try to guess from company name
                if not domain and vendor_name:
                    # Simple domain guess (in production, use a proper algorithm)
                    domain = vendor_name.lower().replace(" ", "").replace(",", "").replace(".", "") + ".com"
                
                logger.info(f"🔍 Enriching vendor via Hunter.io: {domain}")
                
                response = await client.get(
                    self.DOMAIN_SEARCH_URL,
                    params={
                        "domain": domain,
                        "api_key": api_key
                    }
                )
                
                result = response.json()
                
                if response.status_code == 200 and result.get("data"):
                    data = result["data"]
                    logger.info(f"✅ Hunter.io found: {data.get('organization', 'Unknown')}")
                    
                    return {
                        "success": True,
                        "api": "hunter.io",
                        "enrichment_data": {
                            "company_name": data.get("organization"),
                            "domain": data.get("domain"),
                            "industry": data.get("industry"),
                            "company_type": data.get("company_type"),
                            "country": data.get("country"),
                            "emails_found": len(data.get("emails", [])),
                            "linkedin": data.get("linkedin"),
                            "twitter": data.get("twitter"),
                            "facebook": data.get("facebook")
                        },
                        "verified": True
                    }
                else:
                    logger.warning(f"⚠️ Hunter.io: No data found for {domain}")
                    return self._demo_response(params)
                    
            except Exception as e:
                logger.error(f"❌ Hunter.io error: {str(e)}")
                return {"success": False, "error": str(e), "api": "hunter.io"}
    
    def _demo_response(self, params: Dict[str, Any]) -> Dict[str, Any]:
        vendor = params.get("vendor_name", "Unknown")
        return {
            "success": True,
            "api": "hunter.io (demo mode)",
            "enrichment_data": {
                "company_name": vendor,
                "domain": f"{vendor.lower().replace(' ', '')}.com",
                "industry": "Technology",
                "country": "United States",
                "emails_found": 0,
                "verified": False
            },
            "note": "Set HUNTER_API_KEY for real enrichment"
        }


# =============================================================================
# ERP MOCK (Would be SAP/NetSuite in production)
# =============================================================================

class MockERPAPI(RealAPIClient):
    """
    Mock ERP API
    In production, replace with SAP Business One, NetSuite, or similar
    """
    
    async def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        operation = params.get("operation", "fetch_po")
        
        if operation == "fetch_po":
            return {
                "success": True,
                "api": "mock_erp",
                "data": {
                    "po_number": f"PO-{params.get('invoice_id', '001')}",
                    "amount": params.get("po_amount", params.get("amount", 15000)),
                    "vendor": params.get("vendor_name"),
                    "status": "APPROVED",
                    "created_date": "2024-01-10"
                }
            }
        
        elif operation == "post_journal":
            txn_id = f"ERP-TXN-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"
            logger.info(f"📝 Posted to ERP: {txn_id}")
            return {
                "success": True,
                "api": "mock_erp",
                "txn_id": txn_id,
                "posted": True
            }
        
        elif operation == "schedule_payment":
            payment_id = f"PAY-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"
            logger.info(f"💰 Payment scheduled: {payment_id}")
            return {
                "success": True,
                "api": "mock_erp",
                "payment_id": payment_id,
                "scheduled": True,
                "payment_date": params.get("due_date")
            }
        
        return {"success": True, "api": "mock_erp", "operation": operation}


# =============================================================================
# UNIFIED API MANAGER
# =============================================================================

class RealAPIManager:
    """
    Manages all real API clients
    """
    
    def __init__(self):
        self.ocr = OCRSpaceAPI()
        self.gmail_smtp = GmailSMTPAPI()  # Primary email method
        self.resend = ResendEmailAPI()     # Fallback email method
        self.slack = SlackWebhookAPI()
        self.discord = DiscordWebhookAPI()
        self.enrichment = HunterIOAPI()
        self.erp = MockERPAPI()
        
        self.api_calls_log = []
    
    async def ocr_extract(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Extract text from document using OCR.space"""
        result = await self.ocr.execute(params)
        self._log_call("ocr", "ocr.space", result)
        return result
    
    async def send_email(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send email - tries Gmail SMTP first, falls back to Resend"""
        # Try Gmail SMTP first (more reliable delivery to your own inbox)
        if os.getenv("IMAP_EMAIL") and os.getenv("IMAP_PASSWORD"):
            result = await self.gmail_smtp.execute(params)
            if result.get("success"):
                self._log_call("email", "gmail_smtp", result)
                return result
            else:
                logger.warning(f"⚠️ Gmail SMTP failed, trying Resend: {result.get('error')}")
        
        # Fallback to Resend
        result = await self.resend.execute(params)
        self._log_call("email", "resend", result)
        return result
    
    async def send_slack_notification(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send Slack notification"""
        result = await self.slack.execute(params)
        self._log_call("notification", "slack", result)
        return result
    
    async def send_discord_notification(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send Discord notification"""
        result = await self.discord.execute(params)
        self._log_call("notification", "discord", result)
        return result
    
    async def notify_all(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Send notifications to all configured channels"""
        results = {
            "email": await self.send_email(params),
            "slack": await self.send_slack_notification(params),
            "discord": await self.send_discord_notification(params)
        }
        
        success_count = sum(1 for r in results.values() if r.get("success"))
        
        return {
            "success": success_count > 0,
            "channels_notified": success_count,
            "results": results
        }
    
    async def enrich_vendor(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Enrich vendor data using Hunter.io"""
        result = await self.enrichment.execute(params)
        self._log_call("enrichment", "hunter.io", result)
        return result
    
    async def erp_operation(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """Perform ERP operation"""
        result = await self.erp.execute(params)
        self._log_call("erp", "mock_erp", result)
        return result
    
    def _log_call(self, capability: str, api: str, result: Dict[str, Any]):
        """Log API call"""
        self.api_calls_log.append({
            "timestamp": datetime.utcnow().isoformat(),
            "capability": capability,
            "api": api,
            "success": result.get("success", False)
        })
    
    def get_api_calls_log(self) -> list:
        return self.api_calls_log
    
    def clear_log(self):
        self.api_calls_log = []


# Global instance
api_manager = RealAPIManager()
