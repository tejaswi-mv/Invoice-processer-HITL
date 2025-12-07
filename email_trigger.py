"""
Email Trigger System
Automatically processes invoices received via email and sends status notifications.

Features:
- Webhook endpoint for incoming emails (works with SendGrid, Mailgun, Resend inbound)
- Email parsing to extract invoice data
- Auto-triggers workflow pipeline
- Sends notification emails on completion or HITL pause

Supported Email Services:
- Resend (recommended)
- SendGrid Inbound Parse
- Mailgun Routes
- Generic webhook
"""

import logging
import re
import json
import asyncio
from typing import Dict, Any, Optional, List
from datetime import datetime
from dataclasses import dataclass
from email.utils import parseaddr

logger = logging.getLogger(__name__)

# Try to import unified activity log (may not be available during import)
def _add_activity_log(message: str, log_type: str = "info", source: str = "email", invoice_id: str = None, metadata: Dict = None):
    """Wrapper to add activity log, with fallback if main.py not imported yet."""
    try:
        from main import add_activity_log
        add_activity_log(message, log_type, source, invoice_id, metadata)
    except ImportError:
        logger.info(f"[{source}] {message}")


@dataclass
class ParsedInvoiceEmail:
    """Parsed invoice data from email"""
    sender_email: str
    sender_name: str
    subject: str
    invoice_id: Optional[str]
    vendor_name: Optional[str]
    amount: Optional[float]
    invoice_date: Optional[str]
    due_date: Optional[str]
    attachments: List[str]
    raw_body: str
    confidence: float  # How confident we are in the extraction


class EmailParser:
    """
    Parses incoming emails to extract invoice information.
    Uses regex patterns and heuristics to find invoice data.
    """
    
    # Regex patterns for extracting invoice data
    PATTERNS = {
        'invoice_id': [
            r'Invoice\s*#?\s*:?\s*([A-Z0-9\-]+)',
            r'INV[#\-]?([A-Z0-9\-]+)',
            r'Invoice\s+Number\s*:?\s*([A-Z0-9\-]+)',
            r'Reference\s*:?\s*([A-Z0-9\-]+)',
        ],
        'amount': [
            r'\$\s*([\d,]+\.?\d*)',
            r'Total\s*:?\s*\$?\s*([\d,]+\.?\d*)',
            r'Amount\s*:?\s*\$?\s*([\d,]+\.?\d*)',
            r'Grand\s+Total\s*:?\s*\$?\s*([\d,]+\.?\d*)',
            r'Amount\s+Due\s*:?\s*\$?\s*([\d,]+\.?\d*)',
        ],
        'date': [
            r'(\d{4}-\d{2}-\d{2})',
            r'(\d{2}/\d{2}/\d{4})',
            r'(\d{2}-\d{2}-\d{4})',
            r'((?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\s+\d{1,2},?\s+\d{4})',
        ],
        'due_date': [
            r'Due\s*(?:Date)?\s*:?\s*(\d{4}-\d{2}-\d{2})',
            r'Due\s*(?:Date)?\s*:?\s*(\d{2}/\d{2}/\d{4})',
            r'Payment\s+Due\s*:?\s*(\d{4}-\d{2}-\d{2})',
        ]
    }
    
    def parse_email(self, email_data: Dict[str, Any]) -> ParsedInvoiceEmail:
        """
        Parse incoming email to extract invoice information.
        
        Args:
            email_data: Raw email data from webhook
            
        Returns:
            ParsedInvoiceEmail with extracted data
        """
        # Extract basic email fields
        sender = email_data.get('from', email_data.get('sender', ''))
        sender_name, sender_email = parseaddr(sender)
        
        subject = email_data.get('subject', '')
        body = email_data.get('text', email_data.get('body', email_data.get('html', '')))
        
        # Clean HTML if present
        if '<' in body and '>' in body:
            body = self._strip_html(body)
        
        # Combine subject and body for searching
        search_text = f"{subject}\n{body}"
        
        # Extract invoice ID
        invoice_id = self._extract_pattern(search_text, self.PATTERNS['invoice_id'])
        if not invoice_id:
            # Generate from subject or timestamp
            invoice_id = f"EMAIL-{datetime.now().strftime('%Y%m%d%H%M%S')}"
        
        # Extract amount
        amount = self._extract_amount(search_text)
        
        # Extract dates
        invoice_date = self._extract_pattern(search_text, self.PATTERNS['date'])
        due_date = self._extract_pattern(search_text, self.PATTERNS['due_date'])
        
        if not invoice_date:
            invoice_date = datetime.now().strftime('%Y-%m-%d')
        if not due_date:
            # Default to 30 days from invoice date
            due_date = datetime.now().strftime('%Y-%m-%d')
        
        # Extract vendor name from sender or body
        vendor_name = self._extract_vendor_name(sender_name, sender_email, body)
        
        # Get attachments
        attachments = email_data.get('attachments', [])
        if isinstance(attachments, list):
            attachments = [a.get('filename', a) if isinstance(a, dict) else str(a) for a in attachments]
        
        # Calculate confidence score
        confidence = self._calculate_confidence(invoice_id, amount, vendor_name)
        
        return ParsedInvoiceEmail(
            sender_email=sender_email,
            sender_name=sender_name,
            subject=subject,
            invoice_id=invoice_id,
            vendor_name=vendor_name,
            amount=amount,
            invoice_date=invoice_date,
            due_date=due_date,
            attachments=attachments,
            raw_body=body[:1000],  # Truncate for storage
            confidence=confidence
        )
    
    def _extract_pattern(self, text: str, patterns: List[str]) -> Optional[str]:
        """Extract first match from list of patterns"""
        for pattern in patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                return match.group(1).strip()
        return None
    
    def _extract_amount(self, text: str) -> Optional[float]:
        """Extract monetary amount from text"""
        for pattern in self.PATTERNS['amount']:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                try:
                    amount_str = match.group(1).replace(',', '')
                    return float(amount_str)
                except ValueError:
                    continue
        return None
    
    def _extract_vendor_name(self, sender_name: str, sender_email: str, body: str) -> str:
        """Extract vendor name from email data"""
        if sender_name and len(sender_name) > 2:
            return sender_name
        
        # Try to extract company from email domain
        if '@' in sender_email:
            domain = sender_email.split('@')[1].split('.')[0]
            return domain.title()
        
        # Look for company name patterns in body
        company_patterns = [
            r'From:\s*(.+?)(?:\n|$)',
            r'Company:\s*(.+?)(?:\n|$)',
            r'Vendor:\s*(.+?)(?:\n|$)',
        ]
        
        for pattern in company_patterns:
            match = re.search(pattern, body)
            if match:
                return match.group(1).strip()
        
        return "Unknown Vendor"
    
    def _strip_html(self, html: str) -> str:
        """Remove HTML tags from text"""
        clean = re.sub(r'<[^>]+>', ' ', html)
        clean = re.sub(r'\s+', ' ', clean)
        return clean.strip()
    
    def _calculate_confidence(self, invoice_id: str, amount: Optional[float], vendor_name: str) -> float:
        """Calculate confidence score for extracted data"""
        score = 0.3  # Base score
        
        if invoice_id and not invoice_id.startswith('EMAIL-'):
            score += 0.25  # Found actual invoice ID
        
        if amount and amount > 0:
            score += 0.25  # Found amount
        
        if vendor_name and vendor_name != "Unknown Vendor":
            score += 0.2  # Found vendor name
        
        return min(score, 1.0)


class EmailNotifier:
    """
    Sends email notifications for workflow status updates.
    """
    
    def __init__(self):
        self.api = None
        self._init_api()
    
    def _init_api(self):
        """Initialize email API"""
        try:
            from real_apis import api_manager
            self.api = api_manager
        except ImportError:
            logger.warning("real_apis not available for email notifications")
    
    async def send_processing_started(self, to_email: str, invoice_id: str, vendor_name: str, amount: float) -> bool:
        """Send notification that processing has started"""
        subject = f"📥 Invoice {invoice_id} - Processing Started"
        
        html_body = f"""
        <html>
        <body style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto;">
            <div style="background: linear-gradient(135deg, #0d9488, #0ea5e9); padding: 20px; border-radius: 10px;">
                <h1 style="color: white; margin: 0;">⚡ Invoice Processing Started</h1>
            </div>
            <div style="padding: 20px; background: #f8fafc; border-radius: 0 0 10px 10px;">
                <p>Your invoice has been received and is being processed automatically.</p>
                
                <table style="width: 100%; border-collapse: collapse; margin: 20px 0;">
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Invoice ID:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{invoice_id}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Vendor:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{vendor_name}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Amount:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0; color: #10b981; font-weight: bold;">${amount:,.2f}</td>
                    </tr>
                </table>
                
                <p style="color: #64748b;">You will receive another email when processing is complete.</p>
            </div>
        </body>
        </html>
        """
        
        return await self._send_email(to_email, subject, html_body)
    
    async def send_processing_completed(
        self, 
        to_email: str, 
        invoice_id: str, 
        vendor_name: str, 
        amount: float,
        payment_date: str,
        erp_txn_id: str
    ) -> bool:
        """Send notification that processing completed successfully"""
        subject = f"✅ Invoice {invoice_id} - Processing Complete"
        
        html_body = f"""
        <html>
        <body style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto;">
            <div style="background: linear-gradient(135deg, #10b981, #059669); padding: 20px; border-radius: 10px;">
                <h1 style="color: white; margin: 0;">✅ Invoice Processed Successfully</h1>
            </div>
            <div style="padding: 20px; background: #f8fafc; border-radius: 0 0 10px 10px;">
                <p>Great news! Your invoice has been processed and approved automatically.</p>
                
                <table style="width: 100%; border-collapse: collapse; margin: 20px 0;">
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Invoice ID:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{invoice_id}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Vendor:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{vendor_name}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Amount:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0; color: #10b981; font-weight: bold;">${amount:,.2f}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>ERP Transaction:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{erp_txn_id}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Payment Scheduled:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{payment_date}</td>
                    </tr>
                </table>
                
                <div style="background: #dcfce7; padding: 15px; border-radius: 8px; border-left: 4px solid #10b981;">
                    <strong>Status:</strong> COMPLETED ✓
                </div>
            </div>
        </body>
        </html>
        """
        
        return await self._send_email(to_email, subject, html_body)
    
    async def send_review_required(
        self, 
        to_email: str, 
        invoice_id: str, 
        vendor_name: str, 
        amount: float,
        reason: str,
        review_url: str,
        checkpoint_id: str
    ) -> bool:
        """Send notification that human review is required"""
        subject = f"⏸️ Invoice {invoice_id} - Review Required"
        
        html_body = f"""
        <html>
        <body style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto;">
            <div style="background: linear-gradient(135deg, #f59e0b, #d97706); padding: 20px; border-radius: 10px;">
                <h1 style="color: white; margin: 0;">⏸️ Human Review Required</h1>
            </div>
            <div style="padding: 20px; background: #f8fafc; border-radius: 0 0 10px 10px;">
                <p>Your invoice requires manual review before it can be processed.</p>
                
                <table style="width: 100%; border-collapse: collapse; margin: 20px 0;">
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Invoice ID:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{invoice_id}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Vendor:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{vendor_name}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Amount:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0; color: #f59e0b; font-weight: bold;">${amount:,.2f}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Checkpoint ID:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0; font-family: monospace;">{checkpoint_id}</td>
                    </tr>
                </table>
                
                <div style="background: #fef3c7; padding: 15px; border-radius: 8px; border-left: 4px solid #f59e0b; margin: 20px 0;">
                    <strong>⚠️ Reason for Hold:</strong><br>
                    {reason}
                </div>
                
                <a href="{review_url}" style="display: inline-block; background: #0d9488; color: white; padding: 12px 24px; border-radius: 8px; text-decoration: none; font-weight: bold;">
                    👤 Review Invoice
                </a>
                
                <p style="color: #64748b; margin-top: 20px; font-size: 14px;">
                    Click the button above to review and approve/reject this invoice.
                </p>
            </div>
        </body>
        </html>
        """
        
        return await self._send_email(to_email, subject, html_body)
    
    async def send_review_completed(
        self, 
        to_email: str, 
        invoice_id: str, 
        decision: str,
        reviewer_id: str
    ) -> bool:
        """Send notification that review has been completed"""
        is_approved = decision == "ACCEPT"
        
        if is_approved:
            subject = f"✅ Invoice {invoice_id} - Approved"
            color = "#10b981"
            status = "APPROVED"
            message = "The invoice has been approved and payment has been scheduled."
        else:
            subject = f"❌ Invoice {invoice_id} - Rejected"
            color = "#ef4444"
            status = "REJECTED"
            message = "The invoice has been rejected and requires manual handling."
        
        html_body = f"""
        <html>
        <body style="font-family: Arial, sans-serif; max-width: 600px; margin: 0 auto;">
            <div style="background: {color}; padding: 20px; border-radius: 10px;">
                <h1 style="color: white; margin: 0;">{'✅' if is_approved else '❌'} Review Complete - {status}</h1>
            </div>
            <div style="padding: 20px; background: #f8fafc; border-radius: 0 0 10px 10px;">
                <p>{message}</p>
                
                <table style="width: 100%; border-collapse: collapse; margin: 20px 0;">
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Invoice ID:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{invoice_id}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Decision:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0; font-weight: bold; color: {color};">{status}</td>
                    </tr>
                    <tr>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;"><strong>Reviewed By:</strong></td>
                        <td style="padding: 10px; border-bottom: 1px solid #e2e8f0;">{reviewer_id}</td>
                    </tr>
                </table>
            </div>
        </body>
        </html>
        """
        
        return await self._send_email(to_email, subject, html_body)
    
    async def _send_email(self, to_email: str, subject: str, html_body: str) -> bool:
        """Send email using configured API"""
        if not self.api:
            logger.warning(f"📧 Would send email to {to_email}: {subject}")
            return True
        
        try:
            # Pass params as dict to match real_apis.py expected format
            result = await self.api.send_email({
                "to": to_email,
                "subject": subject,
                "html_body": html_body
            })
            logger.info(f"📧 Email sent to {to_email}: {subject}")
            return result.get('success', False)
        except Exception as e:
            logger.error(f"Failed to send email: {e}")
            return False


class EmailTriggerService:
    """
    Main service that orchestrates email-triggered invoice processing.
    """
    
    def __init__(self):
        self.parser = EmailParser()
        self.notifier = EmailNotifier()
        self.processed_emails: Dict[str, Dict] = {}  # Track processed emails
    
    async def process_incoming_email(self, email_data: Dict[str, Any], base_url: str = "http://localhost:8000") -> Dict[str, Any]:
        """
        Process an incoming email and trigger the invoice workflow.
        
        Args:
            email_data: Raw email data from webhook
            base_url: Base URL for review links
            
        Returns:
            Processing result with status and details
        """
        logger.info("📧 Processing incoming email...")
        
        # ========================================
        # SPAM/NON-INVOICE FILTER - CHECK FIRST
        # ========================================
        sender = email_data.get('from', email_data.get('sender', '')).lower()
        subject = email_data.get('subject', '').lower()
        body = email_data.get('text', email_data.get('body', ''))[:500].lower()
        
        # Block automated/no-reply senders
        blocked_senders = [
            'no-reply', 'noreply', 'do-not-reply', 'donotreply',
            'notifications@', 'newsletter@', 'marketing@', 'promo@',
            'alerts@', 'security@', 'account@', 'team@', 'info@',
            'support@', 'hello@', 'news@', 'updates@',
        ]
        for pattern in blocked_senders:
            if pattern in sender:
                logger.info(f"   🚫 BLOCKED: Automated sender ({pattern})")
                return {"status": "SKIPPED", "reason": f"Automated sender: {pattern}"}
        
        # Block known non-invoice domains
        blocked_domains = [
            'google.com', 'accounts.google.com', 'mongodb.com', 'team.mongodb.com',
            'tinyurl.com', 'tinyurl.email', 'github.com', 'linkedin.com',
            'facebook.com', 'twitter.com', 'x.com', 'instagram.com',
            'mailchimp.com', 'sendgrid.net', 'hubspot.com', 'salesforce.com',
            'slack.com', 'zoom.us', 'dropbox.com', 'notion.so',
            'atlassian.com', 'jira.com', 'trello.com', 'asana.com',
        ]
        for domain in blocked_domains:
            if domain in sender:
                logger.info(f"   🚫 BLOCKED: Non-invoice domain ({domain})")
                return {"status": "SKIPPED", "reason": f"Non-invoice domain: {domain}"}
        
        # Block by subject patterns (spam/newsletters)
        blocked_subjects = [
            'security alert', 'critical security', 'verify your', 'confirm your',
            'reset your password', 'your account', 'newsletter', 'unsubscribe',
            'cyber monday', 'black friday', 'sale ends', 'limited time',
            'exclusive offer', 'special offer', '% off', 'discount', 'promo',
            'ways to use', 'tips for', 'how to', 'best practices',
            'webinar', 'event invitation', 'join us', 'aggregations',
            'faster insights', 'getting started', 'welcome to',
        ]
        for pattern in blocked_subjects:
            if pattern in subject:
                logger.info(f"   🚫 BLOCKED: Non-invoice subject ({pattern})")
                return {"status": "SKIPPED", "reason": f"Non-invoice subject: {pattern}"}
        
        # REQUIRE invoice keywords to proceed
        invoice_keywords = [
            'invoice', 'inv-', 'inv#', 'bill', 'billing', 'payment due',
            'amount due', 'remittance', 'statement', 'balance due',
            'accounts payable', 'purchase order', 'po#', 'po-',
        ]
        combined_text = subject + ' ' + body
        has_invoice_keyword = any(kw in combined_text for kw in invoice_keywords)
        
        if not has_invoice_keyword:
            logger.info(f"   🚫 BLOCKED: No invoice keywords found")
            return {"status": "SKIPPED", "reason": "No invoice keywords found"}
        
        logger.info(f"   ✅ Email passed filter - processing as invoice")
        # ========================================
        # END FILTER
        # ========================================
        
        # Parse the email
        parsed = self.parser.parse_email(email_data)
        
        # Log to unified activity log
        _add_activity_log(
            f"📧 Email received: {parsed.subject[:50]}...",
            log_type="info",
            source="email",
            invoice_id=parsed.invoice_id,
            metadata={"from": parsed.sender_email, "vendor": parsed.vendor_name}
        )
        
        logger.info(f"   📄 Invoice ID: {parsed.invoice_id}")
        logger.info(f"   🏢 Vendor: {parsed.vendor_name}")
        logger.info(f"   💰 Amount: ${parsed.amount or 0:,.2f}")
        logger.info(f"   📊 Confidence: {parsed.confidence:.0%}")
        
        # Get fallback amount from config
        try:
            from workflow_builder import WorkflowConfig
            config = WorkflowConfig()
            fallback_amount = float(config._config.get("config", {}).get("fallback_amount", 1000.0))
        except:
            fallback_amount = 1000.0  # Default if config not available
        
        # Check if we have minimum required data
        if not parsed.amount or parsed.amount <= 0:
            logger.warning(f"   ⚠️ Could not extract amount from email - using fallback: ${fallback_amount:,.2f}")
            logger.warning(f"   💡 Tip: Include 'Amount: $X,XXX' or 'Total: $X,XXX' in email")
            _add_activity_log(
                f"⚠️ No amount found - using fallback: ${fallback_amount:,.2f}",
                log_type="warning",
                source="email",
                invoice_id=parsed.invoice_id
            )
            parsed.amount = fallback_amount
        
        _add_activity_log(
            f"🚀 Starting workflow for {parsed.invoice_id} (${parsed.amount:,.2f})",
            log_type="stage",
            source="email",
            invoice_id=parsed.invoice_id,
            metadata={"amount": parsed.amount, "vendor": parsed.vendor_name}
        )
        
        # Send "processing started" notification
        await self.notifier.send_processing_started(
            to_email=parsed.sender_email,
            invoice_id=parsed.invoice_id,
            vendor_name=parsed.vendor_name,
            amount=parsed.amount
        )
        
        # Build invoice payload
        invoice_payload = {
            "invoice_id": parsed.invoice_id,
            "vendor_name": parsed.vendor_name,
            "vendor_tax_id": "",
            "invoice_date": parsed.invoice_date,
            "due_date": parsed.due_date,
            "amount": parsed.amount,
            "currency": "USD",
            "line_items": [
                {
                    "desc": f"Invoice from {parsed.vendor_name}",
                    "qty": 1,
                    "unit_price": parsed.amount,
                    "total": parsed.amount
                }
            ],
            "attachments": parsed.attachments,
            "email_trigger": {
                "sender_email": parsed.sender_email,
                "sender_name": parsed.sender_name,
                "subject": parsed.subject,
                "confidence": parsed.confidence
            }
        }
        
        # Run the workflow
        try:
            from graph import InvoiceWorkflowRunner
            
            runner = InvoiceWorkflowRunner()
            result = await runner.process_invoice(invoice_payload)
            
            # Store processed email info
            self.processed_emails[parsed.invoice_id] = {
                "sender_email": parsed.sender_email,
                "processed_at": datetime.now().isoformat(),
                "status": result.get("status")
            }
            
            # Send appropriate notification based on result
            workflow_status = result.get("workflow_status", result.get("status"))
            
            if workflow_status == "PAUSED":
                # HITL triggered - send review required email
                checkpoint_id = result.get("hitl_checkpoint_id", result.get("checkpoint_id", ""))
                review_url = f"{base_url}/#review"
                
                _add_activity_log(
                    f"⏸️ HITL triggered for {parsed.invoice_id} - requires human review",
                    log_type="warning",
                    source="email",
                    invoice_id=parsed.invoice_id,
                    metadata={"checkpoint_id": checkpoint_id, "reason": result.get("paused_reason")}
                )
                
                await self.notifier.send_review_required(
                    to_email=parsed.sender_email,
                    invoice_id=parsed.invoice_id,
                    vendor_name=parsed.vendor_name,
                    amount=parsed.amount,
                    reason=result.get("paused_reason", "Match score below threshold"),
                    review_url=review_url,
                    checkpoint_id=checkpoint_id
                )
                
                return {
                    "success": True,
                    "status": "PAUSED",
                    "message": "Invoice requires human review",
                    "invoice_id": parsed.invoice_id,
                    "checkpoint_id": checkpoint_id,
                    "email_sent": "review_required"
                }
            
            elif workflow_status == "COMPLETED":
                # Successfully processed
                _add_activity_log(
                    f"✅ Workflow completed for {parsed.invoice_id}",
                    log_type="success",
                    source="email",
                    invoice_id=parsed.invoice_id,
                    metadata={"erp_txn_id": result.get("erp_txn_id")}
                )
                
                await self.notifier.send_processing_completed(
                    to_email=parsed.sender_email,
                    invoice_id=parsed.invoice_id,
                    vendor_name=parsed.vendor_name,
                    amount=parsed.amount,
                    payment_date=result.get("payment_date", parsed.due_date),
                    erp_txn_id=result.get("erp_txn_id", "N/A")
                )
                
                return {
                    "success": True,
                    "status": "COMPLETED",
                    "message": "Invoice processed successfully",
                    "invoice_id": parsed.invoice_id,
                    "email_sent": "processing_completed"
                }
            
            else:
                return {
                    "success": True,
                    "status": workflow_status,
                    "message": f"Workflow ended with status: {workflow_status}",
                    "invoice_id": parsed.invoice_id
                }
                
        except Exception as e:
            logger.error(f"❌ Workflow failed: {e}")
            return {
                "success": False,
                "status": "FAILED",
                "message": str(e),
                "invoice_id": parsed.invoice_id
            }
    
    async def notify_review_completed(
        self, 
        invoice_id: str, 
        decision: str, 
        reviewer_id: str
    ) -> bool:
        """Send notification when a review is completed"""
        # Get stored email info
        email_info = self.processed_emails.get(invoice_id, {})
        sender_email = email_info.get("sender_email")
        
        if sender_email:
            return await self.notifier.send_review_completed(
                to_email=sender_email,
                invoice_id=invoice_id,
                decision=decision,
                reviewer_id=reviewer_id
            )
        
        logger.warning(f"No sender email found for invoice {invoice_id}")
        return False


# Global instance
email_trigger_service = EmailTriggerService()
