"""
Email Receiver Module
Handles receiving emails for invoice processing.

Two modes:
1. WEBHOOK MODE - Email services forward emails to your API
2. IMAP POLLING - Actively check an email inbox for new messages

Setup Options:
- Gmail: Enable IMAP, use App Password
- Outlook: Enable IMAP, use App Password
- Custom IMAP: Any IMAP-enabled email server
"""

import imaplib
import email
from email.header import decode_header
from email.utils import parseaddr
import asyncio
import logging
import os
import re
from typing import Dict, Any, List, Optional, Callable
from datetime import datetime, timedelta
from dataclasses import dataclass
import json

logger = logging.getLogger(__name__)


@dataclass
class EmailMessage:
    """Represents a received email"""
    message_id: str
    from_email: str
    from_name: str
    to_email: str
    subject: str
    body_text: str
    body_html: str
    date: datetime
    attachments: List[Dict[str, Any]]
    raw_email: Any


class IMAPEmailReceiver:
    """
    Receives emails via IMAP protocol.
    
    Supports:
    - Gmail (imap.gmail.com)
    - Outlook (outlook.office365.com)
    - Yahoo (imap.mail.yahoo.com)
    - Custom IMAP servers
    
    Usage:
        receiver = IMAPEmailReceiver(
            host="imap.gmail.com",
            email="invoices@yourcompany.com",
            password="your-app-password"
        )
        
        # Start polling (checks every 30 seconds)
        await receiver.start_polling(callback=process_invoice_email)
    """
    
    # Common IMAP server configurations
    PROVIDERS = {
        "gmail": {
            "host": "imap.gmail.com",
            "port": 993,
            "ssl": True
        },
        "outlook": {
            "host": "outlook.office365.com",
            "port": 993,
            "ssl": True
        },
        "yahoo": {
            "host": "imap.mail.yahoo.com",
            "port": 993,
            "ssl": True
        }
    }
    
    def __init__(
        self,
        host: str = None,
        port: int = 993,
        email_address: str = None,
        password: str = None,
        provider: str = None,
        folder: str = "INBOX",
        mark_as_read: bool = True,
        move_to_folder: str = None  # e.g., "Processed"
    ):
        """
        Initialize IMAP receiver.
        
        Args:
            host: IMAP server hostname (or use provider)
            port: IMAP port (default 993 for SSL)
            email_address: Email address to check
            password: Email password or app password
            provider: Use preset provider config ("gmail", "outlook", "yahoo")
            folder: Folder to check (default "INBOX")
            mark_as_read: Mark processed emails as read
            move_to_folder: Move processed emails to this folder
        """
        # Load from environment if not provided
        self.email_address = email_address or os.getenv("IMAP_EMAIL")
        self.password = password or os.getenv("IMAP_PASSWORD")
        
        # Get server config from provider or custom
        if provider and provider.lower() in self.PROVIDERS:
            config = self.PROVIDERS[provider.lower()]
            self.host = host or config["host"]
            self.port = port or config["port"]
        else:
            self.host = host or os.getenv("IMAP_HOST", "imap.gmail.com")
            self.port = port or int(os.getenv("IMAP_PORT", "993"))
        
        self.folder = folder
        self.mark_as_read = mark_as_read
        self.move_to_folder = move_to_folder
        
        self.connection: Optional[imaplib.IMAP4_SSL] = None
        self.is_polling = False
        self.processed_ids: set = set()  # Track processed message IDs
        
    def connect(self) -> bool:
        """Connect to IMAP server"""
        try:
            logger.info(f"📧 Connecting to {self.host}:{self.port}...")
            
            self.connection = imaplib.IMAP4_SSL(self.host, self.port)
            self.connection.login(self.email_address, self.password)
            
            logger.info(f"✅ Connected to {self.host} as {self.email_address}")
            return True
            
        except imaplib.IMAP4.error as e:
            logger.error(f"❌ IMAP login failed: {e}")
            return False
        except Exception as e:
            logger.error(f"❌ Connection failed: {e}")
            return False
    
    def disconnect(self):
        """Disconnect from IMAP server"""
        if self.connection:
            try:
                self.connection.logout()
                logger.info("📧 Disconnected from IMAP server")
            except:
                pass
            self.connection = None
    
    def fetch_unread_emails(self, limit: int = 10) -> List[EmailMessage]:
        """
        Fetch unread emails from inbox.
        
        Args:
            limit: Maximum number of emails to fetch
            
        Returns:
            List of EmailMessage objects
        """
        if not self.connection:
            if not self.connect():
                return []
        
        try:
            # Select folder
            self.connection.select(self.folder)
            
            # Search for unread emails
            status, messages = self.connection.search(None, "UNSEEN")
            
            if status != "OK":
                logger.warning("No messages found")
                return []
            
            email_ids = messages[0].split()
            
            # Limit results
            email_ids = email_ids[-limit:] if len(email_ids) > limit else email_ids
            
            emails = []
            for email_id in email_ids:
                msg = self._fetch_email(email_id)
                if msg:
                    # Skip if already processed
                    if msg.message_id in self.processed_ids:
                        logger.debug(f"   ⏭️ Skipping already processed: {msg.subject[:50]}")
                        continue
                    
                    # Skip system notification emails (from ourselves)
                    if self._is_system_notification(msg):
                        logger.info(f"   ⏭️ Skipping system notification: {msg.subject[:50]}")
                        self.mark_as_processed(msg)  # Mark as read to prevent reprocessing
                        continue
                    
                    emails.append(msg)
            
            logger.info(f"📬 Found {len(emails)} new invoice emails (filtered)")
            return emails
            
        except Exception as e:
            logger.error(f"❌ Error fetching emails: {e}")
            self.disconnect()
            return []
    
    def _is_system_notification(self, msg: EmailMessage) -> bool:
        """
        Check if email is a system notification or non-invoice email.
        
        Filters out:
        - Emails FROM our own address (notification emails we sent)
        - Emails with notification-style subjects
        - No-reply addresses
        - Known non-invoice domains (newsletters, promotions, etc.)
        - Emails without invoice-related keywords
        """
        # Get our own email address
        our_email = os.getenv("IMAP_EMAIL", "").lower()
        
        # Skip emails from ourselves
        if our_email and msg.from_email.lower() == our_email:
            return True
        
        # ========================================
        # BLOCK NO-REPLY AND AUTOMATED ADDRESSES
        # ========================================
        blocked_sender_patterns = [
            "no-reply",
            "noreply",
            "do-not-reply",
            "donotreply",
            "mailer-daemon",
            "postmaster",
            "notifications@",
            "newsletter@",
            "news@",
            "marketing@",
            "promo@",
            "promotions@",
            "info@",
            "support@",
            "hello@",
            "team@",
            "updates@",
            "alert@",
            "alerts@",
            "security@",
            "account@",
            "accounts@",
        ]
        
        sender_lower = msg.from_email.lower()
        for pattern in blocked_sender_patterns:
            if pattern in sender_lower:
                logger.info(f"   🚫 Blocked sender pattern: {pattern}")
                return True
        
        # ========================================
        # BLOCK KNOWN NON-INVOICE DOMAINS
        # ========================================
        blocked_domains = [
            "google.com",
            "accounts.google.com",
            "mongodb.com",
            "team.mongodb.com",
            "tinyurl.com",
            "tinyurl.email",
            "github.com",
            "linkedin.com",
            "facebook.com",
            "twitter.com",
            "x.com",
            "instagram.com",
            "youtube.com",
            "amazon.com",
            "apple.com",
            "microsoft.com",
            "outlook.com",
            "live.com",
            "hotmail.com",
            "yahoo.com",
            "mailchimp.com",
            "sendgrid.net",
            "constantcontact.com",
            "hubspot.com",
            "salesforce.com",
            "stripe.com",
            "paypal.com",
            "slack.com",
            "zoom.us",
            "dropbox.com",
            "notion.so",
            "atlassian.com",
            "jira.com",
            "trello.com",
            "asana.com",
            "canva.com",
            "figma.com",
        ]
        
        sender_domain = sender_lower.split("@")[-1] if "@" in sender_lower else ""
        for domain in blocked_domains:
            if domain in sender_domain:
                logger.info(f"   🚫 Blocked domain: {domain}")
                return True
        
        # ========================================
        # BLOCK BY SUBJECT PATTERNS (SPAM/NEWSLETTERS)
        # ========================================
        blocked_subject_patterns = [
            # Our own notifications
            "Processing Started",
            "Processing Complete",
            "Review Required",
            "Payment Confirmation",
            "Invoice Processed",
            "APPROVED",
            "REJECTED",
            # Common spam/newsletter subjects
            "security alert",
            "critical security",
            "verify your",
            "confirm your",
            "reset your password",
            "password reset",
            "your account",
            "account update",
            "newsletter",
            "unsubscribe",
            "cyber monday",
            "black friday",
            "sale ends",
            "limited time",
            "exclusive offer",
            "special offer",
            "% off",
            "discount",
            "promo code",
            "coupon",
            "free trial",
            "get started",
            "welcome to",
            "thank you for signing",
            "subscription",
            "your order",
            "order confirmation",
            "shipping notification",
            "delivery update",
            "tracking number",
            "ways to use",
            "tips for",
            "how to",
            "best practices",
            "webinar",
            "event invitation",
            "join us",
            "celebrate",
            "aggregations",  # MongoDB specific
            "insights",
        ]
        
        subject_lower = msg.subject.lower()
        for pattern in blocked_subject_patterns:
            if pattern.lower() in subject_lower:
                logger.info(f"   🚫 Blocked subject pattern: {pattern}")
                return True
        
        # ========================================
        # REQUIRE INVOICE-RELATED KEYWORDS
        # ========================================
        invoice_keywords = [
            "invoice",
            "inv-",
            "inv#",
            "bill",
            "billing",
            "payment due",
            "amount due",
            "pay ",
            "remittance",
            "statement",
            "balance due",
            "account payable",
            "accounts payable",
            "ap invoice",
            "vendor invoice",
            "purchase order",
            "po#",
            "po-",
        ]
        
        # Check subject and body for invoice keywords
        subject_lower = msg.subject.lower()
        body_lower = (msg.body_text or "").lower()[:500]  # First 500 chars of body
        combined_text = subject_lower + " " + body_lower
        
        has_invoice_keyword = False
        for keyword in invoice_keywords:
            if keyword in combined_text:
                has_invoice_keyword = True
                break
        
        if not has_invoice_keyword:
            logger.info(f"   🚫 No invoice keywords found in email")
            return True
        
        # Passed all filters - this looks like a real invoice email
        return False
    
    def _fetch_email(self, email_id: bytes) -> Optional[EmailMessage]:
        """Fetch and parse a single email"""
        try:
            status, msg_data = self.connection.fetch(email_id, "(RFC822)")
            
            if status != "OK":
                return None
            
            raw_email = msg_data[0][1]
            msg = email.message_from_bytes(raw_email)
            
            # Parse headers
            message_id = msg.get("Message-ID", str(email_id))
            
            # Decode subject
            subject = self._decode_header(msg.get("Subject", ""))
            
            # Parse from
            from_raw = msg.get("From", "")
            from_name, from_email = parseaddr(from_raw)
            from_name = self._decode_header(from_name) or from_email.split("@")[0]
            
            # Parse to
            to_email = parseaddr(msg.get("To", ""))[1]
            
            # Parse date
            date_str = msg.get("Date", "")
            try:
                date = email.utils.parsedate_to_datetime(date_str)
            except:
                date = datetime.now()
            
            # Extract body
            body_text = ""
            body_html = ""
            attachments = []
            
            if msg.is_multipart():
                for part in msg.walk():
                    content_type = part.get_content_type()
                    content_disposition = str(part.get("Content-Disposition", ""))
                    
                    # Get text body
                    if content_type == "text/plain" and "attachment" not in content_disposition:
                        body_text = part.get_payload(decode=True).decode(errors="ignore")
                    
                    # Get HTML body
                    elif content_type == "text/html" and "attachment" not in content_disposition:
                        body_html = part.get_payload(decode=True).decode(errors="ignore")
                    
                    # Get attachments
                    elif "attachment" in content_disposition:
                        filename = part.get_filename()
                        if filename:
                            attachments.append({
                                "filename": self._decode_header(filename),
                                "content_type": content_type,
                                "size": len(part.get_payload(decode=True) or b"")
                            })
            else:
                content_type = msg.get_content_type()
                payload = msg.get_payload(decode=True)
                if payload:
                    if content_type == "text/html":
                        body_html = payload.decode(errors="ignore")
                    else:
                        body_text = payload.decode(errors="ignore")
            
            return EmailMessage(
                message_id=message_id,
                from_email=from_email,
                from_name=from_name,
                to_email=to_email,
                subject=subject,
                body_text=body_text,
                body_html=body_html,
                date=date,
                attachments=attachments,
                raw_email=msg
            )
            
        except Exception as e:
            logger.error(f"❌ Error parsing email: {e}")
            return None
    
    def _decode_header(self, header: str) -> str:
        """Decode email header"""
        if not header:
            return ""
        
        try:
            decoded_parts = decode_header(header)
            result = ""
            for part, encoding in decoded_parts:
                if isinstance(part, bytes):
                    result += part.decode(encoding or "utf-8", errors="ignore")
                else:
                    result += part
            return result
        except:
            return str(header)
    
    def mark_as_processed(self, email_msg: EmailMessage):
        """Mark email as processed (read and optionally move)"""
        self.processed_ids.add(email_msg.message_id)
        
        if not self.connection:
            return
        
        try:
            # Find the email by message ID
            self.connection.select(self.folder)
            status, messages = self.connection.search(None, f'HEADER Message-ID "{email_msg.message_id}"')
            
            if status == "OK" and messages[0]:
                email_id = messages[0].split()[0]
                
                # Mark as read
                if self.mark_as_read:
                    self.connection.store(email_id, "+FLAGS", "\\Seen")
                
                # Move to processed folder
                if self.move_to_folder:
                    self.connection.copy(email_id, self.move_to_folder)
                    self.connection.store(email_id, "+FLAGS", "\\Deleted")
                    self.connection.expunge()
                    
        except Exception as e:
            logger.error(f"Error marking email as processed: {e}")
    
    async def start_polling(
        self,
        callback: Callable[[EmailMessage], Any],
        interval_seconds: int = 30,
        max_emails_per_check: int = 10
    ):
        """
        Start polling for new emails.
        
        Args:
            callback: Async function to call for each new email
            interval_seconds: How often to check for new emails
            max_emails_per_check: Maximum emails to process per check
        """
        self.is_polling = True
        logger.info(f"📧 Starting email polling (every {interval_seconds}s)...")
        
        while self.is_polling:
            try:
                # Reconnect if needed
                if not self.connection:
                    self.connect()
                
                # Fetch unread emails
                emails = self.fetch_unread_emails(limit=max_emails_per_check)
                
                for email_msg in emails:
                    logger.info(f"📧 Processing email from {email_msg.from_email}: {email_msg.subject}")
                    
                    try:
                        # Call the callback
                        if asyncio.iscoroutinefunction(callback):
                            await callback(email_msg)
                        else:
                            callback(email_msg)
                        
                        # Mark as processed
                        self.mark_as_processed(email_msg)
                        
                    except Exception as e:
                        logger.error(f"❌ Error processing email: {e}")
                
            except Exception as e:
                logger.error(f"❌ Polling error: {e}")
                self.disconnect()
            
            # Wait for next check
            await asyncio.sleep(interval_seconds)
    
    def stop_polling(self):
        """Stop the polling loop"""
        self.is_polling = False
        self.disconnect()
        logger.info("📧 Email polling stopped")


class EmailReceiverService:
    """
    High-level service for receiving emails and triggering invoice processing.
    
    Combines IMAP polling with the email trigger workflow.
    """
    
    def __init__(self):
        self.imap_receiver: Optional[IMAPEmailReceiver] = None
        self.is_running = False
        
    def configure_imap(
        self,
        provider: str = None,
        host: str = None,
        email_address: str = None,
        password: str = None,
        folder: str = "INBOX"
    ):
        """Configure IMAP receiver"""
        self.imap_receiver = IMAPEmailReceiver(
            provider=provider,
            host=host,
            email_address=email_address,
            password=password,
            folder=folder,
            mark_as_read=True,
            move_to_folder="Processed"  # Move processed emails
        )
        
    async def process_email_to_invoice(self, email_msg: EmailMessage) -> Dict[str, Any]:
        """
        Process an incoming email through the invoice workflow.
        
        Args:
            email_msg: Parsed email message
            
        Returns:
            Processing result
        """
        from email_trigger import email_trigger_service
        
        # Convert EmailMessage to the format expected by email_trigger
        email_data = {
            "from": f"{email_msg.from_name} <{email_msg.from_email}>",
            "sender": email_msg.from_email,
            "to": email_msg.to_email,
            "subject": email_msg.subject,
            "text": email_msg.body_text,
            "body": email_msg.body_text,
            "html": email_msg.body_html,
            "attachments": email_msg.attachments
        }
        
        # Process through the workflow
        result = await email_trigger_service.process_incoming_email(
            email_data,
            base_url=os.getenv("BASE_URL", "http://localhost:8000")
        )
        
        return result
    
    async def start(self, interval_seconds: int = 30):
        """Start receiving and processing emails"""
        if not self.imap_receiver:
            logger.error("❌ IMAP not configured. Call configure_imap() first.")
            return
        
        self.is_running = True
        
        logger.info("🚀 Starting Email Receiver Service...")
        logger.info(f"   📧 Email: {self.imap_receiver.email_address}")
        logger.info(f"   📁 Folder: {self.imap_receiver.folder}")
        logger.info(f"   ⏱️ Interval: {interval_seconds}s")
        
        await self.imap_receiver.start_polling(
            callback=self.process_email_to_invoice,
            interval_seconds=interval_seconds
        )
    
    def stop(self):
        """Stop the email receiver"""
        self.is_running = False
        if self.imap_receiver:
            self.imap_receiver.stop_polling()


# Global instance
email_receiver_service = EmailReceiverService()


# =============================================================================
# Quick Setup Functions
# =============================================================================

def setup_gmail_receiver(email: str, app_password: str, folder: str = "INBOX"):
    """
    Quick setup for Gmail.
    
    To get an App Password:
    1. Go to Google Account > Security
    2. Enable 2-Step Verification
    3. Go to App Passwords
    4. Generate a new app password for "Mail"
    """
    email_receiver_service.configure_imap(
        provider="gmail",
        email_address=email,
        password=app_password,
        folder=folder
    )
    return email_receiver_service


def setup_outlook_receiver(email: str, password: str, folder: str = "INBOX"):
    """Quick setup for Outlook/Office365"""
    email_receiver_service.configure_imap(
        provider="outlook",
        email_address=email,
        password=password,
        folder=folder
    )
    return email_receiver_service


def setup_custom_imap_receiver(
    host: str,
    email: str,
    password: str,
    port: int = 993,
    folder: str = "INBOX"
):
    """Setup for custom IMAP server"""
    email_receiver_service.configure_imap(
        host=host,
        email_address=email,
        password=password,
        folder=folder
    )
    return email_receiver_service
