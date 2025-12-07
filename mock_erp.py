"""
Mock ERP System
Simulates SAP/NetSuite/Oracle ERP functionality.

Features:
- Purchase Order (PO) management
- Goods Received Notes (GRN)
- Vendor database
- Journal entries & General Ledger
- Payment scheduling
- Transaction history

This provides realistic ERP responses without needing actual enterprise software.
"""

import sqlite3
import json
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
import uuid

logger = logging.getLogger(__name__)

# Database path
ERP_DB_PATH = "erp_database.db"


class MockERP:
    """
    Mock ERP System
    Simulates enterprise ERP functionality with SQLite backend.
    """
    
    def __init__(self, db_path: str = ERP_DB_PATH):
        self.db_path = db_path
        self._init_database()
        self._seed_sample_data()
    
    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn
    
    def _init_database(self):
        """Initialize ERP database tables"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        # Vendors table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS erp_vendors (
                vendor_id TEXT PRIMARY KEY,
                vendor_name TEXT NOT NULL,
                tax_id TEXT,
                address TEXT,
                email TEXT,
                payment_terms TEXT DEFAULT 'NET30',
                credit_limit REAL DEFAULT 100000,
                status TEXT DEFAULT 'ACTIVE',
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Purchase Orders table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS erp_purchase_orders (
                po_number TEXT PRIMARY KEY,
                vendor_id TEXT,
                vendor_name TEXT,
                total_amount REAL,
                currency TEXT DEFAULT 'USD',
                status TEXT DEFAULT 'APPROVED',
                created_date TEXT,
                approved_date TEXT,
                approved_by TEXT,
                department TEXT,
                cost_center TEXT,
                line_items TEXT,
                FOREIGN KEY (vendor_id) REFERENCES erp_vendors(vendor_id)
            )
        """)
        
        # Goods Received Notes table
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS erp_grn (
                grn_number TEXT PRIMARY KEY,
                po_number TEXT,
                vendor_id TEXT,
                received_date TEXT,
                received_by TEXT,
                warehouse TEXT,
                status TEXT DEFAULT 'COMPLETE',
                line_items TEXT,
                notes TEXT,
                FOREIGN KEY (po_number) REFERENCES erp_purchase_orders(po_number)
            )
        """)
        
        # General Ledger / Journal Entries
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS erp_journal_entries (
                entry_id TEXT PRIMARY KEY,
                transaction_id TEXT,
                invoice_id TEXT,
                entry_date TEXT,
                account_code TEXT,
                account_name TEXT,
                debit REAL DEFAULT 0,
                credit REAL DEFAULT 0,
                description TEXT,
                posted_by TEXT,
                status TEXT DEFAULT 'POSTED'
            )
        """)
        
        # Accounts Payable
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS erp_accounts_payable (
                ap_id TEXT PRIMARY KEY,
                invoice_id TEXT,
                vendor_id TEXT,
                vendor_name TEXT,
                amount REAL,
                currency TEXT DEFAULT 'USD',
                due_date TEXT,
                status TEXT DEFAULT 'PENDING',
                payment_id TEXT,
                created_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        # Scheduled Payments
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS erp_payments (
                payment_id TEXT PRIMARY KEY,
                ap_id TEXT,
                invoice_id TEXT,
                vendor_id TEXT,
                vendor_name TEXT,
                amount REAL,
                currency TEXT DEFAULT 'USD',
                scheduled_date TEXT,
                payment_method TEXT DEFAULT 'ACH',
                bank_account TEXT,
                status TEXT DEFAULT 'SCHEDULED',
                executed_at TEXT,
                FOREIGN KEY (ap_id) REFERENCES erp_accounts_payable(ap_id)
            )
        """)
        
        # Invoice History
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS erp_invoice_history (
                history_id TEXT PRIMARY KEY,
                invoice_id TEXT,
                vendor_id TEXT,
                vendor_name TEXT,
                amount REAL,
                invoice_date TEXT,
                paid_date TEXT,
                status TEXT,
                po_number TEXT
            )
        """)
        
        # Chart of Accounts
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS erp_chart_of_accounts (
                account_code TEXT PRIMARY KEY,
                account_name TEXT,
                account_type TEXT,
                parent_account TEXT,
                balance REAL DEFAULT 0
            )
        """)
        
        conn.commit()
        conn.close()
        
        logger.info("📊 Mock ERP database initialized")
    
    def _seed_sample_data(self):
        """Seed sample data for demo"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        # Check if already seeded
        cursor.execute("SELECT COUNT(*) FROM erp_vendors")
        if cursor.fetchone()[0] > 0:
            conn.close()
            return
        
        # Sample Vendors
        vendors = [
            ("V001", "Acme Corporation", "TAX-123456789", "123 Business St, NY", "ap@acme.com", "NET30", 500000),
            ("V002", "Tech Solutions Inc", "TAX-987654321", "456 Tech Ave, CA", "billing@techsol.com", "NET45", 250000),
            ("V003", "Global Supplies Ltd", "TAX-456789123", "789 Supply Rd, TX", "invoices@globalsup.com", "NET30", 100000),
            ("V004", "Premier Services", "TAX-321654987", "321 Service Blvd, FL", "finance@premier.com", "NET60", 750000),
            ("V005", "Quality Parts Co", "TAX-654321789", "654 Parts Way, IL", "accounts@qualityparts.com", "NET30", 150000),
        ]
        
        for v in vendors:
            cursor.execute("""
                INSERT OR IGNORE INTO erp_vendors 
                (vendor_id, vendor_name, tax_id, address, email, payment_terms, credit_limit)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, v)
        
        # Sample Purchase Orders
        purchase_orders = [
            ("PO-2024-001", "V001", "Acme Corporation", 15000.00, "USD", "APPROVED", "2024-01-10", "2024-01-11", "John Manager", "IT", "CC-100",
             json.dumps([{"item": "Consulting Services", "qty": 100, "unit_price": 150, "total": 15000}])),
            ("PO-2024-002", "V002", "Tech Solutions Inc", 25000.00, "USD", "APPROVED", "2024-01-15", "2024-01-16", "Jane Director", "Engineering", "CC-200",
             json.dumps([{"item": "Software License", "qty": 50, "unit_price": 500, "total": 25000}])),
            ("PO-2024-003", "V003", "Global Supplies Ltd", 8500.00, "USD", "APPROVED", "2024-01-20", "2024-01-21", "Bob Approver", "Operations", "CC-300",
             json.dumps([{"item": "Office Supplies", "qty": 1000, "unit_price": 8.5, "total": 8500}])),
            ("PO-2024-004", "V001", "Acme Corporation", 30000.00, "USD", "APPROVED", "2024-02-01", "2024-02-02", "John Manager", "IT", "CC-100",
             json.dumps([{"item": "Annual Maintenance", "qty": 1, "unit_price": 30000, "total": 30000}])),
            ("PO-2024-005", "V004", "Premier Services", 45000.00, "USD", "APPROVED", "2024-02-10", "2024-02-11", "Sarah VP", "HR", "CC-400",
             json.dumps([{"item": "Training Program", "qty": 30, "unit_price": 1500, "total": 45000}])),
        ]
        
        for po in purchase_orders:
            cursor.execute("""
                INSERT OR IGNORE INTO erp_purchase_orders 
                (po_number, vendor_id, vendor_name, total_amount, currency, status, 
                 created_date, approved_date, approved_by, department, cost_center, line_items)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, po)
        
        # Sample GRNs
        grns = [
            ("GRN-2024-001", "PO-2024-001", "V001", "2024-01-12", "Warehouse Staff", "MAIN", "COMPLETE", 
             json.dumps([{"item": "Consulting Services", "qty_received": 100}]), "All items received"),
            ("GRN-2024-002", "PO-2024-002", "V002", "2024-01-17", "IT Team", "VIRTUAL", "COMPLETE",
             json.dumps([{"item": "Software License", "qty_received": 50}]), "Licenses activated"),
            ("GRN-2024-003", "PO-2024-003", "V003", "2024-01-22", "Office Admin", "MAIN", "COMPLETE",
             json.dumps([{"item": "Office Supplies", "qty_received": 1000}]), "Full delivery"),
        ]
        
        for grn in grns:
            cursor.execute("""
                INSERT OR IGNORE INTO erp_grn 
                (grn_number, po_number, vendor_id, received_date, received_by, warehouse, status, line_items, notes)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, grn)
        
        # Chart of Accounts
        accounts = [
            ("1000", "Cash", "ASSET", None),
            ("1100", "Accounts Receivable", "ASSET", None),
            ("2000", "Accounts Payable", "LIABILITY", None),
            ("2100", "Accrued Expenses", "LIABILITY", None),
            ("3000", "Retained Earnings", "EQUITY", None),
            ("4000", "Revenue", "REVENUE", None),
            ("5000", "Cost of Goods Sold", "EXPENSE", None),
            ("5100", "Consulting Expense", "EXPENSE", "5000"),
            ("5200", "Software Expense", "EXPENSE", "5000"),
            ("5300", "Office Supplies Expense", "EXPENSE", "5000"),
            ("5400", "Training Expense", "EXPENSE", "5000"),
            ("6000", "Operating Expenses", "EXPENSE", None),
        ]
        
        for acc in accounts:
            cursor.execute("""
                INSERT OR IGNORE INTO erp_chart_of_accounts 
                (account_code, account_name, account_type, parent_account)
                VALUES (?, ?, ?, ?)
            """, acc)
        
        # Invoice History
        history = [
            ("HIST-001", "INV-2023-100", "V001", "Acme Corporation", 12000.00, "2023-10-15", "2023-11-10", "PAID", "PO-2023-050"),
            ("HIST-002", "INV-2023-150", "V001", "Acme Corporation", 8500.00, "2023-11-01", "2023-12-01", "PAID", "PO-2023-075"),
            ("HIST-003", "INV-2023-200", "V002", "Tech Solutions Inc", 15000.00, "2023-11-15", "2023-12-15", "PAID", "PO-2023-100"),
            ("HIST-004", "INV-2023-250", "V003", "Global Supplies Ltd", 5000.00, "2023-12-01", "2024-01-05", "PAID", "PO-2023-125"),
        ]
        
        for h in history:
            cursor.execute("""
                INSERT OR IGNORE INTO erp_invoice_history 
                (history_id, invoice_id, vendor_id, vendor_name, amount, invoice_date, paid_date, status, po_number)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, h)
        
        conn.commit()
        conn.close()
        
        logger.info("📊 Mock ERP seeded with sample data")
    
    # =========================================================================
    # VENDOR OPERATIONS
    # =========================================================================
    
    def get_vendor(self, vendor_name: str) -> Optional[Dict[str, Any]]:
        """Get vendor by name"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT * FROM erp_vendors 
            WHERE UPPER(vendor_name) LIKE UPPER(?)
            LIMIT 1
        """, (f"%{vendor_name}%",))
        
        row = cursor.fetchone()
        conn.close()
        
        if row:
            return dict(row)
        return None
    
    def get_vendor_by_id(self, vendor_id: str) -> Optional[Dict[str, Any]]:
        """Get vendor by ID"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        cursor.execute("SELECT * FROM erp_vendors WHERE vendor_id = ?", (vendor_id,))
        row = cursor.fetchone()
        conn.close()
        
        if row:
            return dict(row)
        return None
    
    # =========================================================================
    # PURCHASE ORDER OPERATIONS
    # =========================================================================
    
    def fetch_purchase_orders(
        self, 
        vendor_name: Optional[str] = None,
        invoice_id: Optional[str] = None,
        amount: Optional[float] = None,
        tolerance_pct: float = 10.0
    ) -> List[Dict[str, Any]]:
        """
        Fetch matching Purchase Orders.
        Matches by vendor name and/or amount within tolerance.
        """
        conn = self._get_connection()
        cursor = conn.cursor()
        
        query = "SELECT * FROM erp_purchase_orders WHERE status = 'APPROVED'"
        params = []
        
        if vendor_name:
            query += " AND UPPER(vendor_name) LIKE UPPER(?)"
            params.append(f"%{vendor_name}%")
        
        cursor.execute(query, params)
        rows = cursor.fetchall()
        conn.close()
        
        results = []
        for row in rows:
            po = dict(row)
            po['line_items'] = json.loads(po.get('line_items', '[]'))
            
            # If amount specified, check tolerance
            if amount:
                po_amount = po.get('total_amount', 0)
                diff_pct = abs(amount - po_amount) / max(po_amount, 1) * 100
                if diff_pct <= tolerance_pct:
                    po['match_confidence'] = 1.0 - (diff_pct / 100)
                    results.append(po)
            else:
                results.append(po)
        
        # Sort by match confidence if available
        results.sort(key=lambda x: x.get('match_confidence', 0), reverse=True)
        
        logger.info(f"📋 ERP: Found {len(results)} matching POs for vendor '{vendor_name}'")
        
        return results
    
    def get_purchase_order(self, po_number: str) -> Optional[Dict[str, Any]]:
        """Get specific PO by number"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        cursor.execute("SELECT * FROM erp_purchase_orders WHERE po_number = ?", (po_number,))
        row = cursor.fetchone()
        conn.close()
        
        if row:
            po = dict(row)
            po['line_items'] = json.loads(po.get('line_items', '[]'))
            return po
        return None
    
    def create_purchase_order(self, po_data: Dict[str, Any]) -> Dict[str, Any]:
        """Create a new PO (for testing)"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        po_number = po_data.get('po_number', f"PO-{datetime.now().strftime('%Y%m%d%H%M%S')}")
        
        cursor.execute("""
            INSERT INTO erp_purchase_orders 
            (po_number, vendor_id, vendor_name, total_amount, currency, status, 
             created_date, approved_date, approved_by, department, cost_center, line_items)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            po_number,
            po_data.get('vendor_id', 'V999'),
            po_data.get('vendor_name'),
            po_data.get('amount'),
            po_data.get('currency', 'USD'),
            'APPROVED',
            datetime.now().strftime('%Y-%m-%d'),
            datetime.now().strftime('%Y-%m-%d'),
            'System',
            po_data.get('department', 'General'),
            po_data.get('cost_center', 'CC-999'),
            json.dumps(po_data.get('line_items', []))
        ))
        
        conn.commit()
        conn.close()
        
        logger.info(f"📋 ERP: Created PO {po_number}")
        
        return {"success": True, "po_number": po_number}
    
    # =========================================================================
    # GOODS RECEIVED NOTES
    # =========================================================================
    
    def fetch_grn(self, po_number: str) -> List[Dict[str, Any]]:
        """Fetch GRNs for a PO"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        cursor.execute("SELECT * FROM erp_grn WHERE po_number = ?", (po_number,))
        rows = cursor.fetchall()
        conn.close()
        
        results = []
        for row in rows:
            grn = dict(row)
            grn['line_items'] = json.loads(grn.get('line_items', '[]'))
            results.append(grn)
        
        logger.info(f"📦 ERP: Found {len(results)} GRNs for PO {po_number}")
        
        return results
    
    # =========================================================================
    # INVOICE HISTORY
    # =========================================================================
    
    def fetch_invoice_history(self, vendor_name: str, limit: int = 10) -> List[Dict[str, Any]]:
        """Fetch invoice history for vendor"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT * FROM erp_invoice_history 
            WHERE UPPER(vendor_name) LIKE UPPER(?)
            ORDER BY invoice_date DESC
            LIMIT ?
        """, (f"%{vendor_name}%", limit))
        
        rows = cursor.fetchall()
        conn.close()
        
        results = [dict(row) for row in rows]
        
        logger.info(f"📜 ERP: Found {len(results)} historical invoices for '{vendor_name}'")
        
        return results
    
    # =========================================================================
    # JOURNAL ENTRIES / GENERAL LEDGER
    # =========================================================================
    
    def post_journal_entries(
        self, 
        invoice_id: str, 
        entries: List[Dict[str, Any]],
        posted_by: str = "SYSTEM"
    ) -> Dict[str, Any]:
        """Post journal entries to General Ledger"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        transaction_id = f"TXN-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:6]}"
        entry_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        posted_entries = []
        
        for entry in entries:
            entry_id = f"JE-{uuid.uuid4().hex[:8]}"
            
            cursor.execute("""
                INSERT INTO erp_journal_entries 
                (entry_id, transaction_id, invoice_id, entry_date, account_code, 
                 account_name, debit, credit, description, posted_by, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'POSTED')
            """, (
                entry_id,
                transaction_id,
                invoice_id,
                entry_date,
                entry.get('account_code'),
                entry.get('account_name', ''),
                entry.get('debit', 0),
                entry.get('credit', 0),
                entry.get('description', ''),
                posted_by
            ))
            
            posted_entries.append({
                "entry_id": entry_id,
                "account_code": entry.get('account_code'),
                "debit": entry.get('debit', 0),
                "credit": entry.get('credit', 0)
            })
        
        conn.commit()
        conn.close()
        
        logger.info(f"📝 ERP: Posted {len(entries)} journal entries. TXN: {transaction_id}")
        
        return {
            "success": True,
            "transaction_id": transaction_id,
            "entries_posted": len(entries),
            "posted_entries": posted_entries,
            "posted_at": entry_date
        }
    
    def get_journal_entries(self, invoice_id: str) -> List[Dict[str, Any]]:
        """Get journal entries for an invoice"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT * FROM erp_journal_entries 
            WHERE invoice_id = ?
            ORDER BY entry_date
        """, (invoice_id,))
        
        rows = cursor.fetchall()
        conn.close()
        
        return [dict(row) for row in rows]
    
    # =========================================================================
    # ACCOUNTS PAYABLE
    # =========================================================================
    
    def create_payable(
        self,
        invoice_id: str,
        vendor_name: str,
        amount: float,
        due_date: str,
        currency: str = "USD"
    ) -> Dict[str, Any]:
        """Create an Accounts Payable entry"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        ap_id = f"AP-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4]}"
        vendor = self.get_vendor(vendor_name)
        vendor_id = vendor.get('vendor_id') if vendor else 'V999'
        
        cursor.execute("""
            INSERT INTO erp_accounts_payable 
            (ap_id, invoice_id, vendor_id, vendor_name, amount, currency, due_date, status)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING')
        """, (ap_id, invoice_id, vendor_id, vendor_name, amount, currency, due_date))
        
        conn.commit()
        conn.close()
        
        logger.info(f"💳 ERP: Created AP entry {ap_id} for ${amount:,.2f}")
        
        return {
            "success": True,
            "ap_id": ap_id,
            "invoice_id": invoice_id,
            "amount": amount,
            "due_date": due_date
        }
    
    # =========================================================================
    # PAYMENT SCHEDULING
    # =========================================================================
    
    def schedule_payment(
        self,
        invoice_id: str,
        vendor_name: str,
        amount: float,
        due_date: str,
        payment_method: str = "ACH"
    ) -> Dict[str, Any]:
        """Schedule a payment"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        payment_id = f"PAY-{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:4]}"
        vendor = self.get_vendor(vendor_name)
        vendor_id = vendor.get('vendor_id') if vendor else 'V999'
        
        # Calculate payment date (due date or next business day)
        scheduled_date = due_date
        
        cursor.execute("""
            INSERT INTO erp_payments 
            (payment_id, invoice_id, vendor_id, vendor_name, amount, currency, 
             scheduled_date, payment_method, status)
            VALUES (?, ?, ?, ?, ?, 'USD', ?, ?, 'SCHEDULED')
        """, (payment_id, invoice_id, vendor_id, vendor_name, amount, scheduled_date, payment_method))
        
        conn.commit()
        conn.close()
        
        logger.info(f"💰 ERP: Scheduled payment {payment_id} for ${amount:,.2f} on {scheduled_date}")
        
        return {
            "success": True,
            "payment_id": payment_id,
            "invoice_id": invoice_id,
            "vendor_name": vendor_name,
            "amount": amount,
            "scheduled_date": scheduled_date,
            "payment_method": payment_method,
            "status": "SCHEDULED"
        }
    
    def get_scheduled_payments(self, status: str = "SCHEDULED") -> List[Dict[str, Any]]:
        """Get all scheduled payments"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        cursor.execute("""
            SELECT * FROM erp_payments 
            WHERE status = ?
            ORDER BY scheduled_date
        """, (status,))
        
        rows = cursor.fetchall()
        conn.close()
        
        return [dict(row) for row in rows]
    
    # =========================================================================
    # REPORTING
    # =========================================================================
    
    def get_ap_aging_report(self) -> Dict[str, Any]:
        """Get Accounts Payable aging report"""
        conn = self._get_connection()
        cursor = conn.cursor()
        
        today = datetime.now().strftime('%Y-%m-%d')
        
        cursor.execute("""
            SELECT 
                vendor_name,
                SUM(amount) as total_owed,
                COUNT(*) as invoice_count
            FROM erp_accounts_payable 
            WHERE status = 'PENDING'
            GROUP BY vendor_name
        """)
        
        rows = cursor.fetchall()
        conn.close()
        
        return {
            "report_date": today,
            "vendors": [dict(row) for row in rows],
            "total_payable": sum(row['total_owed'] for row in rows)
        }
    
    def get_transaction_summary(self, invoice_id: str) -> Dict[str, Any]:
        """Get complete transaction summary for an invoice"""
        journal_entries = self.get_journal_entries(invoice_id)
        
        conn = self._get_connection()
        cursor = conn.cursor()
        
        # Get AP entry
        cursor.execute("SELECT * FROM erp_accounts_payable WHERE invoice_id = ?", (invoice_id,))
        ap_row = cursor.fetchone()
        
        # Get payment
        cursor.execute("SELECT * FROM erp_payments WHERE invoice_id = ?", (invoice_id,))
        payment_row = cursor.fetchone()
        
        conn.close()
        
        return {
            "invoice_id": invoice_id,
            "journal_entries": journal_entries,
            "accounts_payable": dict(ap_row) if ap_row else None,
            "payment": dict(payment_row) if payment_row else None
        }


# =============================================================================
# GLOBAL INSTANCE
# =============================================================================

mock_erp = MockERP()


# =============================================================================
# CONVENIENCE FUNCTIONS (for use in MCP clients)
# =============================================================================

def fetch_purchase_orders(vendor_name: str = None, amount: float = None, **kwargs) -> Dict[str, Any]:
    """Fetch POs from ERP"""
    pos = mock_erp.fetch_purchase_orders(vendor_name=vendor_name, amount=amount)
    return {
        "success": True,
        "matched_pos": pos,
        "total_found": len(pos),
        "api": "mock_erp"
    }


def fetch_grn(po_number: str) -> Dict[str, Any]:
    """Fetch GRNs for a PO"""
    grns = mock_erp.fetch_grn(po_number)
    return {
        "success": True,
        "matched_grns": grns,
        "total_found": len(grns),
        "api": "mock_erp"
    }


def fetch_invoice_history(vendor_name: str) -> Dict[str, Any]:
    """Fetch invoice history"""
    history = mock_erp.fetch_invoice_history(vendor_name)
    return {
        "success": True,
        "history": history,
        "total_found": len(history),
        "api": "mock_erp"
    }


def post_journal_entries(invoice_id: str, entries: List[Dict]) -> Dict[str, Any]:
    """Post journal entries"""
    result = mock_erp.post_journal_entries(invoice_id, entries)
    result["api"] = "mock_erp"
    return result


def schedule_payment(invoice_id: str, vendor_name: str, amount: float, due_date: str) -> Dict[str, Any]:
    """Schedule payment"""
    result = mock_erp.schedule_payment(invoice_id, vendor_name, amount, due_date)
    result["api"] = "mock_erp"
    return result


def create_payable(invoice_id: str, vendor_name: str, amount: float, due_date: str) -> Dict[str, Any]:
    """Create AP entry"""
    result = mock_erp.create_payable(invoice_id, vendor_name, amount, due_date)
    result["api"] = "mock_erp"
    return result
