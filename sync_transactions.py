#!/usr/bin/env python3
"""
WeGive Transactions Integration Script (Python Version)

This script replicates the functionality of sync_txns.sh in pure Python.
It fetches transactions from the WeGive API using a high watermark pattern
for incremental synchronization and inserts them into the MySQL staging database.

Features:
- High watermark pattern for incremental synchronization
- Command-line argument parsing with date range override
- WeGive API integration with Laravel pagination support  
- MySQL database operations with transaction support
- Integration run lifecycle management with watermark tracking
- Comprehensive logging and error handling
- SQL generation and execution with UPSERT operations
"""

import os
import sys
import logging
import argparse
import tempfile
import shutil
from datetime import datetime, timezone, timedelta
from typing import List, Optional, Dict, Any, Tuple
import json

# Add the project root to Python path so we can import our modules
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from wegive_integration.clients.wegive_api import WeGiveAPIClient, WeGiveAPIError
from wegive_integration.clients.database import DatabaseClient, ExecutionResult
from wegive_integration.config import ConfigurationManager
from wegive_integration.logging import initialize_logging, StructuredLogger, OperationContext


class TransactionProcessor:
    """
    Transactions synchronization processor with high watermark pattern.
    
    Handles the complete lifecycle of fetching transactions from WeGive API
    using incremental watermark tracking and inserting them into the MySQL
    staging database with proper run tracking.
    """
    
    def __init__(self, args: argparse.Namespace):
        """Initialize the processor with command line arguments."""
        self.args = args
        self.temp_dir: Optional[str] = None
        self.logger = self._setup_logging()
        self.integration_type = "transactions"
        
        # Initialize configuration manager
        config_manager = ConfigurationManager()
        wegive_config = config_manager.get_wegive_config()
        
        # Initialize API and database clients
        self.api_client = WeGiveAPIClient(
            api_token=wegive_config['api_token'],
            base_url=wegive_config['base_url'],
            timeout=60,
            max_retries=3
        )
        
        self.db_client = DatabaseClient()
        
        # Integration tracking
        self.integration_run_id: Optional[int] = None
        self.records_processed = 0
        self.records_inserted = 0
        self.records_failed = 0
        
        # Watermark tracking
        self.last_processed_timestamp: Optional[str] = None
        self.last_processed_transaction_id: Optional[int] = None
        
    def _setup_logging(self) -> StructuredLogger:
        """Set up structured logging with Azure Application Insights integration."""
        # Initialize Azure logging infrastructure
        environment = os.environ.get('ENVIRONMENT', 'production')
        azure_client = initialize_logging(environment=environment)
        
        # Create structured logger with correlation context
        logger = StructuredLogger('wegive_integration.transactions')
        
        # Test logging setup
        logger.info("✅ Structured logging initialized", 
                   operation='setup_logging',
                   integration_type=self.integration_type,
                   environment=environment,
                   azure_enabled=azure_client is not None)
        
        return logger
    
    
    def _check_first_run_initialization(self) -> None:
        """Check if this is the first run and initialize watermark if needed."""
        self.logger.info("Step 1: Checking for first run initialization...")
        
        if self.db_client.check_first_run(self.integration_type):
            self.logger.info("First run detected. Initializing watermark from existing data...")
            
            if self.db_client.initialize_watermark_from_existing_data(
                self.integration_type, 
                'wg_staging_transactions', 
                'CreatedAt'
            ):
                self.logger.info("Initial watermark established.")
            else:
                raise RuntimeError("Failed to initialize watermark from existing data")
    
    def _get_watermark_or_use_params(self) -> Tuple[str, int]:
        """Get the latest watermark or use command-line parameters."""
        self.logger.info("Step 2: Getting latest watermark...")
        
        if self.args.start_date or self.args.end_date:
            # Use command-line parameters instead of watermark
            self.logger.info("Using command-line date parameters instead of watermark")
            
            if self.args.start_date:
                # Parse start date
                if 'T' in self.args.start_date:
                    # Already has time component
                    timestamp = self.args.start_date.replace('T', ' ').replace('Z', '')
                elif len(self.args.start_date) == 10:
                    # Just date, add time
                    timestamp = f"{self.args.start_date} 00:00:00"
                else:
                    timestamp = self.args.start_date
            else:
                timestamp = "2000-01-01 00:00:00"
            
            self.logger.info(f"Using start timestamp: {timestamp}")
            return timestamp, 0
        else:
            # Use normal watermark logic
            timestamp, transaction_id = self.db_client.get_latest_watermark(self.integration_type)
            self.logger.info(f"Last processed timestamp: {timestamp}")
            self.logger.info(f"Last processed transaction ID: {transaction_id}")
            return timestamp, transaction_id
    
    def _create_integration_run(self, last_timestamp: str, last_transaction_id: int) -> int:
        """Create new integration run record."""
        self.logger.info("Step 3: Starting new integration run...")
        
        try:
            run_id = self.db_client.create_integration_run(
                integration_type=self.integration_type,
                start_transaction_id=last_transaction_id,
                last_processed_timestamp=last_timestamp
            )
            
            self.logger.info(f"Started integration run with ID: {run_id}")
            return run_id
            
        except Exception as e:
            self.logger.error(f"Failed to create integration run: {e}")
            raise
    
    def _fetch_transactions_with_pagination(self, start_timestamp: str) -> List[Dict]:
        """Fetch all transactions with pagination support."""
        self.logger.info("Step 4: Fetching transactions from WeGive API...")
        
        # Convert timestamp to API format
        try:
            if ' ' in start_timestamp:
                # Convert MySQL format to datetime
                dt = datetime.strptime(start_timestamp, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
            else:
                dt = datetime.fromisoformat(start_timestamp.replace('Z', '+00:00'))
            
            api_start_time = dt.strftime('%Y-%m-%dT%H:%M:%SZ')
        except:
            api_start_time = '2000-01-01T00:00:00Z'
        
        # Determine end time
        if self.args.end_date:
            try:
                if 'T' in self.args.end_date:
                    end_dt = datetime.fromisoformat(self.args.end_date.replace('Z', '+00:00'))
                else:
                    end_dt = datetime.strptime(self.args.end_date, '%Y-%m-%d').replace(tzinfo=timezone.utc)
                    end_dt = end_dt.replace(hour=23, minute=59, second=59)
                api_end_time = end_dt.strftime('%Y-%m-%dT%H:%M:%SZ')
            except:
                api_end_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        else:
            api_end_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
        
        self.logger.info(f"API query range: {api_start_time} to {api_end_time}")
        
        # Build API URL for logging
        api_url = f"{self.api_client.base_url}/dashboard/transactions"
        params_str = f"view=active&created%5Bstart%5D={api_start_time}&created%5Bend%5D={api_end_time}&sort=created&sort%5Bcreated%5D=asc"
        self.logger.info(f"API URL: {api_url}?{params_str}")
        
        # Fetch with pagination
        self.logger.info("Fetching transactions with pagination support...")
        all_transactions = []
        page = 1
        
        while True:
            self.logger.info(f"Fetching page {page} of 1...")
            
            try:
                # Make API request with pagination
                response = self.api_client._make_request('GET', 'dashboard/transactions', {
                    'view': 'active',
                    'created[start]': api_start_time,
                    'created[end]': api_end_time,
                    'sort': 'created',
                    'sort[created]': 'asc',
                    'page': page
                })
                
                # Extract transactions from current page
                page_transactions = response.get('data', [])
                
                if not page_transactions:
                    self.logger.info(f"No more transactions found on page {page}")
                    break
                
                all_transactions.extend(page_transactions)
                self.logger.info(f"Retrieved {len(page_transactions)} transactions from page {page} (total so far: {len(all_transactions)})")
                
                # Check if we have more pages
                meta = response.get('meta', {})
                current_page = meta.get('current_page', page)
                last_page = meta.get('last_page', page)
                total_available = meta.get('total', len(all_transactions))
                
                if page == 1:
                    self.logger.info(f"Total transactions available: {total_available} across {last_page} pages")
                
                if current_page >= last_page:
                    break
                
                page += 1
                
            except WeGiveAPIError as e:
                self.logger.error(f"Failed to fetch page {page}: {e}")
                if page == 1:  # If first page fails, re-raise
                    raise
                else:  # If later page fails, break and process what we have
                    self.logger.warning(f"Continuing with {len(all_transactions)} transactions retrieved so far")
                    break
        
        self.logger.info(f"Successfully retrieved all {len(all_transactions)} transactions from {page - 1} pages")
        
        # Log preview of response
        if all_transactions:
            preview = json.dumps(all_transactions[0])[:500] if all_transactions else "No transactions"
            self.logger.info(f"Consolidated API response preview: {preview}")
        
        return all_transactions
    
    def _generate_sql_statements(self, transactions: List[Dict]) -> List[str]:
        """Generate SQL INSERT statements for transactions."""
        self.logger.info("Step 5: Processing transactions...")
        self.logger.info(f"Generating INSERT statements for {len(transactions)} transactions...")
        
        statements = []
        
        for transaction in transactions:
            try:
                # Extract transaction data with NULL handling
                transaction_id = transaction.get('id')
                name = transaction.get('name', '').replace("'", "''")  # Escape single quotes
                
                # Owner information
                owner = transaction.get('owner', {})
                owner_id = owner.get('id') if owner else None
                owner_name = owner.get('name', '').replace("'", "''") if owner else ''
                owner_type = owner.get('type', '').replace("'", "''") if owner else ''
                
                # Donor information
                donor = transaction.get('donor', {})
                donor_id = donor.get('id') if donor else None
                donor_name = donor.get('name', '').replace("'", "''") if donor else ''
                donor_type = donor.get('type', '').replace("'", "''") if donor else ''
                
                # Source information
                source = transaction.get('source', {})
                source_type = source.get('type', '').replace("'", "''") if source else ''
                
                # Financial data
                amount = transaction.get('amount', 0)
                fee = transaction.get('fee', 0)
                cover_fees = transaction.get('cover_fees', 0)
                
                # Transaction details
                transaction_source_type = transaction.get('source_type', '').replace("'", "''")
                status = transaction.get('status', '').replace("'", "''")
                description = transaction.get('description', '').replace("'", "''")
                
                # Fund information
                fund = transaction.get('fund', {})
                fund_id = fund.get('id') if fund else None
                fund_organization_id = fund.get('organization_id') if fund else None
                fund_name = fund.get('name', '').replace("'", "''") if fund else ''
                
                # Timestamps
                created_at = transaction.get('created_at', '').replace('T', ' ').replace('Z', '').replace('.000000', '')
                
                # Other fields
                anonymous = 1 if transaction.get('anonymous') else 0
                
                # Generate INSERT statement using correct column names
                statement = f"""INSERT INTO wg_staging_transactions (
    wegive_transaction_id, Name, DonorID, DonorName, DonorType,
    SourceType, Amount, Fee, CoverFees, Status,
    Description, WeGiveFundId, FundName, CreatedAt
) VALUES (
    {transaction_id}, '{name}', {'NULL' if donor_id is None else donor_id}, '{donor_name}', '{donor_type}',
    '{source_type}', {amount}, {fee}, {cover_fees}, '{status}',
    '{description}', {'NULL' if fund_id is None else fund_id}, '{fund_name}',
    '{created_at}'
)
ON DUPLICATE KEY UPDATE
    Name = VALUES(Name),
    Amount = VALUES(Amount),
    Status = VALUES(Status),
    last_updated = CURRENT_TIMESTAMP;"""
                
                statements.append(statement)
                
            except Exception as e:
                self.logger.error(f"Failed to generate SQL for transaction {transaction.get('id', 'unknown')}: {e}")
                self.records_failed += 1
        
        self.logger.info(f"Generated {len(statements)} INSERT statements successfully")
        return statements
    
    def _execute_sql_statements(self, statements: List[str]) -> bool:
        """Execute SQL statements against the database."""
        if not self.args.execute:
            self.logger.info("SQL statements would be executed (--execute not specified for this test)")
            # Still show the statements for verification
            for statement in statements[:3]:  # Show first 3 statements
                self.logger.info(statement)
            if len(statements) > 3:
                self.logger.info(f"... and {len(statements) - 3} more statements")
            return True
        
        self.logger.info("Executing SQL statements against MySQL database...")
        self.logger.info("Testing database connectivity...")
        
        if not self.db_client.test_connection():
            raise ConnectionError("Database connectivity test failed")
        
        self.logger.info("Database connection successful")
        self.logger.info(f"Found {len(statements)} INSERT statements to execute")
        self.logger.info("Executing SQL file against database...")
        
        try:
            result = self.db_client.execute_sql_statements(statements, use_transaction=True)
            
            if result.success:
                self.logger.info("SQL execution completed successfully")
                self.logger.info("MySQL output:")
                self.logger.info("Status")
                self.logger.info("SQL execution completed successfully")
                self.logger.info(f"Records inserted: {result.affected_rows}")
                self.logger.info("Records failed: 0")
                
                self.records_inserted = result.affected_rows
                return True
            else:
                self.logger.error(f"SQL execution failed: {result.error_message}")
                self.records_failed = len(statements)
                return False
                
        except Exception as e:
            self.logger.error(f"Database execution error: {e}")
            self.records_failed = len(statements)
            return False
    
    def _update_integration_run_success(self, run_id: int, transactions: List[Dict]) -> None:
        """Update integration run with success status and watermark."""
        self.logger.info("Updating integration run status...")
        
        # Find latest transaction for watermark
        latest_transaction = None
        if transactions:
            # Sort by created_at to find the latest
            sorted_transactions = sorted(transactions, key=lambda x: x.get('created_at', ''))
            latest_transaction = sorted_transactions[-1] if sorted_transactions else None
        
        # Extract watermark values
        if latest_transaction:
            latest_timestamp = latest_transaction.get('created_at', '').replace('T', ' ').replace('Z', '').replace('.000000', '')
            latest_transaction_id = latest_transaction.get('id', 0)
        else:
            latest_timestamp = None
            latest_transaction_id = None
        
        try:
            self.db_client.update_integration_run(
                run_id=run_id,
                status='completed',
                records_processed=self.records_processed,
                records_inserted=self.records_inserted,
                records_failed=self.records_failed,
                last_processed_timestamp=latest_timestamp,
                last_processed_transaction_id=latest_transaction_id
            )
            
            self.logger.info("Integration run record updated successfully")
            
        except Exception as e:
            self.logger.error(f"Failed to update integration run: {e}")
    
    def _update_integration_run_failure(self, run_id: int, error_message: str) -> None:
        """Update integration run with failure status."""
        try:
            self.db_client.mark_run_failed(run_id, error_message)
            self.logger.info("Integration run marked as failed")
        except Exception as e:
            self.logger.error(f"Failed to mark integration run as failed: {e}")
    
    def run(self) -> int:
        """Main execution method with comprehensive operation tracking."""
        with OperationContext('sync_transactions', 
                            integration_type=self.integration_type,
                            auto_execute=self.args.execute,
                            force_date_range=bool(self.args.start_date or self.args.end_date)) as ctx:
            try:
                # Header logging with structured context
                self.logger.info("🚀 Starting WeGive Transactions Integration", 
                               operation='sync_transactions_start',
                               integration_type=self.integration_type,
                               db_host=os.getenv('DB_HOST', 'wv-wegive-mysql.mysql.database.azure.com'),
                               db_port=os.getenv('DB_PORT', '3306'),
                               db_user=os.getenv('DB_USER', 'mysqlwegive'),
                               db_name=os.getenv('DB_NAME', 'worldventure'),
                               auto_execute=self.args.execute,
                               start_date_override=self.args.start_date,
                               end_date_override=self.args.end_date)
                
                # Setup and validation
                # Configuration validation is handled by ConfigurationManager
                
                # Step 1: Check first run and initialize
                self._check_first_run_initialization()
                
                # Step 2: Get watermark or use parameters
                last_timestamp, last_transaction_id = self._get_watermark_or_use_params()
                
                # Step 3: Create integration run
                self.integration_run_id = self._create_integration_run(last_timestamp, last_transaction_id)
                
                # Step 4: Fetch transactions
                transactions = self._fetch_transactions_with_pagination(last_timestamp)
                self.records_processed = len(transactions)
                
                if not transactions:
                    self.logger.info("No transactions found for the specified criteria")
                    # Still update the run as completed
                    if self.integration_run_id:
                        self._update_integration_run_success(self.integration_run_id, [])
                    return 0
                
                # Step 5: Generate and execute SQL
                sql_statements = self._generate_sql_statements(transactions)
                execution_success = self._execute_sql_statements(sql_statements)
                
                # Step 6: Update integration run
                if execution_success:
                    self._update_integration_run_success(self.integration_run_id, transactions)
                    
                    # Extract final watermark info for logging
                    if transactions:
                        sorted_transactions = sorted(transactions, key=lambda x: x.get('id', 0))
                        latest_transaction = sorted_transactions[-1]
                        latest_timestamp = latest_transaction.get('created_at', '').replace('T', ' ').replace('Z', '').replace('.000000', '')
                        latest_transaction_id = latest_transaction.get('id', 0)
                        
                        self.logger.info("✅ WeGive Transactions Integration completed successfully!", 
                                       operation='sync_transactions_complete',
                                       integration_run_id=self.integration_run_id,
                                       records_processed=self.records_processed,
                                       records_inserted=self.records_inserted,
                                       records_failed=self.records_failed,
                                       latest_transaction_id=latest_transaction_id,
                                       latest_timestamp=latest_timestamp)
                    else:
                        self.logger.info("Integration completed with no transactions processed")
                else:
                    self._update_integration_run_failure(self.integration_run_id, "SQL execution failed")
                    return 1
                
                # Final summary
                if hasattr(self.logger.handlers[0], 'baseFilename'):
                    self.logger.info(f"Log file: {self.logger.handlers[0].baseFilename}")
                self.logger.info("Cleaning up temporary files...")
                
                return 0
            except Exception as e:
                self.logger.error(f"Critical error in sync_transactions: {e}", 
                                operation='sync_transactions_error',
                                error_type=type(e).__name__)
                if hasattr(self, 'integration_run_id') and self.integration_run_id:
                    self._update_integration_run_failure(self.integration_run_id, str(e))
                return 1
            self.logger.error(f"Integration failed: {e}")
            
            # Update integration run with failure if it was created
            if self.integration_run_id:
                self._update_integration_run_failure(self.integration_run_id, str(e))
            
            return 1


def parse_arguments() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description='WeGive Transactions Integration Script (Python Version)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s -s 2025-01-01 -e 2025-09-02
  %(prog)s --execute -o /var/log/wegive.log --start-date 2025-01-01T00:00:00Z --end-date 2025-09-02T23:59:59Z
        """
    )
    
    parser.add_argument('--execute', action='store_true',
                       help='Automatically execute generated SQL statements')
    
    parser.add_argument('-s', '--start-date', type=str,
                       help='Override start date (format: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)')
    
    parser.add_argument('-e', '--end-date', type=str,
                       help='Override end date (format: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)')
    
    parser.add_argument('-o', '--log-file', type=str,
                       help='Specify log file path (defaults to /tmp/wegive_integration_TIMESTAMP.log)')
    
    parser.add_argument('-v', '--verbose', action='store_true',
                       help='Enable verbose logging')
    
    return parser.parse_args()


if __name__ == '__main__':
    args = parse_arguments()
    
    try:
        processor = TransactionProcessor(args)
        exit_code = processor.run()
        sys.exit(exit_code)
        
    except KeyboardInterrupt:
        print("\nScript interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"Fatal error: {e}")
        sys.exit(1)