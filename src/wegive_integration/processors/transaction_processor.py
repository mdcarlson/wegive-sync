"""
Transaction Processor

Handles the complete lifecycle of fetching transactions from WeGive API
using incremental watermark tracking and inserting them into the MySQL
staging database with proper run tracking.
"""

import os
import logging
import tempfile
import shutil
from datetime import datetime, timezone, timedelta
from typing import List, Optional, Dict, Any, Tuple
import json

from ..clients.wegive_api import WeGiveAPIClient, WeGiveAPIError
from ..clients.database import DatabaseClient, ExecutionResult
from ..config import ConfigurationManager


class TransactionProcessor:
    """
    Transactions synchronization processor with high watermark pattern.
    
    Handles the complete lifecycle of fetching transactions from WeGive API
    using incremental watermark tracking and inserting them into the MySQL
    staging database with proper run tracking.
    """
    
    def __init__(self, args):
        """Initialize the processor with command line arguments."""
        self.args = args
        self.temp_dir: Optional[str] = None
        self.logger = self._setup_logging()
        self.integration_type = "transactions"
        
        # Initialize configuration manager
        config_manager = ConfigurationManager()
        wegive_config = config_manager.get_wegive_config()
        
        # Initialize API client with Azure Key Vault secrets
        self.api_client = WeGiveAPIClient(
            api_token=wegive_config['api_token'],
            base_url=wegive_config['base_url'],
            timeout=60,
            max_retries=3
        )
        
        self.db_client = DatabaseClient()  # Will use Azure KV automatically
        
        # Integration tracking
        self.integration_run_id: Optional[int] = None
        self.records_processed = 0
        self.records_inserted = 0
        self.records_failed = 0
        
        # Watermark tracking
        self.last_processed_timestamp: Optional[str] = None
        self.last_processed_transaction_id: Optional[int] = None
        
    def _setup_logging(self) -> logging.Logger:
        """Set up logging configuration."""
        # Determine log file path
        if hasattr(self.args, 'log_file') and self.args.log_file:
            log_file = self.args.log_file
        else:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            log_file = f"/tmp/wegive_integration_{timestamp}.log"
        
        # Configure logging
        log_level = logging.DEBUG if hasattr(self.args, 'verbose') and self.args.verbose else logging.INFO
        
        # Create logger
        logger = logging.getLogger('wegive_transactions')
        logger.setLevel(log_level)
        
        # Clear existing handlers
        logger.handlers.clear()
        
        # Create formatters
        file_formatter = logging.Formatter('[%(asctime)s] %(message)s', 
                                         datefmt='%Y-%m-%d %H:%M:%S')
        console_formatter = logging.Formatter('[%(asctime)s] %(message)s',
                                            datefmt='%Y-%m-%d %H:%M:%S')
        
        # File handler
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(log_level)
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)
        
        # Console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(log_level)
        console_handler.setFormatter(console_formatter)
        logger.addHandler(console_handler)
        
        return logger
    
    def _validate_environment(self) -> None:
        """Validate that all required environment variables are set."""
        required_vars = ['WEGIVE_TOKEN', 'DB_PASSWORD']
        missing_vars = []
        
        for var in required_vars:
            if not os.getenv(var):
                missing_vars.append(var)
        
        if missing_vars:
            raise EnvironmentError(f"Missing required environment variables: {', '.join(missing_vars)}")
    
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
        total_pages = 1
        
        while page <= total_pages:
            self.logger.info(f"Fetching page {page} of {total_pages}...")
            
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
                
                # Extract data and pagination info
                if 'data' in response:
                    page_transactions = response['data']
                    all_transactions.extend(page_transactions)
                    
                    # Update total pages from pagination metadata
                    if 'last_page' in response:
                        total_pages = response['last_page']
                    elif 'meta' in response and 'last_page' in response['meta']:
                        total_pages = response['meta']['last_page']
                    
                    self.logger.info(f"Retrieved {len(page_transactions)} transactions from page {page}")
                    
                    # Break if no data or this was the last page
                    if not page_transactions or page >= total_pages:
                        break
                else:
                    self.logger.warning(f"No data found in response for page {page}")
                    break
                
                page += 1
                
            except WeGiveAPIError as e:
                self.logger.error(f"API error fetching page {page}: {e}")
                if e.status_code == 404:
                    # No more pages
                    break
                raise
            except Exception as e:
                self.logger.error(f"Unexpected error fetching page {page}: {e}")
                raise
        
        self.logger.info(f"Total transactions fetched: {len(all_transactions)}")
        return all_transactions
    
    def run(self) -> int:
        """Main execution method."""
        try:
            # Step 0: Environment validation
            self.logger.info("=== WeGive Transactions Integration Started ===")
            self._validate_environment()
            
            # Step 1: Check for first run initialization
            self._check_first_run_initialization()
            
            # Step 2: Get watermark or use command-line parameters
            last_timestamp, last_transaction_id = self._get_watermark_or_use_params()
            
            # Step 3: Create integration run
            self.integration_run_id = self._create_integration_run(last_timestamp, last_transaction_id)
            
            # Step 4: Fetch transactions with pagination
            transactions = self._fetch_transactions_with_pagination(last_timestamp)
            
            if not transactions:
                self.logger.info("No new transactions found. Integration complete.")
                self.db_client.complete_integration_run(
                    self.integration_run_id,
                    records_processed=0,
                    records_inserted=0,
                    records_failed=0
                )
                return 0
            
            # Step 5: Generate and execute SQL
            self.logger.info(f"Step 5: Processing {len(transactions)} transactions...")
            
            # Generate SQL file
            self.temp_dir = tempfile.mkdtemp(prefix="wegive_transactions_")
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            sql_file = os.path.join(self.temp_dir, f"wegive_transactions_{timestamp}.sql")
            
            self.logger.info(f"Generating SQL file: {sql_file}")
            
            with open(sql_file, 'w') as f:
                f.write("-- WeGive Transactions Integration\n")
                f.write(f"-- Generated: {datetime.now()}\n")
                f.write(f"-- Integration Run ID: {self.integration_run_id}\n\n")
                
                for i, transaction in enumerate(transactions, 1):
                    try:
                        # Generate INSERT ... ON DUPLICATE KEY UPDATE statement
                        sql = self._generate_transaction_sql(transaction, self.integration_run_id)
                        f.write(sql + "\n")
                        
                        self.records_processed += 1
                        
                        if i % 100 == 0:
                            self.logger.info(f"Processed {i}/{len(transactions)} transactions")
                            
                    except Exception as e:
                        self.logger.error(f"Error processing transaction {transaction.get('Id', 'unknown')}: {e}")
                        self.records_failed += 1
            
            self.logger.info(f"SQL file generated successfully: {sql_file}")
            
            # Execute SQL if requested
            if hasattr(self.args, 'execute') and self.args.execute:
                self.logger.info("Step 6: Executing SQL statements...")
                
                result = self.db_client.execute_sql_file(sql_file)
                
                if result.success:
                    self.records_inserted = result.affected_rows
                    self.logger.info(f"SQL execution completed. Rows affected: {self.records_inserted}")
                else:
                    self.logger.error(f"SQL execution failed: {result.error_message}")
                    raise RuntimeError(f"SQL execution failed: {result.error_message}")
            else:
                self.logger.info(f"SQL file ready for manual execution: {sql_file}")
                self.logger.info("Use --execute flag to automatically execute the SQL")
                # Copy to project directory for easy access
                project_sql_file = f"wegive_transactions_{timestamp}.sql"
                shutil.copy2(sql_file, project_sql_file)
                self.logger.info(f"SQL file also copied to: {project_sql_file}")
            
            # Step 7: Complete integration run
            self.logger.info("Step 7: Completing integration run...")
            
            self.db_client.complete_integration_run(
                self.integration_run_id,
                records_processed=self.records_processed,
                records_inserted=self.records_inserted if hasattr(self.args, 'execute') and self.args.execute else 0,
                records_failed=self.records_failed
            )
            
            self.logger.info("=== WeGive Transactions Integration Complete ===")
            self.logger.info(f"Records processed: {self.records_processed}")
            self.logger.info(f"Records inserted: {self.records_inserted if hasattr(self.args, 'execute') and self.args.execute else 'N/A (not executed)'}")
            self.logger.info(f"Records failed: {self.records_failed}")
            
            return 0
            
        except Exception as e:
            self.logger.error(f"Fatal error in transaction processing: {e}")
            
            # Mark integration run as failed if it was created
            if self.integration_run_id:
                try:
                    self.db_client.fail_integration_run(self.integration_run_id, str(e))
                except:
                    pass  # Don't fail on cleanup failure
            
            return 1
            
        finally:
            # Clean up temporary directory
            if self.temp_dir and os.path.exists(self.temp_dir):
                shutil.rmtree(self.temp_dir)
    
    def _generate_transaction_sql(self, transaction: Dict, run_id: int) -> str:
        """Generate SQL for a single transaction matching bash script format."""
        # Helper function to format values for SQL
        def sql_value(value):
            if value is None or value == '':
                return "NULL"
            elif isinstance(value, (int, float)):
                return str(value)
            elif isinstance(value, bool):
                return "1" if value else "0"
            else:
                # Escape single quotes and wrap in quotes
                escaped = str(value).replace("'", "''")
                return f"'{escaped}'"
        
        # Helper function to safely get nested values
        def safe_get(obj, *keys, default=None):
            """Safely navigate nested dictionaries, returning default if any key is None or missing"""
            current = obj
            for key in keys:
                if not isinstance(current, dict) or key not in current or current[key] is None:
                    return default
                current = current[key]
            return current
        
        # Convert datetime strings to MySQL format
        def convert_datetime(dt_str):
            if dt_str:
                try:
                    # Convert from ISO format to MySQL datetime
                    return dt_str.replace('T', ' ').replace('Z', '').split('.')[0]
                except:
                    return None
            return None
        
        # Extract transaction data matching the bash script mapping (use lowercase field names from API)
        transaction_id = transaction.get('id')
        name = transaction.get('name', '')
        date = convert_datetime(transaction.get('date', ''))
        created_at = convert_datetime(transaction.get('created_at', ''))
        amount = transaction.get('amount', 0)
        fee = transaction.get('fee', 0)
        cover_fees = 1 if transaction.get('cover_fees') else 0
        status = transaction.get('status', '')
        is_tax_deductible = 1 if transaction.get('is_tax_deductible') else 0
        description = transaction.get('description', '')
        source_type = transaction.get('source_type', '')
        
        # Donor information (from nested donor object)
        donor_name = safe_get(transaction, 'donor', 'name', default='')
        donor_id = safe_get(transaction, 'donor', 'id')
        donor_type = safe_get(transaction, 'donor', 'type', default='')
        
        # Payment source information (from nested source object)
        pmt_src_id = safe_get(transaction, 'source', 'id')
        pmt_src_type = safe_get(transaction, 'source', 'type', default='')
        pmt_src_name = safe_get(transaction, 'source', 'name', default='')
        pmt_src_created_at = convert_datetime(safe_get(transaction, 'source', 'created_at', default=''))
        pmt_src_email = safe_get(transaction, 'source', 'email', default='')
        pmt_src_last_four = safe_get(transaction, 'source', 'last_four', default='')
        pmt_src_issuer = safe_get(transaction, 'source', 'issuer', default='')
        pmt_src_exp = safe_get(transaction, 'source', 'expiration', default='')
        pmt_src_exp_at = convert_datetime(safe_get(transaction, 'source', 'expires_at', default=''))
        pmt_src_zip = safe_get(transaction, 'source', 'zip_code', default='')
        
        # Fund information (from nested fund object)
        wegive_fund_id = safe_get(transaction, 'fund', 'id')
        fund_code = safe_get(transaction, 'fund', 'code', default='')
        fund_name = safe_get(transaction, 'fund', 'name', default='')
        fund_salesforce_id = safe_get(transaction, 'fund', 'salesforce_id', default='')
        
        # Scheduled donation information
        sched_donation_id = transaction.get('scheduled_donation_id')
        sched_donation_iteration = transaction.get('scheduled_donation_iteration', 1)
        
        # Tribute information
        tribute = transaction.get('tribute', 0)
        tribute_name = transaction.get('tribute_name', '')
        
        # View (default to active)
        view = 'active'
        
        # Build the INSERT statement matching bash script format
        sql = f"""INSERT INTO wg_staging_transactions (
                wegive_transaction_id, Name, Date, CreatedAt, Amount, Fee, CoverFees, Status,
                IsTaxDeductible, Description, SourceType, DonorName, DonorID, DonorType,
                PmtSrcId, PmtSrcType, PmtSrcName, PmtSrcCreatedAt, PmtSrcEmail, PmtSrcLastFour,
                PmtSrcIssuer, PmtSrcExp, PmtSrcExpAt, PmtSrcZip, WeGiveFundId, FundCode,
                FundName, FundSalesforceID, SchedDonationId, SchedDonationIteration,
                Tribute, TributeName, View
            ) VALUES (
                {sql_value(transaction_id)},
                {sql_value(name)},
                {sql_value(date)},
                {sql_value(created_at)},
                {sql_value(amount)},
                {sql_value(fee)},
                {sql_value(cover_fees)},
                {sql_value(status)},
                {sql_value(is_tax_deductible)},
                {sql_value(description)},
                {sql_value(source_type)},
                {sql_value(donor_name)},
                {sql_value(donor_id)},
                {sql_value(donor_type)},
                {sql_value(pmt_src_id)},
                {sql_value(pmt_src_type)},
                {sql_value(pmt_src_name)},
                {sql_value(pmt_src_created_at)},
                {sql_value(pmt_src_email)},
                {sql_value(pmt_src_last_four)},
                {sql_value(pmt_src_issuer)},
                {sql_value(pmt_src_exp)},
                {sql_value(pmt_src_exp_at)},
                {sql_value(pmt_src_zip)},
                {sql_value(wegive_fund_id)},
                {sql_value(fund_code)},
                {sql_value(fund_name)},
                {sql_value(fund_salesforce_id)},
                {sql_value(sched_donation_id)},
                {sql_value(sched_donation_iteration)},
                {sql_value(tribute)},
                {sql_value(tribute_name)},
                {sql_value(view)}
            )
            ON DUPLICATE KEY UPDATE
                Name = VALUES(Name),
                Date = VALUES(Date),
                Amount = VALUES(Amount),
                Fee = VALUES(Fee),
                CoverFees = VALUES(CoverFees),
                Status = VALUES(Status),
                IsTaxDeductible = VALUES(IsTaxDeductible),
                Description = VALUES(Description),
                SourceType = VALUES(SourceType),
                DonorName = VALUES(DonorName),
                DonorType = VALUES(DonorType),
                last_updated = CURRENT_TIMESTAMP;"""
        
        return sql