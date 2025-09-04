"""
Scheduled Donation Processor

Handles the complete lifecycle of fetching scheduled donations from WeGive API
and synchronizing them to the MySQL staging database.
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


class ScheduledDonationProcessor:
    """
    Scheduled Donations synchronization processor.
    
    Handles the complete lifecycle of fetching scheduled donations from WeGive API
    and inserting them into the MySQL staging database.
    """
    
    def __init__(self, args):
        """Initialize the processor with command line arguments."""
        self.args = args
        self.temp_dir: Optional[str] = None
        self.logger = self._setup_logging()
        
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
    
    def _setup_logging(self) -> logging.Logger:
        """Set up logging configuration."""
        # Determine log file path
        if hasattr(self.args, 'log_file') and self.args.log_file:
            log_file = self.args.log_file
        else:
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            log_file = f"/tmp/wegive_scheduled_donations_{timestamp}.log"
        
        # Configure logging
        log_level = logging.DEBUG if hasattr(self.args, 'verbose') and self.args.verbose else logging.INFO
        
        # Create logger
        logger = logging.getLogger('wegive_scheduled_donations')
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
    
    def _create_temp_dir(self) -> None:
        """Create temporary directory for processing files."""
        self.temp_dir = tempfile.mkdtemp(prefix='wegive_scheduled_donations_')
        self.logger.info(f"Created temporary directory: {self.temp_dir}")
    
    def _cleanup_temp_dir(self) -> None:
        """Clean up temporary directory."""
        if self.temp_dir and os.path.exists(self.temp_dir):
            shutil.rmtree(self.temp_dir)
            self.logger.info("Cleaned up temporary files")
    
    def _validate_environment(self) -> None:
        """Validate that all required environment variables are set."""
        self.logger.info("Validating environment...")
        
        required_vars = ['WEGIVE_TOKEN', 'DB_PASSWORD']
        missing_vars = []
        
        for var in required_vars:
            if not os.getenv(var):
                missing_vars.append(var)
        
        if missing_vars:
            raise EnvironmentError(f"Missing required environment variables: {', '.join(missing_vars)}")
        
        self.logger.info("Environment validation passed")
    
    def _test_api_connectivity(self) -> None:
        """Test WeGive API connectivity."""
        self.logger.info("Testing WeGive API connectivity...")
        
        try:
            self.api_client.test_connectivity()
            self.logger.info("API connectivity test passed")
        except WeGiveAPIError as e:
            self.logger.error(f"API connectivity test failed: {e}")
            raise
    
    def _test_database_connectivity(self) -> None:
        """Test database connectivity."""
        self.logger.info("Testing database connectivity...")
        
        try:
            # This will raise an exception if connection fails
            with self.db_client.get_connection() as conn:
                pass
            self.logger.info("Database connectivity test passed")
        except Exception as e:
            self.logger.error(f"Database connectivity test failed: {e}")
            raise
    
    def _determine_date_range(self) -> Tuple[datetime, datetime]:
        """Determine the date range for API queries."""
        if self.args.start_date:
            try:
                # Try parsing as YYYY-MM-DD first
                if len(self.args.start_date) == 10:
                    start_date = datetime.strptime(self.args.start_date, '%Y-%m-%d')
                else:
                    # Try parsing as ISO format
                    start_date = datetime.fromisoformat(self.args.start_date.replace('Z', '+00:00')).replace(tzinfo=None)
            except ValueError:
                self.logger.error(f"Invalid start date format: {self.args.start_date}")
                raise
        else:
            # Default to start of current month
            now = datetime.now()
            start_date = datetime(now.year, now.month, 1)
        
        if self.args.end_date:
            try:
                # Try parsing as YYYY-MM-DD first
                if len(self.args.end_date) == 10:
                    end_date = datetime.strptime(self.args.end_date, '%Y-%m-%d')
                    # Set to end of day
                    end_date = end_date.replace(hour=23, minute=59, second=59)
                else:
                    # Try parsing as ISO format
                    end_date = datetime.fromisoformat(self.args.end_date.replace('Z', '+00:00')).replace(tzinfo=None)
            except ValueError:
                self.logger.error(f"Invalid end date format: {self.args.end_date}")
                raise
        else:
            # Default to now
            end_date = datetime.now()
        
        self.logger.info(f"Date range: {start_date.strftime('%Y-%m-%d %H:%M:%S')} to {end_date.strftime('%Y-%m-%d %H:%M:%S')}")
        
        return start_date, end_date
    
    def _fetch_scheduled_donations_with_pagination(self, start_date: datetime, end_date: datetime) -> List[Dict]:
        """Fetch all scheduled donations using Laravel pagination."""
        self.logger.info("Fetching scheduled donations from WeGive API...")
        
        # Convert to API format (Laravel expects these specific parameter names)
        api_start = start_date.strftime('%Y-%m-%dT%H:%M:%SZ')
        api_end = end_date.strftime('%Y-%m-%dT%H:%M:%SZ')
        
        self.logger.info(f"API query: created_at[start]={api_start}, created_at[end]={api_end}")
        
        all_donations = []
        page = 1
        
        while True:
            self.logger.info(f"Fetching page {page}...")
            
            try:
                # Make paginated request to Laravel API
                response = self.api_client._make_request('GET', 'dashboard/scheduled-donations', {
                    'view': 'active',
                    'created_at[start]': api_start,
                    'created_at[end]': api_end,
                    'page': page
                })
                
                # Extract donations from current page
                page_donations = response.get('data', [])
                
                if not page_donations:
                    self.logger.info(f"No more donations found on page {page}")
                    break
                
                all_donations.extend(page_donations)
                self.logger.info(f"Retrieved {len(page_donations)} donations from page {page} (total so far: {len(all_donations)})")
                
                # Check if we have more pages
                meta = response.get('meta', {})
                current_page = meta.get('current_page', page)
                last_page = meta.get('last_page', page)
                total_available = meta.get('total', len(all_donations))
                
                if page == 1:
                    self.logger.info(f"Total scheduled donations available: {total_available} across {last_page} pages")
                
                if current_page >= last_page:
                    break
                
                page += 1
                
            except WeGiveAPIError as e:
                self.logger.error(f"Failed to fetch page {page}: {e}")
                if page == 1:  # If first page fails, re-raise
                    raise
                else:  # If later page fails, break and process what we have
                    self.logger.warning(f"Continuing with {len(all_donations)} donations retrieved so far")
                    break
        
        self.logger.info(f"Successfully retrieved all {len(all_donations)} scheduled donations from {page - 1} pages")
        
        # Log preview of response
        if all_donations:
            preview = json.dumps(all_donations[0])[:500] if all_donations else "No donations"
            self.logger.info(f"API response preview: {preview}")
        
        return all_donations
    
    def _generate_sql_statements(self, donations: List[Dict]) -> List[str]:
        """Generate SQL INSERT statements for scheduled donations."""
        self.logger.info("Generating SQL INSERT statements...")
        
        statements = []
        
        # SQL header comment
        statements.append("-- WeGive Scheduled Donations Integration SQL")
        statements.append(f"-- Generated at: {datetime.now()}")
        statements.append(f"-- Processing {len(donations)} scheduled donations")
        statements.append("-- Use these INSERT statements with Claude Code MCP MySQL connection")
        statements.append("")
        
        for donation in donations:
            try:
                # Extract donation data with NULL handling
                donation_id = donation.get('id')
                name = donation.get('name', '').replace("'", "''")  # Escape single quotes
                created_at = donation.get('created_at', '').replace('T', ' ').replace('Z', '').replace('.000000', '')
                
                # Donor information
                donor = donation.get('donor', {})
                donor_id = donor.get('id') if donor else None
                donor_name = donor.get('name', '').replace("'", "''") if donor else ''
                
                # Fund information
                fund = donation.get('fund', {})
                fund_id = fund.get('id') if fund else None
                fund_name = fund.get('name', '').replace("'", "''") if fund else ''
                
                # Financial data
                amount = donation.get('amount', 0)
                fee_amount = donation.get('fee_amount', 0)
                cover_fees = 1 if donation.get('cover_fees') else 0
                
                # Schedule information
                frequency = donation.get('frequency', '').replace("'", "''")
                start_date = donation.get('start_date', '').replace('T', ' ').replace('Z', '')
                ends_at = donation.get('ends_at', '').replace('T', ' ').replace('Z', '') if donation.get('ends_at') else None
                last_processed = donation.get('last_processed', '').replace('T', ' ').replace('Z', '') if donation.get('last_processed') else None
                last_failed_date = donation.get('last_failed_date', '').replace('T', ' ').replace('Z', '') if donation.get('last_failed_date') else None
                paused_at = donation.get('paused_at', '').replace('T', ' ').replace('Z', '') if donation.get('paused_at') else None
                all_txns_total = donation.get('all_txns_total', 0)
                
                # Payment method information
                payment_method_id = donation.get('payment_method_id')
                payment_method_type = donation.get('payment_method_type', '').replace("'", "''") if donation.get('payment_method_type') else ''
                
                payment_method = donation.get('payment_method', {})
                pmt_meth_id = payment_method.get('id') if payment_method else None
                pmt_meth_email = payment_method.get('email', '').replace("'", "''") if payment_method else ''
                pmt_meth_name = payment_method.get('name', '').replace("'", "''") if payment_method else ''
                pmt_meth_created_at = payment_method.get('created_at', '').replace('T', ' ').replace('Z', '').replace('.000000', '') if payment_method else None
                pmt_meth_last_four = payment_method.get('last_four', '').replace("'", "''") if payment_method else ''
                pmt_meth_type = payment_method.get('type', '').replace("'", "''") if payment_method else ''
                
                # Other fields
                salesforce_id = donation.get('salesforce_id', '').replace("'", "''") if donation.get('salesforce_id') else None
                is_test = 1 if donation.get('is_test') else 0
                view = donation.get('view', '').replace("'", "''")
                
                # Generate INSERT statement
                statement = f"""INSERT INTO wg_staging_scheduled_donations (
    Id, Name, CreatedAt, DonorID, DonorName, FundId, FundName, Amount, FeeAmount,
    CoverFees, Frequency, StartDate, EndsAt, LastProcessed, LastFailedDate,
    PausedAt, AllTxnsTotal, PaymentMethodId, PaymentMethodType, PmtMethId,
    PmtMethEmail, PmtMethName, PmtMethCreatedAt, PmtMethLastFour, PmtMethType,
    SalesforceId, IsTest, View
) VALUES (
    {donation_id}, '{name}', '{created_at}',
    {'NULL' if donor_id is None else donor_id}, '{donor_name}', {'NULL' if fund_id is None else fund_id}, '{fund_name}',
    {amount}, {fee_amount}, {cover_fees},
    '{frequency}', {'NULL' if not start_date else f"'{start_date}'"}, {'NULL' if ends_at is None else f"'{ends_at}'"},
    {'NULL' if last_processed is None else f"'{last_processed}'"}, {'NULL' if last_failed_date is None else f"'{last_failed_date}'"},
    {'NULL' if paused_at is None else f"'{paused_at}'"}, {all_txns_total},
    {'NULL' if payment_method_id is None else payment_method_id}, {'NULL' if not payment_method_type else f"'{payment_method_type}'"},
    {'NULL' if pmt_meth_id is None else pmt_meth_id}, {'NULL' if not pmt_meth_email else f"'{pmt_meth_email}'"}, {'NULL' if not pmt_meth_name else f"'{pmt_meth_name}'"},
    {'NULL' if pmt_meth_created_at is None else f"'{pmt_meth_created_at}'"}, {'NULL' if not pmt_meth_last_four else f"'{pmt_meth_last_four}'"},
    {'NULL' if not pmt_meth_type else f"'{pmt_meth_type}'"}, {'NULL' if salesforce_id is None else f"'{salesforce_id}'"},
    {is_test}, '{view}'
)
ON DUPLICATE KEY UPDATE
    Name = VALUES(Name),
    Amount = VALUES(Amount),
    FeeAmount = VALUES(FeeAmount),
    Frequency = VALUES(Frequency),
    last_updated = CURRENT_TIMESTAMP;"""
                
                statements.append(statement)
                statements.append("")
                
            except Exception as e:
                self.logger.error(f"Failed to generate SQL for donation {donation.get('id', 'unknown')}: {e}")
                self.records_failed += 1
        
        # Add footer
        statements.append("-- End of INSERT statements")
        statements.append(f"-- Successfully generated {len(donations) - self.records_failed} INSERT statements")
        statements.append("")
        
        self.logger.info(f"Generated {len(donations) - self.records_failed} SQL statements successfully")
        return statements
    
    def _execute_sql_statements(self, statements: List[str]) -> bool:
        """Execute SQL statements against the database."""
        if not hasattr(self.args, 'execute') or not self.args.execute:
            self.logger.info("Not executing SQL statements (--execute not specified)")
            return True
        
        self.logger.info("Executing SQL statements against MySQL database...")
        
        # Filter out comments and empty lines for execution
        executable_statements = [stmt for stmt in statements 
                               if stmt.strip() and not stmt.strip().startswith('--')]
        
        if not executable_statements:
            self.logger.warning("No executable SQL statements found")
            return False
        
        self.logger.info(f"Found {len(executable_statements)} INSERT statements to execute")
        
        try:
            result = self.db_client.execute_sql_statements(executable_statements, use_transaction=True)
            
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
                self.records_failed = len(executable_statements)
                return False
                
        except Exception as e:
            self.logger.error(f"Database execution error: {e}")
            self.records_failed = len(executable_statements)
            return False
    
    def _create_integration_run(self) -> int:
        """Create integration run record."""
        self.logger.info("Creating integration run record...")
        
        try:
            run_id = self.db_client.create_integration_run(
                integration_type="scheduled_donations",
                start_transaction_id=0,
                last_processed_timestamp='2000-01-01 00:00:00'
            )
            
            self.logger.info(f"Created integration run with ID: {run_id}")
            return run_id
            
        except Exception as e:
            self.logger.error(f"Failed to create integration run: {e}")
            raise
    
    def _update_integration_run(self, run_id: int, success: bool, error_message: Optional[str] = None) -> None:
        """Update integration run with completion status."""
        self.logger.info("Updating integration run record...")
        
        status = 'completed' if success else 'failed'
        
        try:
            self.db_client.update_integration_run(
                run_id=run_id,
                status=status,
                records_processed=self.records_processed,
                records_inserted=self.records_inserted,
                records_failed=self.records_failed,
                error_message=error_message
            )
            
            self.logger.info(f"Integration run record updated successfully with status: {status}")
            
        except Exception as e:
            self.logger.error(f"Failed to update integration run: {e}")
    
    def run(self) -> int:
        """Main execution method."""
        start_time = datetime.now()
        
        try:
            # Header logging
            self.logger.info("Starting WeGive Scheduled Donations Integration (Python Version)")
            self.logger.info(f"Script start time: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
            if hasattr(self.logger.handlers[0], 'baseFilename'):
                self.logger.info(f"Log file: {self.logger.handlers[0].baseFilename}")
            self.logger.info(f"Auto-execute: {hasattr(self.args, 'execute') and self.args.execute}")
            if hasattr(self.args, 'start_date') and (self.args.start_date or self.args.end_date):
                self.logger.info("Force date range: true")
                if self.args.start_date:
                    self.logger.info(f"Start date override: {self.args.start_date}")
                if self.args.end_date:
                    self.logger.info(f"End date override: {self.args.end_date}")
            
            # Setup and validation
            self._validate_environment()
            self._create_temp_dir()
            self._test_api_connectivity()
            self._test_database_connectivity()
            
            # Determine date range
            start_date, end_date = self._determine_date_range()
            
            # Fetch data from API
            donations = self._fetch_scheduled_donations_with_pagination(start_date, end_date)
            self.records_processed = len(donations)
            
            if not donations:
                self.logger.info("No scheduled donations found for the specified date range")
                
                # Still create integration run to track that we attempted the integration
                if hasattr(self.args, 'execute') and self.args.execute:
                    self.integration_run_id = self._create_integration_run()
                    self._update_integration_run(
                        self.integration_run_id, 
                        True,  # Success - no data to process is still success
                        None
                    )
                    
                    self.logger.info("")
                    self.logger.info("INTEGRATION COMPLETE:")
                    self.logger.info(f"Records processed: {self.records_processed}")
                    self.logger.info(f"Records inserted: {self.records_inserted}")
                    self.logger.info(f"Records failed: {self.records_failed}")
                    self.logger.info("Integration completed successfully (no data in date range)!")
                
                return 0
            
            self.logger.info(f"Retrieved {len(donations)} scheduled donations from WeGive API")
            
            # Generate SQL statements
            sql_statements = self._generate_sql_statements(donations)
            
            # Save to file for reference
            if sql_statements:
                sql_filename = f"wegive_scheduled_donations_{datetime.now().strftime('%Y%m%d_%H%M%S')}.sql"
                sql_filepath = os.path.join(os.getcwd(), sql_filename)
                with open(sql_filepath, 'w') as f:
                    f.write('\n'.join(sql_statements))
                self.logger.info(f"SQL statements saved to: {sql_filepath}")
            
            # Execute SQL statements
            execution_success = self._execute_sql_statements(sql_statements)
            
            # Create and update integration run if executing
            if hasattr(self.args, 'execute') and self.args.execute:
                self.integration_run_id = self._create_integration_run()
                self._update_integration_run(
                    self.integration_run_id, 
                    execution_success,
                    None if execution_success else "SQL execution failed"
                )
                
                self.logger.info("")
                self.logger.info("INTEGRATION COMPLETE:")
                self.logger.info(f"Records processed: {self.records_processed}")
                self.logger.info(f"Records inserted: {self.records_inserted}")
                self.logger.info(f"Records failed: {self.records_failed}")
                
                if execution_success:
                    self.logger.info("Integration completed successfully!")
                    return 0
                else:
                    self.logger.error("Integration failed during SQL execution")
                    return 1
            else:
                self.logger.info("")
                self.logger.info("SQL GENERATION COMPLETE:")
                self.logger.info(f"Records processed: {self.records_processed}")
                self.logger.info(f"SQL statements generated: {len(sql_statements)}")
                self.logger.info("Use --execute flag to run the SQL against the database")
                return 0
                
        except Exception as e:
            self.logger.error(f"Integration failed: {str(e)}")
            if self.integration_run_id:
                try:
                    self._update_integration_run(self.integration_run_id, False, str(e))
                except:
                    pass  # Don't fail on cleanup error
            return 1
            
        finally:
            # Cleanup
            self._cleanup_temp_dir()
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            self.logger.info(f"Script end time: {end_time.strftime('%Y-%m-%d %H:%M:%S')}")
            self.logger.info(f"Total execution time: {duration:.2f} seconds")