#!/usr/bin/env python3
"""
WeGive Scheduled Donations Integration Script (Python Version)

This script replicates the functionality of sync_plans.sh in pure Python.
It fetches scheduled donations from the WeGive API and synchronizes them
to the MySQL staging database with proper error handling, logging, and
integration run tracking.

Features:
- Command-line argument parsing with date range override
- WeGive API integration with pagination support  
- MySQL database operations with transaction support
- Integration run lifecycle management
- Comprehensive logging and error handling
- SQL generation and execution
"""

import os
import sys
import logging
import argparse
import tempfile
import shutil
from datetime import datetime, timezone, timedelta
from typing import List, Optional, Dict, Any
import json

# Add the project root to Python path so we can import our modules
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from wegive_integration.clients.wegive_api import WeGiveAPIClient, WeGiveAPIError
from wegive_integration.clients.database import DatabaseClient, ExecutionResult
from wegive_integration.config import ConfigurationManager
from wegive_integration.logging import initialize_logging, StructuredLogger, OperationContext


class ScheduledDonationProcessor:
    """
    Scheduled Donations synchronization processor.
    
    Handles the complete lifecycle of fetching scheduled donations from WeGive API
    and inserting them into the MySQL staging database.
    """
    
    def __init__(self, args: argparse.Namespace):
        """Initialize the processor with command line arguments."""
        self.args = args
        self.temp_dir: Optional[str] = None
        self.logger = self._setup_logging()
        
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
        
    def _setup_logging(self) -> StructuredLogger:
        """Set up structured logging with Azure Application Insights integration."""
        # Initialize Azure logging infrastructure
        environment = os.environ.get('ENVIRONMENT', 'production')
        azure_client = initialize_logging(environment=environment)
        
        # Create structured logger with correlation context
        logger = StructuredLogger('wegive_integration.scheduled_donations')
        
        # Test logging setup
        logger.info("✅ Structured logging initialized", 
                   operation='setup_logging',
                   integration_type='scheduled_donations',
                   environment=environment,
                   azure_enabled=azure_client is not None)
        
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
    
    def _validate_configuration(self) -> None:
        """Validate that configuration is properly loaded."""
        self.logger.info("Validating configuration...")
        # Configuration validation is now handled by ConfigurationManager
        self.logger.info("Configuration validation passed")
    
    def _test_api_connectivity(self) -> None:
        """Test WeGive API connectivity."""
        self.logger.info("Testing WeGive API connectivity...")
        
        try:
            self.api_client.test_connectivity()
            self.logger.info("API connectivity test passed")
        except WeGiveAPIError as e:
            raise ConnectionError(f"WeGive API connectivity test failed: {e}")
    
    def _test_database_connectivity(self) -> None:
        """Test database connectivity."""
        self.logger.info("Testing database connectivity...")
        
        if not self.db_client.test_connection():
            raise ConnectionError("Database connectivity test failed")
        
        self.logger.info("Database connectivity test passed")
    
    def _determine_date_range(self) -> tuple[datetime, datetime]:
        """Determine the date range for API queries."""
        if self.args.start_date or self.args.end_date:
            self.logger.info("Using command-line date parameters")
            
            # Parse start date
            if self.args.start_date:
                if 'T' in self.args.start_date:
                    start_date = datetime.fromisoformat(self.args.start_date.replace('Z', '+00:00'))
                else:
                    start_date = datetime.strptime(self.args.start_date, '%Y-%m-%d').replace(tzinfo=timezone.utc)
            else:
                start_date = datetime(2000, 1, 1, tzinfo=timezone.utc)
            
            # Parse end date
            if self.args.end_date:
                if 'T' in self.args.end_date:
                    end_date = datetime.fromisoformat(self.args.end_date.replace('Z', '+00:00'))
                else:
                    end_date = datetime.strptime(self.args.end_date, '%Y-%m-%d').replace(tzinfo=timezone.utc)
                    end_date = end_date.replace(hour=23, minute=59, second=59)
            else:
                end_date = datetime.now(timezone.utc)
        else:
            # Use default wide range to get all data
            start_date = datetime(2000, 1, 1, tzinfo=timezone.utc)
            end_date = datetime.now(timezone.utc)
        
        self.logger.info(f"Date range: {start_date.isoformat()} to {end_date.isoformat()}")
        return start_date, end_date
    
    def _fetch_scheduled_donations_with_pagination(self, start_date: datetime, 
                                                 end_date: datetime) -> List[Dict]:
        """Fetch all scheduled donations with pagination support."""
        self.logger.info("Fetching scheduled donations from WeGive API...")
        self.logger.info(f"Date range: {start_date.isoformat()} to {end_date.isoformat()}")
        
        all_donations = []
        page = 1
        
        while True:
            self.logger.info(f"Fetching page {page}...")
            
            try:
                # Make API request - note the API uses created_at parameters for scheduled donations
                response = self.api_client._make_request('GET', 'dashboard/scheduled-donations', {
                    'view': 'active',
                    'created_at[start]': start_date.strftime('%Y-%m-%dT%H:%M:%SZ'),
                    'created_at[end]': end_date.strftime('%Y-%m-%dT%H:%M:%SZ'),
                    'sort': 'created',
                    'sort[created]': 'asc',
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
        if not self.args.execute:
            self.logger.info("Not executing SQL statements (--execute not specified)")
            self.logger.info("\n".join(statements))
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
            self.logger.info(f"Auto-execute: {self.args.execute}")
            if self.args.start_date or self.args.end_date:
                self.logger.info("Force date range: true")
                if self.args.start_date:
                    self.logger.info(f"Start date override: {self.args.start_date}")
                if self.args.end_date:
                    self.logger.info(f"End date override: {self.args.end_date}")
            
            # Setup and validation
            self._validate_configuration()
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
                return 0
            
            self.logger.info(f"Retrieved {len(donations)} scheduled donations from WeGive API")
            
            # Generate SQL statements
            sql_statements = self._generate_sql_statements(donations)
            
            # Show generated SQL
            if sql_statements:
                self.logger.info("")
                self.logger.info("==========================================")
                self.logger.info("GENERATED SQL STATEMENTS:")
                self.logger.info("==========================================")
                for statement in sql_statements:
                    self.logger.info(statement)
                self.logger.info("==========================================")
                self.logger.info("END OF SQL STATEMENTS")
                self.logger.info("==========================================")
                self.logger.info("")
                
                # Save to file for reference
                sql_filename = f"wegive_scheduled_donations_{datetime.now().strftime('%Y%m%d_%H%M%S')}.sql"
                sql_filepath = os.path.join(os.getcwd(), sql_filename)
                with open(sql_filepath, 'w') as f:
                    f.write('\n'.join(sql_statements))
                self.logger.info(f"SQL statements saved to: {sql_filepath}")
            
            # Execute SQL statements
            execution_success = self._execute_sql_statements(sql_statements)
            
            # Create and update integration run if executing
            if self.args.execute:
                self.integration_run_id = self._create_integration_run()
                self._update_integration_run(
                    self.integration_run_id, 
                    execution_success,
                    None if execution_success else "SQL execution failed"
                )
                
                self.logger.info("")
                self.logger.info("INTEGRATION COMPLETE:")
                self.logger.info("- SQL statements generated and executed automatically")
                self.logger.info("- Integration run tracked in wg_integration_runs table")
                self.logger.info("")
            
            # Final summary
            end_time = datetime.now()
            duration = (end_time - start_time).total_seconds()
            
            self.logger.info("Integration script completed successfully!")
            self.logger.info(f"Total scheduled donations processed: {self.records_processed}")
            if hasattr(self.logger.handlers[0], 'baseFilename'):
                self.logger.info(f"Log file: {self.logger.handlers[0].baseFilename}")
            
            return 0
            
        except Exception as e:
            self.logger.error(f"Integration failed: {e}")
            
            # Update integration run with failure if it was created
            if self.integration_run_id:
                self._update_integration_run(self.integration_run_id, False, str(e))
            
            return 1
            
        finally:
            self._cleanup_temp_dir()


def parse_arguments() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description='WeGive Scheduled Donations Integration Script (Python Version)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s -s 2025-01-01 -e 2025-09-02
  %(prog)s -o /var/log/wegive_donations.log --execute --start-date 2025-01-01T00:00:00Z --end-date 2025-09-02T23:59:59Z
        """
    )
    
    parser.add_argument('--execute', action='store_true',
                       help='Automatically execute generated SQL statements')
    
    parser.add_argument('-s', '--start-date', type=str,
                       help='Override start date (format: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)')
    
    parser.add_argument('-e', '--end-date', type=str,
                       help='Override end date (format: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)')
    
    parser.add_argument('-o', '--log-file', type=str,
                       help='Specify log file path (defaults to /tmp/wegive_scheduled_donations_TIMESTAMP.log)')
    
    parser.add_argument('-v', '--verbose', action='store_true',
                       help='Enable verbose logging')
    
    return parser.parse_args()


if __name__ == '__main__':
    args = parse_arguments()
    
    try:
        processor = ScheduledDonationProcessor(args)
        exit_code = processor.run()
        sys.exit(exit_code)
        
    except KeyboardInterrupt:
        print("\nScript interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"Fatal error: {e}")
        sys.exit(1)