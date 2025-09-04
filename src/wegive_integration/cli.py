"""
Command-line interface for WeGive Integration tools.

Provides entry points for the main integration scripts that can be installed
as console scripts via setuptools.
"""

import sys
import os
import argparse
from typing import List, Optional

# Import our processor classes
from .processors.transaction_processor import TransactionProcessor
from .processors.scheduled_donation_processor import ScheduledDonationProcessor
from .validators.data_validator import DataValidator


def parse_common_args(parser: argparse.ArgumentParser) -> None:
    """Add common arguments to parser."""
    parser.add_argument('--execute', action='store_true',
                       help='Automatically execute generated SQL statements')
    
    parser.add_argument('-s', '--start-date', type=str,
                       help='Override start date (format: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)')
    
    parser.add_argument('-e', '--end-date', type=str,
                       help='Override end date (format: YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ)')
    
    parser.add_argument('-o', '--log-file', type=str,
                       help='Specify log file path')
    
    parser.add_argument('-v', '--verbose', action='store_true',
                       help='Enable verbose logging')


def sync_transactions_main(argv: Optional[List[str]] = None) -> int:
    """Main entry point for wegive-sync-transactions command."""
    parser = argparse.ArgumentParser(
        prog='wegive-sync-transactions',
        description='WeGive Transactions Integration Script (Python Version)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  wegive-sync-transactions -s 2025-01-01 -e 2025-09-02
  wegive-sync-transactions --execute -o /var/log/wegive.log --start-date 2025-01-01T00:00:00Z --end-date 2025-09-02T23:59:59Z
        """
    )
    
    parse_common_args(parser)
    args = parser.parse_args(argv)
    
    try:
        processor = TransactionProcessor(args)
        return processor.run()
        
    except KeyboardInterrupt:
        print("\nScript interrupted by user")
        return 1
    except Exception as e:
        print(f"Fatal error: {e}")
        return 1


def sync_scheduled_donations_main(argv: Optional[List[str]] = None) -> int:
    """Main entry point for wegive-sync-scheduled-donations command."""
    parser = argparse.ArgumentParser(
        prog='wegive-sync-scheduled-donations',
        description='WeGive Scheduled Donations Integration Script (Python Version)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  wegive-sync-scheduled-donations -s 2025-01-01 -e 2025-09-02
  wegive-sync-scheduled-donations -o /var/log/wegive_donations.log --execute --start-date 2025-01-01T00:00:00Z --end-date 2025-09-02T23:59:59Z
        """
    )
    
    parse_common_args(parser)
    args = parser.parse_args(argv)
    
    try:
        processor = ScheduledDonationProcessor(args)
        return processor.run()
        
    except KeyboardInterrupt:
        print("\nScript interrupted by user")
        return 1
    except Exception as e:
        print(f"Fatal error: {e}")
        return 1


def validate_data_main(argv: Optional[List[str]] = None) -> int:
    """Main entry point for wegive-validate-data command."""
    parser = argparse.ArgumentParser(
        prog='wegive-validate-data',
        description='WeGive Data Integrity Validation Tool',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  wegive-validate-data --type transactions
  wegive-validate-data --type scheduled-donations
  wegive-validate-data  # validates both types
        """
    )
    
    parser.add_argument('--type', choices=['transactions', 'scheduled-donations', 'both'],
                       default='both',
                       help='Data type to validate (default: both)')
    
    parser.add_argument('--transactions-start-date', type=str,
                       help='Start date for transactions validation (default: 2025-01-01)')
    
    parser.add_argument('--transactions-end-date', type=str, 
                       help='End date for transactions validation (default: 2025-01-31)')
    
    parser.add_argument('--scheduled-donations-start-date', type=str,
                       help='Start date for scheduled donations validation (default: 2025-08-01)')
    
    parser.add_argument('--scheduled-donations-end-date', type=str,
                       help='End date for scheduled donations validation (default: 2025-08-31)')
    
    parser.add_argument('-o', '--log-file', type=str,
                       help='Specify log file path')
    
    parser.add_argument('-v', '--verbose', action='store_true',
                       help='Enable verbose logging')
    
    args = parser.parse_args(argv)
    
    try:
        validator = DataValidator(args)
        return validator.run()
        
    except KeyboardInterrupt:
        print("\nValidation interrupted by user")
        return 1
    except Exception as e:
        print(f"Fatal error: {e}")
        return 1


if __name__ == '__main__':
    # This allows running the module directly for testing
    import sys
    
    if len(sys.argv) > 1:
        command = sys.argv[1]
        if command == 'transactions':
            sys.exit(sync_transactions_main(sys.argv[2:]))
        elif command == 'scheduled-donations':
            sys.exit(sync_scheduled_donations_main(sys.argv[2:]))
        elif command == 'validate':
            sys.exit(validate_data_main(sys.argv[2:]))
        else:
            print("Usage: python -m wegive_integration.cli {transactions|scheduled-donations|validate}")
            sys.exit(1)
    else:
        print("Available commands:")
        print("  transactions         - Sync transactions")
        print("  scheduled-donations  - Sync scheduled donations")
        print("  validate            - Validate data integrity")
        sys.exit(1)