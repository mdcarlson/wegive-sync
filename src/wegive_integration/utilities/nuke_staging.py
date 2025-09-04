#!/usr/bin/env python3
"""
Database Staging Reset Utility

This script truncates all staging tables and resets their auto-increment values to 100000.
Provides the same functionality as nuke_staging.sh but uses the Python database client.

Tables handled:
- wg_integration_runs
- wg_staging_transactions  
- wg_staging_scheduled_donations

Usage:
    python -m wegive_integration.utilities.nuke_staging
    
Environment variables required:
    All database configuration (same as integration scripts)
"""

import sys
import logging
from typing import Dict, List
from ..clients.database import DatabaseClient
from ..config import ConfigurationManager

# ANSI color codes
RED = '\033[0;31m'
GREEN = '\033[0;32m'
YELLOW = '\033[1;33m'
NC = '\033[0m'  # No Color

# Tables to reset
TABLES = [
    "wg_integration_runs",
    "wg_staging_transactions", 
    "wg_staging_scheduled_donations"
]

def colored_print(color: str, message: str):
    """Print colored message to stdout"""
    print(f"{color}{message}{NC}")

def get_table_counts(db_client: DatabaseClient) -> Dict[str, int]:
    """Get row counts for all staging tables"""
    counts = {}
    
    for table in TABLES:
        try:
            with db_client.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(f"SELECT COUNT(*) FROM {table}")
                count = cursor.fetchone()[0]
                counts[table] = count
        except Exception as e:
            colored_print(RED, f"Error getting count for {table}: {e}")
            sys.exit(1)
            
    return counts

def verify_tables_exist(db_client: DatabaseClient) -> bool:
    """Verify all target tables exist in the database"""
    colored_print(YELLOW, "Verifying tables exist...")
    
    for table in TABLES:
        try:
            with db_client.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(f"DESCRIBE {table}")
                result = cursor.fetchall()
                print(f"  {table}: {GREEN}EXISTS{NC} ({len(result)} columns)")
        except Exception as e:
            colored_print(RED, f"  {table}: NOT FOUND")
            colored_print(RED, f"Table '{table}' does not exist: {e}")
            return False
            
    return True

def truncate_and_reset_tables(db_client: DatabaseClient) -> bool:
    """Truncate tables and reset auto-increment values"""
    colored_print(YELLOW, "\nTruncating tables and resetting auto-increment values...")
    
    success = True
    for table in TABLES:
        print(f"  Processing {table}... ", end="", flush=True)
        
        try:
            with db_client.get_connection() as conn:
                cursor = conn.cursor()
                
                # Truncate table
                cursor.execute(f"TRUNCATE TABLE {table}")
                
                # Reset auto-increment to 100000
                cursor.execute(f"ALTER TABLE {table} AUTO_INCREMENT = 100000")
                
                conn.commit()
                colored_print(GREEN, "✓ TRUNCATED & RESET")
                
        except Exception as e:
            colored_print(RED, "✗ FAILED")
            colored_print(RED, f"Failed to process {table}: {e}")
            success = False
            
    return success

def main():
    """Main execution function"""
    
    # Setup logging
    logging.basicConfig(level=logging.WARNING)  # Suppress info logs
    
    colored_print(YELLOW, "Database Staging Reset Tool (Python)")
    print("=" * 50)
    
    try:
        # Initialize database client
        config_manager = ConfigurationManager()
        db_config = config_manager.get_database_config()
        
        print(f"Host: {db_config['host']}")
        print(f"Database: {db_config['database']}")
        print(f"Target tables: {', '.join(TABLES)}")
        print()
        
        db_client = DatabaseClient()
        
        # Test database connection
        print("Testing database connection... ", end="", flush=True)
        with db_client.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            cursor.fetchone()
        colored_print(GREEN, "SUCCESS")
        
        # Verify tables exist
        if not verify_tables_exist(db_client):
            sys.exit(1)
            
        # Get current table state
        colored_print(YELLOW, "\nChecking current table state...")
        table_counts = get_table_counts(db_client)
        total_rows = sum(table_counts.values())
        
        for table, count in table_counts.items():
            print(f"  {table}: {YELLOW}{count} rows{NC}")
            
        print(f"\nTotal rows across all tables: {YELLOW}{total_rows}{NC}")
        
        # Confirmation prompt
        if total_rows > 0:
            print()
            colored_print(YELLOW, "WARNING: This will permanently delete all data from the following tables:")
            for table, count in table_counts.items():
                print(f"  • {table}: {count} rows")
            colored_print(YELLOW, "This action cannot be undone and will reset auto-increment values to 100000.")
            print()
            
            confirmation = input("Are you sure you want to proceed? (type 'yes' to confirm): ")
            
            if confirmation.lower() != 'yes':
                colored_print(YELLOW, "Operation cancelled.")
                sys.exit(0)
        else:
            colored_print(GREEN, "All tables are already empty.")
            # Still reset auto-increment even if empty
            
        # Perform truncation and reset
        if truncate_and_reset_tables(db_client):
            # Verify final state
            print("\nVerifying final state...")
            final_counts = get_table_counts(db_client)
            for table, count in final_counts.items():
                print(f"  {table}: {GREEN}{count} rows{NC}")
                
            print()
            colored_print(GREEN, "🚀 Database staging reset completed successfully!")
            colored_print(GREEN, "All tables truncated and auto-increment values reset to 100000.")
        else:
            colored_print(RED, "Some operations failed. Please check the output above.")
            sys.exit(1)
            
    except KeyboardInterrupt:
        colored_print(YELLOW, "\nOperation cancelled by user.")
        sys.exit(0)
    except Exception as e:
        colored_print(RED, f"Fatal error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()