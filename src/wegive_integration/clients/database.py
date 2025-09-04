"""
WeGive Database Client

A unified database client that replicates all MySQL operations from the bash scripts.
Provides integration run tracking, transaction management, and SQL execution
with proper error handling and connection pooling.
"""

import os
import logging
import time
import mysql.connector
from mysql.connector import pooling, Error
from typing import List, Optional, Dict, Any, Union, Tuple
from contextlib import contextmanager
from datetime import datetime, timezone
from dataclasses import dataclass
from ..config import ConfigurationManager


@dataclass
class ExecutionResult:
    """Result of SQL execution operation"""
    success: bool
    affected_rows: int
    last_insert_id: Optional[int] = None
    error_message: Optional[str] = None
    execution_time: Optional[float] = None


@dataclass
class IntegrationRun:
    """Integration run record"""
    run_id: int
    integration_type: str
    run_status: str
    start_timestamp: datetime
    end_timestamp: Optional[datetime] = None
    last_processed_timestamp: Optional[datetime] = None
    last_processed_transaction_id: Optional[int] = None
    records_processed: int = 0
    records_inserted: int = 0
    records_failed: int = 0
    error_message: Optional[str] = None
    completed_at: Optional[datetime] = None
    duration_seconds: Optional[int] = None
    api_calls_made: int = 0


class DatabaseClient:
    """
    WeGive Database Client
    
    Handles all MySQL operations with:
    - SSL connections to Azure MySQL
    - Connection pooling for performance
    - Integration run lifecycle management
    - Transaction support with rollback
    - Comprehensive error handling and logging
    """
    
    def __init__(self, config: Optional[Dict[str, Any]] = None):
        """
        Initialize database client with configuration
        
        Args:
            config: Database configuration dict. If None, uses ConfigurationManager.
        """
        if config is None:
            config_manager = ConfigurationManager()
            config = config_manager.get_database_config()
        
        self.config = config
        self._validate_config()
        
        # Setup logging
        self.logger = logging.getLogger(__name__)
        
        # Initialize connection pool
        self._connection_pool = None
        self._initialize_connection_pool()
        
    def _load_config_from_env(self) -> Dict[str, Any]:
        """Load database configuration from environment variables"""
        return {
            'host': os.getenv('DB_HOST', 'wv-wegive-mysql.mysql.database.azure.com'),
            'port': int(os.getenv('DB_PORT', '3306')),
            'user': os.getenv('DB_USER', 'mysqlwegive'),
            'password': os.getenv('DB_PASSWORD'),
            'database': os.getenv('DB_NAME', 'worldventure'),
            'ssl_mode': 'REQUIRED',
            'pool_name': 'wegive_pool',
            'pool_size': int(os.getenv('DB_POOL_SIZE', '5')),
            'pool_reset_session': True,
            'autocommit': False,
            'charset': 'utf8mb4',
            'use_unicode': True,
            'connect_timeout': 30,
            'connection_timeout': 30,
        }
    
    def _validate_config(self):
        """Validate required configuration parameters"""
        required_params = ['host', 'user', 'password', 'database']
        missing_params = [param for param in required_params if not self.config.get(param)]
        
        if missing_params:
            raise ValueError(f"Missing required database configuration: {', '.join(missing_params)}")
    
    def _initialize_connection_pool(self):
        """Initialize MySQL connection pool"""
        try:
            # Build pool configuration with safe defaults
            pool_config = {
                'host': self.config['host'],
                'port': self.config['port'],
                'user': self.config['user'],
                'password': self.config['password'],
                'database': self.config['database'],
                'pool_name': self.config.get('pool_name', 'wegive_pool'),
                'pool_size': self.config.get('pool_size', 5),
                'pool_reset_session': self.config.get('pool_reset_session', True),
                'autocommit': self.config.get('autocommit', False),
                'charset': self.config.get('charset', 'utf8mb4'),
                'use_unicode': self.config.get('use_unicode', True),
                'connect_timeout': self.config.get('connect_timeout', 30),
                'connection_timeout': self.config.get('connection_timeout', 30),
            }
            
            # Add SSL configuration for Azure MySQL
            if self.config.get('ssl_mode') == 'REQUIRED':
                pool_config.update({
                    'ssl_disabled': False,
                    'ssl_verify_cert': False,  # Disable cert verification for compatibility
                    'ssl_verify_identity': False,  # For Azure MySQL compatibility
                })
            
            self._connection_pool = pooling.MySQLConnectionPool(**pool_config)
            self.logger.info(f"Initialized connection pool with {self.config['pool_size']} connections")
            
        except Error as e:
            self.logger.error(f"Failed to initialize connection pool: {e}")
            raise
    
    @contextmanager
    def get_connection(self):
        """
        Context manager for database connections
        
        Yields:
            mysql.connector.MySQLConnection: Database connection from pool
        """
        connection = None
        try:
            connection = self._connection_pool.get_connection()
            yield connection
        except Error as e:
            self.logger.error(f"Database connection error: {e}")
            if connection and connection.is_connected():
                connection.rollback()
            raise
        finally:
            if connection and connection.is_connected():
                connection.close()
    
    def test_connection(self) -> bool:
        """
        Test database connectivity
        
        Returns:
            bool: True if connection successful, False otherwise
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT 1")
                result = cursor.fetchone()
                cursor.close()
                self.logger.info("Database connection test successful")
                return result[0] == 1
        except Exception as e:
            self.logger.error(f"Database connection test failed: {e}")
            return False
    
    def execute_sql_file(self, file_path: str, use_transaction: bool = True) -> ExecutionResult:
        """
        Execute SQL statements from a file
        
        Args:
            file_path: Path to SQL file to execute
            use_transaction: Whether to wrap execution in a transaction
            
        Returns:
            ExecutionResult: Result of the execution
        """
        try:
            with open(file_path, 'r') as f:
                content = f.read()
            
            # Split statements by semicolon and filter out empty/comment lines
            statements = []
            for line in content.split('\n'):
                line = line.strip()
                if line and not line.startswith('--') and line != ';':
                    statements.append(line)
            
            # Join multi-line statements back together and split on semicolon
            full_content = ' '.join(statements)
            statements = [stmt.strip() for stmt in full_content.split(';') if stmt.strip()]
            
            return self.execute_sql_statements(statements, use_transaction)
            
        except Exception as e:
            self.logger.error(f"Failed to read/execute SQL file {file_path}: {e}")
            return ExecutionResult(
                success=False,
                affected_rows=0,
                error_message=str(e)
            )
    
    def execute_sql_statements(self, statements: List[str], use_transaction: bool = True) -> ExecutionResult:
        """
        Execute multiple SQL statements with optional transaction support
        
        Args:
            statements: List of SQL statements to execute
            use_transaction: Whether to wrap execution in a transaction
            
        Returns:
            ExecutionResult: Result of the execution
        """
        start_time = time.time()
        total_affected_rows = 0
        last_insert_id = None
        
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                
                if use_transaction:
                    # Set strict mode and disable autocommit
                    cursor.execute("SET sql_mode = 'STRICT_TRANS_TABLES,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION'")
                    cursor.execute("SET autocommit = 0")
                    cursor.execute("START TRANSACTION")
                
                try:
                    for statement in statements:
                        if statement.strip():  # Skip empty statements
                            cursor.execute(statement)
                            total_affected_rows += cursor.rowcount
                            if cursor.lastrowid:
                                last_insert_id = cursor.lastrowid
                    
                    if use_transaction:
                        cursor.execute("COMMIT")
                    else:
                        conn.commit()
                    
                    execution_time = time.time() - start_time
                    cursor.close()
                    
                    self.logger.info(f"Executed {len(statements)} statements, {total_affected_rows} rows affected")
                    
                    return ExecutionResult(
                        success=True,
                        affected_rows=total_affected_rows,
                        last_insert_id=last_insert_id,
                        execution_time=execution_time
                    )
                
                except Exception as e:
                    if use_transaction:
                        cursor.execute("ROLLBACK")
                    conn.rollback()
                    cursor.close()
                    raise e
                
        except Exception as e:
            execution_time = time.time() - start_time
            error_msg = str(e)
            self.logger.error(f"SQL execution failed: {error_msg}")
            
            return ExecutionResult(
                success=False,
                affected_rows=0,
                error_message=error_msg,
                execution_time=execution_time
            )
    
    def execute_single_statement(self, statement: str, params: Optional[Tuple] = None) -> ExecutionResult:
        """
        Execute a single SQL statement
        
        Args:
            statement: SQL statement to execute
            params: Optional parameters for prepared statement
            
        Returns:
            ExecutionResult: Result of the execution
        """
        start_time = time.time()
        
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                
                cursor.execute(statement, params or ())
                affected_rows = cursor.rowcount
                last_insert_id = cursor.lastrowid
                
                conn.commit()
                cursor.close()
                
                execution_time = time.time() - start_time
                
                return ExecutionResult(
                    success=True,
                    affected_rows=affected_rows,
                    last_insert_id=last_insert_id,
                    execution_time=execution_time
                )
                
        except Exception as e:
            execution_time = time.time() - start_time
            error_msg = str(e)
            self.logger.error(f"SQL statement execution failed: {error_msg}")
            
            return ExecutionResult(
                success=False,
                affected_rows=0,
                error_message=error_msg,
                execution_time=execution_time
            )
    
    def fetch_one(self, query: str, params: Optional[Tuple] = None) -> Optional[Tuple]:
        """
        Fetch a single row from query
        
        Args:
            query: SELECT query to execute
            params: Optional parameters for prepared statement
            
        Returns:
            Optional[Tuple]: Query result or None
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(query, params or ())
                result = cursor.fetchone()
                cursor.close()
                return result
        except Exception as e:
            self.logger.error(f"Query execution failed: {e}")
            return None
    
    def fetch_all(self, query: str, params: Optional[Tuple] = None) -> List[Tuple]:
        """
        Fetch all rows from query
        
        Args:
            query: SELECT query to execute
            params: Optional parameters for prepared statement
            
        Returns:
            List[Tuple]: Query results
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(query, params or ())
                results = cursor.fetchall()
                cursor.close()
                return results
        except Exception as e:
            self.logger.error(f"Query execution failed: {e}")
            return []
    
    # Integration Run Management Methods
    
    def create_integration_run(self, integration_type: str, start_transaction_id: int = 0, 
                             last_processed_timestamp: Optional[str] = None) -> int:
        """
        Create new integration run record
        
        Args:
            integration_type: Type of integration (e.g., 'transactions', 'scheduled_donations')
            start_transaction_id: Starting transaction ID for watermark
            last_processed_timestamp: Last processed timestamp for watermark
            
        Returns:
            int: New integration run ID
            
        Raises:
            Exception: If integration run creation fails
        """
        current_timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        statement = """
            INSERT INTO wg_integration_runs (
                integration_type,
                run_status,
                start_timestamp,
                start_transaction_id,
                last_processed_timestamp
            ) VALUES (%s, %s, %s, %s, %s)
        """
        
        params = (
            integration_type,
            'running',
            current_timestamp,
            start_transaction_id,
            last_processed_timestamp or '2000-01-01 00:00:00'
        )
        
        result = self.execute_single_statement(statement, params)
        
        if not result.success:
            raise Exception(f"Failed to create integration run: {result.error_message}")
        
        if not result.last_insert_id:
            raise Exception("No insert ID returned from integration run creation")
        
        self.logger.info(f"Created integration run {result.last_insert_id} for type '{integration_type}'")
        return result.last_insert_id
    
    def update_integration_run(self, run_id: int, status: str, records_processed: int = 0,
                             records_inserted: int = 0, records_failed: int = 0,
                             error_message: Optional[str] = None,
                             end_timestamp: Optional[str] = None,
                             last_processed_timestamp: Optional[str] = None,
                             last_processed_transaction_id: Optional[int] = None,
                             api_calls_made: int = 0) -> bool:
        """
        Update integration run with completion data
        
        Args:
            run_id: Integration run ID to update
            status: New status ('completed', 'failed', 'completed_with_errors')
            records_processed: Number of records processed
            records_inserted: Number of records successfully inserted
            records_failed: Number of records that failed
            error_message: Error message if applicable
            end_timestamp: End timestamp for the integration
            last_processed_timestamp: Last processed timestamp for watermark
            last_processed_transaction_id: Last processed transaction ID
            api_calls_made: Number of API calls made
            
        Returns:
            bool: True if update successful, False otherwise
        """
        current_timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        # Build dynamic UPDATE statement based on provided parameters
        set_clauses = [
            "run_status = %s",
            "completed_at = %s",
            "duration_seconds = TIMESTAMPDIFF(SECOND, start_timestamp, %s)",
            "records_processed = %s",
            "records_inserted = %s", 
            "records_failed = %s",
            "api_calls_made = %s"
        ]
        
        params = [
            status,
            current_timestamp,
            current_timestamp,
            records_processed,
            records_inserted,
            records_failed,
            api_calls_made
        ]
        
        if end_timestamp:
            set_clauses.append("end_timestamp = %s")
            params.append(end_timestamp)
        
        if last_processed_timestamp:
            set_clauses.append("last_processed_timestamp = %s")
            params.append(last_processed_timestamp)
        
        if last_processed_transaction_id is not None:
            set_clauses.append("last_processed_transaction_id = %s")
            params.append(last_processed_transaction_id)
        
        if error_message:
            set_clauses.append("error_message = %s")
            params.append(error_message)
        
        params.append(run_id)  # For WHERE clause
        
        statement = f"""
            UPDATE wg_integration_runs 
            SET {', '.join(set_clauses)}
            WHERE run_id = %s
        """
        
        result = self.execute_single_statement(statement, tuple(params))
        
        if result.success:
            self.logger.info(f"Updated integration run {run_id} with status '{status}'")
            return True
        else:
            self.logger.error(f"Failed to update integration run {run_id}: {result.error_message}")
            return False
    
    def complete_integration_run(self, run_id: int, records_processed: int = 0, 
                               records_inserted: int = 0, records_failed: int = 0) -> bool:
        """
        Complete an integration run with success status.
        
        This is a convenience wrapper around update_integration_run.
        
        Args:
            run_id: Integration run ID to complete
            records_processed: Number of records processed
            records_inserted: Number of records successfully inserted  
            records_failed: Number of records that failed
            
        Returns:
            bool: True if completion successful, False otherwise
        """
        return self.update_integration_run(
            run_id=run_id,
            status='completed',
            records_processed=records_processed,
            records_inserted=records_inserted,
            records_failed=records_failed
        )
    
    def fail_integration_run(self, run_id: int, error_message: str) -> bool:
        """
        Mark an integration run as failed.
        
        Args:
            run_id: Integration run ID to fail
            error_message: Error message describing the failure
            
        Returns:
            bool: True if failure marking successful, False otherwise
        """
        return self.update_integration_run(
            run_id=run_id,
            status='failed',
            error_message=error_message
        )
    
    def get_integration_run(self, run_id: int) -> Optional[IntegrationRun]:
        """
        Get integration run by ID
        
        Args:
            run_id: Integration run ID
            
        Returns:
            Optional[IntegrationRun]: Integration run record or None
        """
        query = """
            SELECT run_id, integration_type, run_status, start_timestamp, 
                   end_timestamp, last_processed_timestamp, last_processed_transaction_id,
                   records_processed, records_inserted, records_failed, error_message,
                   completed_at, duration_seconds, api_calls_made
            FROM wg_integration_runs
            WHERE run_id = %s
        """
        
        result = self.fetch_one(query, (run_id,))
        
        if not result:
            return None
        
        return IntegrationRun(
            run_id=result[0],
            integration_type=result[1],
            run_status=result[2],
            start_timestamp=result[3],
            end_timestamp=result[4],
            last_processed_timestamp=result[5],
            last_processed_transaction_id=result[6],
            records_processed=result[7] or 0,
            records_inserted=result[8] or 0,
            records_failed=result[9] or 0,
            error_message=result[10],
            completed_at=result[11],
            duration_seconds=result[12],
            api_calls_made=result[13] or 0
        )
    
    def get_latest_watermark(self, integration_type: str) -> Tuple[str, int]:
        """
        Get latest watermark for integration type
        
        Args:
            integration_type: Type of integration
            
        Returns:
            Tuple[str, int]: (last_processed_timestamp, last_processed_transaction_id)
        """
        query = """
            SELECT COALESCE(MAX(last_processed_timestamp), '2000-01-01 00:00:00') as last_timestamp,
                   COALESCE(MAX(last_processed_transaction_id), 0) as last_transaction_id
            FROM wg_integration_runs 
            WHERE integration_type = %s AND run_status = 'completed'
        """
        
        result = self.fetch_one(query, (integration_type,))
        
        if result:
            return (result[0], result[1])
        else:
            return ('2000-01-01 00:00:00', 0)
    
    def check_first_run(self, integration_type: str) -> bool:
        """
        Check if this is the first run for an integration type
        
        Args:
            integration_type: Type of integration
            
        Returns:
            bool: True if this is the first run, False otherwise
        """
        query = """
            SELECT COUNT(*) FROM wg_integration_runs 
            WHERE integration_type = %s AND run_status = 'completed'
        """
        
        result = self.fetch_one(query, (integration_type,))
        return result and result[0] == 0
    
    def initialize_watermark_from_existing_data(self, integration_type: str, table_name: str, 
                                              timestamp_column: str) -> bool:
        """
        Initialize watermark from existing staging data
        
        Args:
            integration_type: Type of integration
            table_name: Staging table name
            timestamp_column: Timestamp column name for watermark
            
        Returns:
            bool: True if initialization successful, False otherwise
        """
        # Get the latest timestamp from existing staging data
        query = f"""
            SELECT COALESCE(MAX({timestamp_column}), '2000-01-01 00:00:00') 
            FROM {table_name}
        """
        
        result = self.fetch_one(query)
        
        if not result:
            self.logger.error(f"Failed to get max timestamp from {table_name}")
            return False
        
        max_timestamp = result[0]
        
        # Create initial completed run to establish watermark
        statement = """
            INSERT INTO wg_integration_runs (
                integration_type, 
                run_status, 
                start_timestamp, 
                end_timestamp,
                last_processed_timestamp,
                completed_at,
                records_processed,
                records_inserted
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        params = (
            integration_type,
            'completed',
            max_timestamp,
            max_timestamp,
            max_timestamp,
            datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            0,
            0
        )
        
        result = self.execute_single_statement(statement, params)
        
        if result.success:
            self.logger.info(f"Initialized watermark for {integration_type} from existing data: {max_timestamp}")
            return True
        else:
            self.logger.error(f"Failed to initialize watermark: {result.error_message}")
            return False
    
    def mark_run_failed(self, run_id: int, error_message: str) -> bool:
        """
        Mark integration run as failed with error message
        
        Args:
            run_id: Integration run ID
            error_message: Error message to record
            
        Returns:
            bool: True if update successful, False otherwise
        """
        return self.update_integration_run(
            run_id=run_id,
            status='failed',
            error_message=error_message
        )
    
    def close(self):
        """Close database connection pool"""
        if self._connection_pool:
            # Note: mysql-connector-python doesn't have a direct close method for pools
            # Connections are automatically closed when they go out of scope
            self._connection_pool = None
            self.logger.info("Database connection pool closed")
    
    def __enter__(self):
        """Context manager entry"""
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit"""
        self.close()


class DatabaseClientError(Exception):
    """Custom exception for database client errors"""
    pass