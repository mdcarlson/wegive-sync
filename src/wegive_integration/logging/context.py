"""Correlation context and operation context management."""
import contextvars
import time
import uuid
from typing import Optional, Dict, Any
from contextlib import contextmanager

# Thread-safe correlation context
correlation_id_var = contextvars.ContextVar('correlation_id', default=None)
operation_var = contextvars.ContextVar('operation', default=None)

class CorrelationContext:
    """Manage correlation IDs for request tracing."""
    
    @staticmethod
    def new_correlation_id() -> str:
        """Generate and set new correlation ID."""
        correlation_id = str(uuid.uuid4())
        correlation_id_var.set(correlation_id)
        return correlation_id
    
    @staticmethod
    def get_correlation_id() -> str:
        """Get current correlation ID or generate new one."""
        correlation_id = correlation_id_var.get()
        if not correlation_id:
            correlation_id = CorrelationContext.new_correlation_id()
        return correlation_id
    
    @staticmethod
    def set_correlation_id(correlation_id: str):
        """Set correlation ID for current context."""
        correlation_id_var.set(correlation_id)

@contextmanager
def OperationContext(operation_name: str, **context):
    """Context manager for operation tracking with performance metrics."""
    start_time = time.time()
    correlation_id = CorrelationContext.get_correlation_id()
    
    # Set operation context
    old_operation = operation_var.get()
    operation_var.set(operation_name)
    
    try:
        yield {
            'correlation_id': correlation_id,
            'operation': operation_name,
            'start_time': start_time,
            **context
        }
    finally:
        # Restore previous operation context
        operation_var.set(old_operation)
        
        # Calculate duration
        duration_ms = int((time.time() - start_time) * 1000)
        
        # Could log completion here if needed
        # logger = logging.getLogger('wegive_integration.context')
        # logger.debug(f"Operation {operation_name} completed", extra={
        #     'operation': operation_name,
        #     'duration_ms': duration_ms,
        #     'correlation_id': correlation_id
        # })