"""Structured JSON logging formatter with enterprise features."""
import json
import logging
import time
import uuid
from typing import Dict, Any, Optional
from datetime import datetime

class StructuredJSONFormatter(logging.Formatter):
    """JSON formatter for structured logging with enterprise features."""
    
    def __init__(self, environment: str = "production"):
        super().__init__()
        self.environment = environment
        
    def format(self, record: logging.LogRecord) -> str:
        """Format log record as structured JSON."""
        # Get correlation context if available
        correlation_id = getattr(record, 'correlation_id', None)
        if not correlation_id:
            try:
                from .context import CorrelationContext
                correlation_id = CorrelationContext.get_correlation_id()
            except ImportError:
                correlation_id = "unknown"
        
        # Build structured log entry
        log_entry = {
            "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "environment": self.environment,
            "application": "wegive-integration",
            "version": "1.0.0",
            "correlation_id": correlation_id,
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }
        
        # Add operation-specific context
        for attr in ['operation', 'duration_ms', 'records_processed', 'records_inserted', 
                     'records_updated', 'records_failed', 'integration_run_id', 'error_type', 'api_calls']:
            if hasattr(record, attr):
                log_entry[attr] = getattr(record, attr)
        
        # Add custom context from extra parameters
        if hasattr(record, 'context') and record.context:
            log_entry['context'] = record.context
        
        # Add exception information if present
        if record.exc_info:
            log_entry['exception'] = {
                'type': record.exc_info[0].__name__,
                'message': str(record.exc_info[1]),
                'traceback': self.formatException(record.exc_info)
            }
            
        return json.dumps(log_entry)

class StructuredLogger:
    """Enhanced logger with structured logging capabilities."""
    
    def __init__(self, name: str, correlation_id: str = None):
        self.logger = logging.getLogger(name)
        self.correlation_id = correlation_id or str(uuid.uuid4())
        
    def _log_with_context(self, level: int, message: str, **kwargs):
        """Log with structured context."""
        extra = {
            'correlation_id': self.correlation_id,
            **kwargs
        }
        self.logger.log(level, message, extra=extra)
    
    def info(self, message: str, **kwargs):
        """Log info level message with context."""
        self._log_with_context(logging.INFO, message, **kwargs)
        
    def warning(self, message: str, **kwargs):
        """Log warning level message with context."""
        self._log_with_context(logging.WARNING, message, **kwargs)
        
    def error(self, message: str, **kwargs):
        """Log error level message with context."""
        self._log_with_context(logging.ERROR, message, **kwargs)
        
    def critical(self, message: str, **kwargs):
        """Log critical level message with context."""
        self._log_with_context(logging.CRITICAL, message, **kwargs)
        
    def debug(self, message: str, **kwargs):
        """Log debug level message with context."""
        self._log_with_context(logging.DEBUG, message, **kwargs)