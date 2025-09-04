"""Azure Application Insights logging client."""
import logging
import os
from typing import Optional
from .structured_logger import StructuredJSONFormatter

# Try to import Azure logging, fall back gracefully if not available
try:
    from opencensus.ext.azure.log_exporter import AzureLogHandler
    AZURE_AVAILABLE = True
except ImportError:
    AZURE_AVAILABLE = False
    AzureLogHandler = None

class AzureLoggingClient:
    """Client for Azure Application Insights logging integration."""
    
    def __init__(self, connection_string: str = None, environment: str = None):
        self.connection_string = connection_string or os.environ.get('APPLICATIONINSIGHTS_CONNECTION_STRING')
        self.environment = environment or os.environ.get('ENVIRONMENT', 'production')
        self._setup_logging()
    
    def _setup_logging(self):
        """Configure structured logging with Azure integration."""
        root_logger = logging.getLogger('wegive_integration')
        
        # Clear existing handlers to avoid duplicates
        root_logger.handlers.clear()
        
        # Add Azure handler if available and configured
        if AZURE_AVAILABLE and self.connection_string and 'InstrumentationKey=' in self.connection_string:
            try:
                azure_handler = AzureLogHandler(connection_string=self.connection_string)
                azure_handler.setFormatter(StructuredJSONFormatter(environment=self.environment))
                root_logger.addHandler(azure_handler)
                print(f"✅ Azure Application Insights logging configured for {self.environment}")
            except Exception as e:
                print(f"❌ Failed to configure Azure logging: {e}")
        else:
            if not AZURE_AVAILABLE:
                print("⚠️  Azure SDK not available, using console logging only")
            else:
                print("⚠️  No Azure connection string found, using console logging only")
        
        # Always add console handler for development and fallback
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(StructuredJSONFormatter(environment=self.environment))
        root_logger.addHandler(console_handler)
        root_logger.setLevel(logging.INFO)
        root_logger.propagate = False
    
    def test_logging(self):
        """Test the logging configuration."""
        test_logger = logging.getLogger('wegive_integration.test')
        test_logger.info("🧪 Azure logging test successful", extra={
            'operation': 'logging_test', 
            'test_metric': 42,
            'environment': self.environment
        })

# Global client instance
_azure_client = None

def initialize_logging(connection_string: str = None, environment: str = None) -> AzureLoggingClient:
    """Initialize global Azure logging client."""
    global _azure_client
    _azure_client = AzureLoggingClient(connection_string, environment)
    return _azure_client

def get_logging_client() -> Optional[AzureLoggingClient]:
    """Get current logging client instance."""
    return _azure_client