"""
WeGive Integration Package

A comprehensive Python package for integrating with the WeGive API to synchronize
transactions and scheduled donations to MySQL staging databases.

Features:
- WeGive API client with automatic pagination and retry logic
- MySQL database integration with connection pooling
- High watermark pattern for incremental synchronization
- Integration run tracking and monitoring
- Comprehensive data validation and integrity checking
- Command-line tools for operations teams

Author: World Venture
License: MIT
"""

__version__ = "1.0.0"
__author__ = "World Venture"
__email__ = "tech@worldventure.com"

# Import core functionality with graceful fallback
__all__ = ["__version__"]

try:
    from .clients.wegive_api import WeGiveAPIClient, WeGiveAPIError
    from .clients.database import DatabaseClient, ExecutionResult, IntegrationRun
    
    __all__.extend([
        "WeGiveAPIClient",
        "WeGiveAPIError", 
        "DatabaseClient",
        "ExecutionResult",
        "IntegrationRun",
    ])
except ImportError as e:
    # Allow logging modules to import without Azure dependencies
    pass