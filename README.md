# WeGive Sync

Enterprise-grade Python system for synchronizing WeGive transaction and scheduled donation data to MySQL staging databases.

## Features

- **Enhanced Logging**: Structured JSON logging with correlation IDs and performance metrics
- **Azure Security**: Key Vault integration for secure credential management  
- **Incremental Sync**: High watermark pattern for efficient data synchronization
- **Professional CLI**: Command-line tools with comprehensive help and validation
- **Enterprise Ready**: Production-tested with comprehensive error handling and recovery

## Quick Start

### Prerequisites

- Python 3.8+
- MySQL database access
- WeGive API access token

### Installation

```bash
# Clone and install
git clone <repository-url>
cd wegive-sync
pip install -e .
```

### Basic Usage

```bash
# Sync transactions for a date range
python3 sync_transactions.py --execute -s 2025-01-01 -e 2025-01-31

# Sync scheduled donations
python3 sync_scheduled_donations.py --execute -s 2025-01-01 -e 2025-01-31

# View help and all options
python3 sync_transactions.py --help
```

## Configuration

### Environment Variables

```bash
# Database Configuration
DB_HOST=your-mysql-host.com
DB_PORT=3306
DB_USER=your-username
DB_NAME=your-database
DB_PASSWORD=your-password

# WeGive API Configuration
WEGIVE_API_KEY=your-api-key

# Optional: Environment
ENVIRONMENT=production  # or dev, test
```

### Azure Key Vault (Recommended)

For production deployments, use Azure Key Vault for secure credential management:

```bash
# Install Azure SDK
pip install azure-keyvault-secrets azure-identity

# Configure Azure credentials
export AZURE_CLIENT_ID=your-client-id
export AZURE_KEY_VAULT_NAME=your-vault-name
export AZURE_TENANT_ID=your-tenant-id
```

## Enhanced Logging

The system provides structured JSON logging with enterprise features:

```json
{
  "timestamp": "2025-09-04T19:05:55.571936Z",
  "level": "INFO",
  "message": "WeGive Transactions Integration completed successfully!", 
  "operation": "sync_transactions_complete",
  "correlation_id": "85524f8b-05ef-4916-ac94-c7ab09b91050",
  "integration_run_id": 42,
  "records_processed": 156,
  "records_inserted": 156,
  "records_failed": 0,
  "environment": "production",
  "application": "wegive-integration"
}
```

### Log Fields

- **correlation_id**: Unique identifier for request tracing
- **operation**: Specific operation being performed
- **integration_run_id**: Database tracking identifier
- **performance metrics**: Processing counts, timing, API calls
- **error context**: Comprehensive error information when issues occur

## Production Deployment

### System Requirements

- Python 3.8+ runtime environment
- Network access to WeGive API and MySQL database
- 1GB+ available storage for logs and temporary files
- Azure Key Vault access (recommended for credential management)

### Deployment Steps

1. **Environment Setup**
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install -e .
   ```

2. **Configuration**
   - Set environment variables or configure Azure Key Vault
   - Test database connectivity
   - Verify WeGive API access

3. **Initial Run**
   ```bash
   # Test with small date range first
   python3 sync_transactions.py --execute -s 2025-09-01 -e 2025-09-02
   ```

4. **Monitoring**
   - Monitor structured JSON logs for operational insight
   - Set up log aggregation for production monitoring
   - Configure alerts based on error patterns or performance metrics

### Operational Monitoring

The system provides comprehensive operational visibility:

- **Real-time Processing**: Live log streaming with correlation tracking
- **Performance Metrics**: Processing rates, API call counts, timing data
- **Error Analysis**: Structured error context with stack traces
- **Integration Status**: Complete run lifecycle tracking

## Architecture

### Core Components

- **WeGive API Client**: Handles API authentication, pagination, and retry logic
- **Database Client**: MySQL connectivity with connection pooling and transactions
- **Data Processors**: Transform and validate WeGive data for database insertion
- **Enhanced Logging**: Structured JSON logging with correlation and performance tracking
- **Configuration Manager**: Secure credential management with Azure Key Vault integration

### Data Flow

1. **Authentication**: Retrieve credentials from Azure Key Vault or environment
2. **High Watermark**: Determine starting point for incremental synchronization
3. **API Retrieval**: Fetch data from WeGive API with pagination support
4. **Data Processing**: Transform, validate, and generate SQL statements
5. **Database Operations**: Execute SQL with transaction support and error recovery
6. **Tracking**: Update integration run status and performance metrics
7. **Logging**: Generate structured logs for operational monitoring

## Development

### Testing

```bash
# Run test suite
python3 -m pytest tests/

# Code quality checks
pre-commit run --all-files

# Type checking
mypy src/
```

### Code Quality

The project includes comprehensive development infrastructure:

- **Black**: Code formatting
- **isort**: Import organization
- **flake8**: Linting and style checks
- **mypy**: Static type checking
- **pytest**: Testing framework
- **pre-commit**: Git hook automation

## Support

### Troubleshooting

1. **Connection Issues**: Verify database and API credentials
2. **Import Errors**: Ensure all dependencies are installed (`pip install -e .`)
3. **Permission Issues**: Check database user permissions and API key validity
4. **Performance Issues**: Monitor log output for timing and error information

### Log Analysis

Use the correlation_id field to trace specific operations across log entries:

```bash
# Find all logs for a specific operation
grep "correlation_id.*85524f8b-05ef-4916" logfile.json

# Monitor real-time processing
tail -f logfile.json | grep "records_processed"
```

## License

MIT License - See LICENSE file for details.

## Contributing

1. Fork the repository
2. Create a feature branch
3. Make changes following code quality standards
4. Add tests for new functionality
5. Submit a pull request

---

**WeGive Sync** - Enterprise-grade data synchronization with enhanced observability.