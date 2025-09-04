"""Configuration management with Azure Key Vault integration and environment variable fallback."""

import os
from typing import Dict, Any, Optional
from .clients.azure_secrets import AzureSecretsClient
import logging

logger = logging.getLogger(__name__)


class ConfigurationManager:
    """
    Configuration manager that supports Azure Key Vault with environment variable fallback.
    
    This class provides a unified interface for retrieving configuration values, 
    with Azure Key Vault as the primary source and environment variables as fallback.
    """
    
    def __init__(self, use_azure_kv: bool = True):
        """
        Initialize configuration manager.
        
        Args:
            use_azure_kv: Whether to attempt using Azure Key Vault (default: True)
        """
        # Allow disabling Azure Key Vault via environment variable
        self.use_azure_kv = (use_azure_kv and 
                           not os.getenv('DISABLE_AZURE_KV', '').lower() == 'true')
        
        self.secrets_client: Optional[AzureSecretsClient] = None
        
        if self.use_azure_kv:
            try:
                self.secrets_client = AzureSecretsClient()
                # Test the connection
                if self.secrets_client.test_connection():
                    logger.info("Azure Key Vault integration enabled and connected")
                else:
                    logger.warning("Azure Key Vault connection failed, falling back to environment variables")
                    self.secrets_client = None
                    self.use_azure_kv = False
            except Exception as e:
                logger.warning(f"Failed to initialize Azure Key Vault client, falling back to environment variables: {e}")
                self.secrets_client = None
                self.use_azure_kv = False
        else:
            logger.info("Azure Key Vault integration disabled, using environment variables")
        
    def get_database_config(self) -> Dict[str, Any]:
        """
        Retrieve database configuration.
        
        Returns:
            Dictionary with database connection parameters
        """
        if self.use_azure_kv and self.secrets_client:
            try:
                config = self.secrets_client.get_database_config()
                # Add additional configuration not stored in Key Vault
                config.update({
                    'port': int(os.getenv('DB_PORT', '3306')),
                    'ssl_mode': 'REQUIRED',
                    'pool_name': 'wegive_pool',
                    'pool_size': int(os.getenv('DB_POOL_SIZE', '5')),
                    'pool_reset_session': True,
                })
                logger.info("Database configuration loaded from Azure Key Vault")
                return config
            except Exception as e:
                logger.warning(f"Failed to load database config from Key Vault, falling back to env vars: {e}")
        
        # Fallback to environment variables
        logger.info("Using environment variables for database configuration")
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
        }
    
    def get_wegive_config(self) -> Dict[str, str]:
        """
        Retrieve WeGive API configuration.
        
        Returns:
            Dictionary with WeGive API parameters
        """
        if self.use_azure_kv and self.secrets_client:
            try:
                config = self.secrets_client.get_wegive_config()
                logger.info("WeGive configuration loaded from Azure Key Vault")
                return config
            except Exception as e:
                logger.warning(f"Failed to load WeGive config from Key Vault, falling back to env vars: {e}")
        
        # Fallback to environment variables
        logger.info("Using environment variables for WeGive configuration")
        return {
            'api_token': os.getenv('WEGIVE_TOKEN', '4891379|c5RyY6fkblHyUPYdDYm0eUhwovS6Gn1kd80B2Vw3ea166ed2'),
            'base_url': os.getenv('WEGIVE_API_BASE', 'https://api.wegive.com/api'),
        }
    
    def validate_configuration(self) -> bool:
        """
        Validate that required configuration is available.
        
        Returns:
            True if configuration is valid, False otherwise
        """
        try:
            db_config = self.get_database_config()
            wegive_config = self.get_wegive_config()
            
            # Check required database fields
            required_db_fields = ['host', 'user', 'password', 'database']
            for field in required_db_fields:
                if not db_config.get(field):
                    logger.error(f"Missing required database configuration: {field}")
                    return False
            
            # Check required WeGive fields
            required_wegive_fields = ['api_token', 'base_url']
            for field in required_wegive_fields:
                if not wegive_config.get(field):
                    logger.error(f"Missing required WeGive configuration: {field}")
                    return False
            
            logger.info("Configuration validation successful")
            return True
            
        except Exception as e:
            logger.error(f"Configuration validation failed: {e}")
            return False
    
    def get_configuration_source(self) -> str:
        """
        Get description of current configuration source.
        
        Returns:
            String describing the configuration source
        """
        if self.use_azure_kv and self.secrets_client:
            return "Azure Key Vault (with environment variable fallback for non-sensitive config)"
        else:
            return "Environment Variables"