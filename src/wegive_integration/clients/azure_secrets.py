"""Azure Key Vault secrets client for secure configuration management."""

import os
from typing import Dict, Optional
import logging

# Optional Azure imports
try:
    from azure.keyvault.secrets import SecretClient
    from azure.identity import DefaultAzureCredential, ManagedIdentityCredential
    AZURE_AVAILABLE = True
except ImportError:
    SecretClient = None
    DefaultAzureCredential = None
    ManagedIdentityCredential = None
    AZURE_AVAILABLE = False

logger = logging.getLogger(__name__)


class AzureSecretsClient:
    """Client for retrieving secrets from Azure Key Vault."""
    
    def __init__(self, vault_name: Optional[str] = None, environment: Optional[str] = None):
        """
        Initialize Azure Key Vault client.
        
        Args:
            vault_name: Name of the Azure Key Vault. If None, uses AZURE_KEY_VAULT_NAME environment variable.
            environment: Environment prefix for secrets (sandbox/test/production). If None, uses ENVIRONMENT environment variable.
        """
        if not AZURE_AVAILABLE:
            raise ImportError("Azure SDK not available. Install with: pip install azure-keyvault-secrets azure-identity")
        
        # Auto-discover Key Vault name from environment
        if vault_name is None:
            vault_name = os.getenv('AZURE_KEY_VAULT_NAME', 'WV-WeGive-Integration')
        
        # Auto-discover environment from environment variable
        if environment is None:
            environment = os.getenv('ENVIRONMENT', 'test').lower()
        
        # Validate environment
        valid_environments = ['sandbox', 'test', 'production']
        if environment not in valid_environments:
            logger.warning(f"Invalid environment '{environment}', defaulting to 'test'. Valid options: {valid_environments}")
            environment = 'test'
        
        self.environment = environment
        self.vault_url = f"https://{vault_name.lower()}.vault.azure.net/"
        self.credential = self._get_credential()
        self.client = SecretClient(vault_url=self.vault_url, credential=self.credential)
        self._cache: Dict[str, str] = {}
        logger.info(f"Initialized Azure Key Vault client for {self.vault_url} (vault: {vault_name}, environment: {environment})")
        
    def _get_credential(self):
        """Get appropriate Azure credential based on environment."""
        # Check if we're running with a specific managed identity
        client_id = os.getenv('AZURE_CLIENT_ID')
        if client_id:
            logger.info(f"Using managed identity with client ID: {client_id}")
            return ManagedIdentityCredential(client_id=client_id)
        
        # Try default credential (works for local dev and managed identity)
        try:
            logger.info("Using DefaultAzureCredential")
            return DefaultAzureCredential()
        except Exception as e:
            logger.error(f"Failed to initialize Azure credentials: {e}")
            raise
    
    def get_secret(self, secret_name: str, use_cache: bool = True) -> str:
        """
        Retrieve a secret from Key Vault.
        
        Args:
            secret_name: Name of the secret to retrieve
            use_cache: Whether to use cached values
            
        Returns:
            Secret value as string
            
        Raises:
            Exception: If secret retrieval fails
        """
        if use_cache and secret_name in self._cache:
            logger.debug(f"Retrieved secret '{secret_name}' from cache")
            return self._cache[secret_name]
            
        try:
            logger.debug(f"Retrieving secret '{secret_name}' from Key Vault")
            secret = self.client.get_secret(secret_name)
            value = secret.value
            if use_cache:
                self._cache[secret_name] = value
            logger.info(f"Successfully retrieved secret '{secret_name}'")
            return value
        except Exception as e:
            logger.error(f"Failed to retrieve secret '{secret_name}': {e}")
            raise
    
    def get_database_config(self) -> Dict[str, str]:
        """
        Retrieve database configuration from Key Vault.
        
        Returns:
            Dictionary with database connection parameters
        """
        logger.info("Retrieving database configuration from Key Vault")
        return {
            'host': self.get_secret(f'{self.environment}-db-host'),
            'user': self.get_secret(f'{self.environment}-db-user'),
            'password': self.get_secret(f'{self.environment}-db-password'),
            'database': self.get_secret(f'{self.environment}-db-name'),
        }
    
    def get_wegive_config(self) -> Dict[str, str]:
        """
        Retrieve WeGive API configuration from Key Vault.
        
        Returns:
            Dictionary with WeGive API parameters
        """
        logger.info("Retrieving WeGive API configuration from Key Vault")
        return {
            'api_token': self.get_secret(f'{self.environment}-api-token'),
            'base_url': self.get_secret(f'{self.environment}-api-base-url'),
        }
    
    def test_connection(self) -> bool:
        """
        Test connection to Key Vault by attempting to list secrets.
        
        Returns:
            True if connection successful, False otherwise
        """
        try:
            logger.info("Testing Key Vault connection...")
            # Just try to list secrets (doesn't retrieve values)
            list(self.client.list_properties_of_secrets())
            logger.info("Key Vault connection test successful")
            return True
        except Exception as e:
            logger.error(f"Key Vault connection test failed: {e}")
            return False