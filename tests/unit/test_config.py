"""Tests for configuration module."""
import pytest
import os
from unittest.mock import patch
from wegive_integration.config import ConfigurationManager

def test_configuration_manager_initialization(mock_env):
    """Test configuration manager initialization."""
    with patch.dict(os.environ, mock_env):
        config_mgr = ConfigurationManager(use_azure_kv=False)  # Use env vars for testing
        assert config_mgr is not None
        assert config_mgr.use_azure_kv is False

def test_database_config_from_env(mock_env):
    """Test database configuration from environment."""
    with patch.dict(os.environ, mock_env):
        config_mgr = ConfigurationManager(use_azure_kv=False)
        db_config = config_mgr.get_database_config()
        assert db_config['host'] == 'localhost'
        assert db_config['port'] == 3306
        assert db_config['user'] == 'test_user'

def test_wegive_config_from_env(mock_env):
    """Test WeGive API configuration from environment."""  
    with patch.dict(os.environ, mock_env):
        config_mgr = ConfigurationManager(use_azure_kv=False)
        wegive_config = config_mgr.get_wegive_config()
        assert wegive_config['api_token'] == 'test-token'