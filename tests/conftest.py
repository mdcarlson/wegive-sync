"""Pytest configuration and fixtures."""
import pytest
import os
from unittest.mock import Mock, patch

@pytest.fixture
def mock_env():
    """Mock environment variables for testing."""
    env_vars = {
        'WEGIVE_TOKEN': 'test-token',
        'DB_HOST': 'localhost',
        'DB_PORT': '3306', 
        'DB_USER': 'test_user',
        'DB_PASSWORD': 'test_password',
        'DB_NAME': 'test_db'
    }
    with patch.dict(os.environ, env_vars):
        yield env_vars

@pytest.fixture
def mock_database():
    """Mock database connection."""
    return Mock()