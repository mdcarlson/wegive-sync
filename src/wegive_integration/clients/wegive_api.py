"""
WeGive API Client

This module provides a unified Python API client that replicates all WeGive API operations
currently implemented in bash scripts. It handles authentication, error handling, retry logic,
and response validation.

Key Features:
- Bearer token authentication
- Automatic retry logic with exponential backoff
- Proper URL encoding (handles [ ] characters that caused issues in bash)
- Comprehensive error handling and logging
- Response caching for development/testing
- Rate limiting protection

Supported APIs:
- Transactions: /api/dashboard/transactions
- Scheduled Donations: /api/dashboard/scheduled-donations
"""

import json
import logging
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple, Any
from urllib.parse import urlencode, quote
import requests
from requests.adapters import HTTPAdapter
from requests.packages.urllib3.util.retry import Retry


logger = logging.getLogger(__name__)


class WeGiveAPIError(Exception):
    """Base exception for WeGive API errors"""
    pass


class WeGiveAuthenticationError(WeGiveAPIError):
    """Authentication failed with WeGive API"""
    pass


class WeGiveRateLimitError(WeGiveAPIError):
    """Rate limit exceeded"""
    pass


class WeGiveAPIClient:
    """
    WeGive API Client that replicates all operations from bash scripts.
    
    Provides methods for:
    - Getting transactions with date filtering
    - Getting scheduled donations with pagination
    - Proper error handling and retry logic
    - URL encoding that handles special characters correctly
    """
    
    def __init__(
        self,
        api_token: str,
        base_url: str = "https://api.wegive.com/api",
        timeout: int = 60,
        max_retries: int = 3,
        retry_backoff_factor: float = 0.3,
        cache_responses: bool = False
    ):
        """
        Initialize WeGive API client.
        
        Args:
            api_token: Bearer token for WeGive API authentication
            base_url: Base URL for WeGive API (default: https://api.wegive.com/api)
            timeout: Request timeout in seconds
            max_retries: Maximum number of retry attempts for failed requests
            retry_backoff_factor: Backoff factor for exponential retry delay
            cache_responses: Enable response caching for development/testing
        """
        if not api_token:
            raise ValueError("api_token is required")
            
        self.api_token = api_token
        self.base_url = base_url.rstrip('/')
        self.timeout = timeout
        self.cache_responses = cache_responses
        self._response_cache: Dict[str, Tuple[Dict, float]] = {}
        self._cache_ttl = 300  # 5 minutes cache TTL
        
        # Configure session with authentication and retry logic
        self.session = requests.Session()
        self.session.headers.update({
            'Authorization': f'Bearer {api_token}',
            'Accept': 'application/json',
            'User-Agent': 'WeGive-Python-Client/1.0'
        })
        
        # Configure retry strategy matching bash script behavior
        retry_strategy = Retry(
            total=max_retries,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["HEAD", "GET", "OPTIONS"],
            backoff_factor=retry_backoff_factor
        )
        
        adapter = HTTPAdapter(max_retries=retry_strategy)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
        logger.info(f"WeGive API Client initialized with base_url: {self.base_url}")
    
    def _build_url(self, endpoint: str) -> str:
        """Build full URL for API endpoint"""
        return f"{self.base_url}/{endpoint.lstrip('/')}"
    
    def _encode_date_params(self, params: Dict[str, Any]) -> str:
        """
        Encode URL parameters with proper handling of [ ] characters.
        
        This replicates the bash script URL encoding fix:
        - [ becomes %5B
        - ] becomes %5D
        
        Args:
            params: Dictionary of parameters to encode
            
        Returns:
            URL-encoded parameter string
        """
        encoded_parts = []
        
        for key, value in params.items():
            if value is None:
                continue
                
            # Handle nested parameter names (like created[start], created[end])
            if '[' in key and ']' in key:
                # Manually encode [ and ] characters
                encoded_key = key.replace('[', '%5B').replace(']', '%5D')
            else:
                encoded_key = quote(str(key))
            
            encoded_value = quote(str(value))
            encoded_parts.append(f"{encoded_key}={encoded_value}")
        
        return '&'.join(encoded_parts)
    
    def _get_cached_response(self, cache_key: str) -> Optional[Dict]:
        """Get cached response if available and not expired"""
        if not self.cache_responses or cache_key not in self._response_cache:
            return None
            
        response, timestamp = self._response_cache[cache_key]
        if time.time() - timestamp > self._cache_ttl:
            del self._response_cache[cache_key]
            return None
            
        logger.debug(f"Using cached response for {cache_key}")
        return response
    
    def _cache_response(self, cache_key: str, response: Dict) -> None:
        """Cache API response"""
        if self.cache_responses:
            self._response_cache[cache_key] = (response, time.time())
            logger.debug(f"Cached response for {cache_key}")
    
    def _make_request(self, method: str, endpoint: str, params: Optional[Dict] = None) -> Dict:
        """
        Make API request with error handling and retry logic.
        
        Args:
            method: HTTP method (GET, POST, etc.)
            endpoint: API endpoint
            params: Query parameters
            
        Returns:
            Parsed JSON response
            
        Raises:
            WeGiveAuthenticationError: For 401/403 responses
            WeGiveRateLimitError: For 429 responses
            WeGiveAPIError: For other API errors
        """
        url = self._build_url(endpoint)
        
        # Check cache first
        if method.upper() == 'GET' and params:
            cache_key = f"{url}?{self._encode_date_params(params)}"
            cached_response = self._get_cached_response(cache_key)
            if cached_response:
                return cached_response
        
        # Build request parameters
        request_kwargs = {
            'timeout': self.timeout
        }
        
        if params:
            if method.upper() == 'GET':
                # Use custom encoding for GET parameters
                encoded_params = self._encode_date_params(params)
                full_url = f"{url}?{encoded_params}"
                request_kwargs['url'] = full_url
            else:
                request_kwargs['url'] = url
                request_kwargs['params'] = params
        else:
            request_kwargs['url'] = url
        
        logger.debug(f"Making {method} request to: {request_kwargs.get('url', url)}")
        
        try:
            response = self.session.request(method, **request_kwargs)
            
            # Log response details
            logger.debug(f"Response status: {response.status_code}")
            logger.debug(f"Response size: {len(response.content)} bytes")
            
            # Handle specific HTTP status codes
            if response.status_code == 401:
                raise WeGiveAuthenticationError("Invalid or expired API token")
            elif response.status_code == 403:
                raise WeGiveAuthenticationError("API token lacks required permissions")
            elif response.status_code == 429:
                retry_after = response.headers.get('Retry-After', '60')
                raise WeGiveRateLimitError(f"Rate limit exceeded. Retry after {retry_after} seconds")
            elif not response.ok:
                error_msg = f"API request failed with status {response.status_code}"
                try:
                    error_data = response.json()
                    if 'error' in error_data:
                        error_msg += f": {error_data['error']}"
                    elif 'message' in error_data:
                        error_msg += f": {error_data['message']}"
                except (ValueError, json.JSONDecodeError):
                    pass
                raise WeGiveAPIError(error_msg)
            
            # Validate JSON response
            try:
                json_response = response.json()
            except json.JSONDecodeError as e:
                raise WeGiveAPIError(f"Invalid JSON response: {e}")
            
            # Cache successful GET responses
            if method.upper() == 'GET' and params:
                self._cache_response(cache_key, json_response)
            
            return json_response
            
        except requests.exceptions.Timeout:
            raise WeGiveAPIError(f"Request timeout after {self.timeout} seconds")
        except requests.exceptions.ConnectionError:
            raise WeGiveAPIError("Failed to connect to WeGive API")
        except requests.exceptions.RequestException as e:
            raise WeGiveAPIError(f"Request failed: {e}")
    
    def get_transactions(
        self,
        start_date: datetime,
        end_date: Optional[datetime] = None,
        limit: Optional[int] = None,
        view: str = "active",
        sort_by: str = "created",
        sort_order: str = "asc"
    ) -> Dict:
        """
        Get transactions from WeGive API with date filtering.
        
        This method replicates the bash script transaction API call:
        - Uses proper URL encoding for date parameters
        - Handles created[start] and created[end] parameters
        - Returns JSON response with 'data' array
        
        Args:
            start_date: Start date for filtering (inclusive)
            end_date: End date for filtering (inclusive). Defaults to current time
            limit: Maximum number of transactions to return
            view: View type (default: "active")
            sort_by: Field to sort by (default: "created")
            sort_order: Sort order "asc" or "desc" (default: "asc")
            
        Returns:
            Dictionary with 'data' key containing list of transactions
            
        Example:
            client = WeGiveAPIClient("your_token")
            from datetime import datetime, timezone
            
            start = datetime(2025, 1, 1, tzinfo=timezone.utc)
            end = datetime(2025, 9, 2, tzinfo=timezone.utc)
            
            response = client.get_transactions(start, end)
            transactions = response.get('data', [])
        """
        if end_date is None:
            end_date = datetime.now(timezone.utc)
        
        # Convert dates to ISO format for API
        start_iso = start_date.strftime('%Y-%m-%dT%H:%M:%SZ')
        end_iso = end_date.strftime('%Y-%m-%dT%H:%M:%SZ')
        
        # Build parameters matching bash script format
        params = {
            'view': view,
            'created[start]': start_iso,
            'created[end]': end_iso,
            'sort': sort_by,
            f'sort[{sort_by}]': sort_order
        }
        
        if limit:
            params['limit'] = limit
        
        logger.info(f"Fetching transactions from {start_iso} to {end_iso}")
        
        response = self._make_request('GET', 'dashboard/transactions', params)
        
        # Validate response structure
        if not isinstance(response, dict):
            raise WeGiveAPIError("Invalid response format: expected dictionary")
        
        if 'data' not in response:
            raise WeGiveAPIError("Invalid response format: missing 'data' field")
        
        transactions = response.get('data', [])
        logger.info(f"Retrieved {len(transactions)} transactions")
        
        return response
    
    def get_scheduled_donations(
        self,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        limit: Optional[int] = None,
        view: str = "active",
        sort_by: str = "created",
        sort_order: str = "asc"
    ) -> Dict:
        """
        Get scheduled donations from WeGive API.
        
        This method replicates the bash script scheduled donations API call:
        - Uses proper URL encoding for parameters
        - Handles date filtering with created[start] and created[end]
        - Returns JSON response with 'data' array
        
        Args:
            start_date: Start date for filtering (optional)
            end_date: End date for filtering (optional)
            limit: Maximum number of donations to return
            view: View type (default: "active")
            sort_by: Field to sort by (default: "created")
            sort_order: Sort order "asc" or "desc" (default: "asc")
            
        Returns:
            Dictionary with 'data' key containing list of scheduled donations
            
        Example:
            client = WeGiveAPIClient("your_token")
            
            # Get all active scheduled donations
            response = client.get_scheduled_donations()
            donations = response.get('data', [])
            
            # Get donations with date filter and limit
            from datetime import datetime, timezone
            start = datetime(2025, 8, 1, tzinfo=timezone.utc)
            response = client.get_scheduled_donations(start_date=start, limit=100)
        """
        # Build parameters
        params = {
            'view': view,
            'sort': sort_by,
            f'sort[{sort_by}]': sort_order
        }
        
        if start_date:
            start_iso = start_date.strftime('%Y-%m-%dT%H:%M:%SZ')
            params['created[start]'] = start_iso
            
        if end_date:
            end_iso = end_date.strftime('%Y-%m-%dT%H:%M:%SZ')
            params['created[end]'] = end_iso
            
        if limit:
            params['limit'] = limit
        
        date_range = ""
        if start_date and end_date:
            date_range = f" from {start_date.date()} to {end_date.date()}"
        elif start_date:
            date_range = f" from {start_date.date()}"
        elif end_date:
            date_range = f" until {end_date.date()}"
        
        logger.info(f"Fetching scheduled donations{date_range}")
        
        response = self._make_request('GET', 'dashboard/scheduled-donations', params)
        
        # Validate response structure
        if not isinstance(response, dict):
            raise WeGiveAPIError("Invalid response format: expected dictionary")
        
        if 'data' not in response:
            raise WeGiveAPIError("Invalid response format: missing 'data' field")
        
        donations = response.get('data', [])
        logger.info(f"Retrieved {len(donations)} scheduled donations")
        
        return response
    
    def test_connectivity(self) -> bool:
        """
        Test API connectivity and authentication.
        
        Makes a simple API call to verify that the client can connect
        to the WeGive API and that the authentication token is valid.
        
        Returns:
            True if connection and authentication successful
            
        Raises:
            WeGiveAPIError: If connectivity test fails
        """
        logger.info("Testing WeGive API connectivity...")
        
        try:
            # Make a simple call to scheduled donations endpoint with minimal data
            response = self.get_scheduled_donations(limit=1)
            
            # If we get here, the API call succeeded
            logger.info("API connectivity test successful")
            return True
            
        except WeGiveAPIError as e:
            logger.error(f"API connectivity test failed: {e}")
            raise
    
    def clear_cache(self) -> None:
        """Clear the response cache"""
        self._response_cache.clear()
        logger.info("Response cache cleared")
    
    def get_cache_stats(self) -> Dict[str, int]:
        """Get cache statistics"""
        return {
            'cached_responses': len(self._response_cache),
            'cache_enabled': self.cache_responses
        }