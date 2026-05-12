import requests
import logging
from typing import Dict, List, Optional, Any
from datetime import datetime, timezone
import time
import json
from loki_logger import get_logger, log_api_call


class APIService:
    """
    Service for interacting with HubSpot CRM API for deal extraction
    """
    
    def __init__(self, base_url: str = "https://api.hubapi.com", test_delay_seconds: float = 0):
        self.base_url = base_url.rstrip('/')
        self.test_delay_seconds = test_delay_seconds
        self.logger = get_logger(__name__)
        self.session = requests.Session()
        
        # Set default headers
        self.session.headers.update({
            'Content-Type': 'application/json',
            'Accept': 'application/json',
            'User-Agent': 'HubSpot-Deals-Extraction-Service/1.0'
        })
    
    def set_access_token(self, token: str):
        """Set the HubSpot API access token"""
        self.session.headers.update({
            'Authorization': f'Bearer {token}'
        })
    
    def get_deal_properties(self, access_token: str) -> Dict[str, Any]:
        """Get all available deal properties and their definitions"""
        self.set_access_token(access_token)
        url = f"{self.base_url}/crm/v3/properties/deals"
        
        try:
            self.logger.debug("Fetching deal properties")
            response = self.session.get(url)
            
            if response.status_code == 429:
                retry_after = int(response.headers.get('X-HubSpot-RateLimit-Interval-Milliseconds', 1000)) / 1000
                self.logger.warning(f"Rate limited, retrying after {retry_after}s")
                time.sleep(retry_after)
                response = self.session.get(url)
            
            response.raise_for_status()
            return response.json()
            
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Failed to get deal properties: {e}")
            raise

    def get_data(self, 
                 access_token: str,
                 limit: int = 100, 
                 after: Optional[str] = None,
                 properties: List[str] = None,
                 associations: List[str] = None,
                 **kwargs) -> Dict[str, Any]:
        """Get deals from HubSpot CRM with pagination"""
        self.set_access_token(access_token)
        start_time = datetime.utcnow()
        
        url = f"{self.base_url}/crm/v3/objects/deals"
        
        params = {
            'limit': min(limit, 100),
        }
        
        if after:
            params['after'] = after
            
        if properties:
            params['properties'] = ','.join(properties)
            
        if associations:
            params['associations'] = ','.join(associations)
            
        try:
            # Add test delay if specified
            if self.test_delay_seconds > 0:
                time.sleep(self.test_delay_seconds)
                
            response = self.session.get(url, params=params)
            
            if response.status_code == 429:
                retry_after = int(response.headers.get('X-HubSpot-RateLimit-Interval-Milliseconds', 1000)) / 1000
                time.sleep(retry_after)
                response = self.session.get(url, params=params)
            
            response.raise_for_status()
            result = response.json()
            
            duration_ms = (datetime.utcnow() - start_time).total_seconds() * 1000
            log_api_call(self.logger, "hubspot_get_deals", method='GET', 
                         status_code=response.status_code, duration_ms=round(duration_ms, 2))
            
            return result
            
        except requests.exceptions.RequestException as e:
            self.logger.error(f"Error fetching deals: {e}")
            raise

    def validate_token(self, access_token: str) -> bool:
        """Validate HubSpot access token"""
        try:
            self.set_access_token(access_token)
            url = f"{self.base_url}/crm/v3/properties/deals"
            params = {'limit': 1}
            response = self.session.get(url, params=params)
            return response.status_code == 200
        except Exception:
            return False
    
    def get_api_usage(self, auth_config: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Get API usage information from HubSpot headers"""
        try:
            access_token = auth_config.get('accessToken')
            self.set_access_token(access_token)
            url = f"{self.base_url}/crm/v3/properties/deals"
            params = {'limit': 1}
            response = self.session.get(url, params=params)
            
            if response.status_code == 200:
                usage_info = {}
                rate_limit_headers = [
                    'X-HubSpot-RateLimit-Daily',
                    'X-HubSpot-RateLimit-Daily-Remaining', 
                    'X-HubSpot-RateLimit-Interval-Milliseconds',
                    'X-HubSpot-RateLimit-Max',
                    'X-HubSpot-RateLimit-Remaining'
                ]
                for header in rate_limit_headers:
                    if header in response.headers:
                        usage_info[header] = response.headers[header]
                
                usage_info['timestamp'] = datetime.now(timezone.utc).isoformat()
                return usage_info
            return None
        except Exception:
            return None
    
    def get_account_info(self, access_token: str) -> Optional[Dict[str, Any]]:
        """Get HubSpot account/portal information"""
        try:
            self.set_access_token(access_token)
            url = f"{self.base_url}/account-info/v3/details"
            response = self.session.get(url)
            if response.status_code == 200:
                return response.json()
            return None
        except Exception:
            return None

    def get_deal_associations(self, access_token: str, deal_id: str, to_object_type: str) -> Dict[str, Any]:
        """Get associations for a specific deal (v4 API)"""
        self.set_access_token(access_token)
        url = f"{self.base_url}/crm/v4/objects/deals/{deal_id}/associations/{to_object_type}"
        try:
            response = self.session.get(url)
            if response.status_code == 404:
                return {'results': []}
            response.raise_for_status()
            return response.json()
        except Exception as e:
            self.logger.warning(f"Could not get associations for deal {deal_id}: {e}")
            return {'results': []}

    def test_connection(self, access_token: str) -> Dict[str, Any]:
        """Test connection to HubSpot API"""
        results = {
            'token_valid': False,
            'api_reachable': False,
            'data_accessible': False,
            'account_info': None,
            'usage_info': None,
            'error': None
        }
        try:
            results['token_valid'] = self.validate_token(access_token)
            results['api_reachable'] = results['token_valid']
            if results['token_valid']:
                results['account_info'] = self.get_account_info(access_token)
                results['usage_info'] = self.get_api_usage({'accessToken': access_token})
                try:
                    self.get_data(access_token, limit=1)
                    results['data_accessible'] = True
                except:
                    pass
        except Exception as e:
            results['error'] = str(e)
        return results