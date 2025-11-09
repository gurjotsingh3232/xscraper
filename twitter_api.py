import requests
import time
from typing import List, Dict, Optional
import config


class TwitterAPIClient:
    def __init__(self, api_key: str = None):
        self.api_key = api_key or config.TWITTER_API_KEY
        self.base_url = config.TWITTER_API_BASE_URL
        self.session = requests.Session()
        self.session.headers.update({
            'Authorization': f'Bearer {self.api_key}',
            'Content-Type': 'application/json'
        })

    def _make_request(self, endpoint: str, params: dict = None, max_retries: int = 3) -> dict:
        """Make API request with retry logic"""
        url = f"{self.base_url}/{endpoint}"

        for attempt in range(max_retries):
            try:
                response = self.session.get(url, params=params, timeout=30)

                if response.status_code == 200:
                    return response.json()
                elif response.status_code == 429:
                    # Rate limited
                    retry_after = int(response.headers.get('Retry-After', 60))
                    print(f"Rate limited. Waiting {retry_after} seconds...")
                    time.sleep(retry_after)
                    continue
                elif response.status_code == 401:
                    raise Exception("Invalid API key or unauthorized")
                elif response.status_code == 404:
                    raise Exception("User not found")
                else:
                    response.raise_for_status()

            except requests.exceptions.Timeout:
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)  # Exponential backoff
                    continue
                raise Exception("Request timeout")

            except requests.exceptions.RequestException as e:
                if attempt < max_retries - 1:
                    time.sleep(2 ** attempt)
                    continue
                raise Exception(f"Request failed: {str(e)}")

        raise Exception("Max retries exceeded")

    def get_user_id(self, username: str) -> Optional[str]:
        """Get user ID from username"""
        try:
            # Remove @ if present
            username = username.lstrip('@')

            response = self._make_request(f'users/by/username/{username}')

            if response and 'data' in response:
                return response['data'].get('id')

            return None

        except Exception as e:
            print(f"Error getting user ID for {username}: {e}")
            return None

    def get_following(self, user_id: str, max_results: int = 1000) -> List[Dict]:
        """
        Get list of users that a user is following
        Returns list of dicts with user_id, username, and display_name
        """
        following = []
        pagination_token = None

        try:
            while True:
                params = {
                    'max_results': min(max_results - len(following), 1000),
                    'user.fields': 'id,username,name'
                }

                if pagination_token:
                    params['pagination_token'] = pagination_token

                response = self._make_request(f'users/{user_id}/following', params=params)

                if not response or 'data' not in response:
                    break

                # Process users
                for user in response['data']:
                    following.append({
                        'user_id': user['id'],
                        'username': user['username'],
                        'display_name': user.get('name', '')
                    })

                # Check if we have more pages
                if 'meta' in response and 'next_token' in response['meta']:
                    pagination_token = response['meta']['next_token']

                    # Check if we've reached max_results
                    if len(following) >= max_results:
                        break

                    # Small delay to avoid rate limiting
                    time.sleep(1)
                else:
                    break

            return following

        except Exception as e:
            raise Exception(f"Error fetching following list: {str(e)}")

    def get_user_info(self, user_id: str = None, username: str = None) -> Optional[Dict]:
        """Get user information by ID or username"""
        try:
            if user_id:
                response = self._make_request(f'users/{user_id}', params={'user.fields': 'id,username,name'})
            elif username:
                username = username.lstrip('@')
                response = self._make_request(f'users/by/username/{username}', params={'user.fields': 'id,username,name'})
            else:
                return None

            if response and 'data' in response:
                user = response['data']
                return {
                    'user_id': user['id'],
                    'username': user['username'],
                    'display_name': user.get('name', '')
                }

            return None

        except Exception as e:
            print(f"Error getting user info: {e}")
            return None
