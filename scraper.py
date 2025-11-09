from typing import List, Dict
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from database import MultiUserDatabase
from twitter_api import TwitterAPIClient
from redis_cache import RedisCache
import requests
import config
import time


class TwitterScraper:
    """
    Scraper that processes tracked accounts for all users
    Each user gets notifications in their own Telegram chat
    """

    def __init__(self, max_workers: int = None):
        self.db = MultiUserDatabase()
        self.redis = RedisCache()
        self.twitter_api = TwitterAPIClient()
        self.max_workers = max_workers or config.MAX_CONCURRENT_WORKERS

    def send_telegram_message(self, chat_id: str, message: str):
        """Send message to specific Telegram chat"""
        try:
            url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
            payload = {
                'chat_id': chat_id,
                'text': message,
                'parse_mode': 'HTML',
                'disable_web_page_preview': True
            }
            response = requests.post(url, json=payload, timeout=10)
            response.raise_for_status()
            return True
        except Exception as e:
            print(f"Error sending Telegram message to {chat_id}: {e}")
            return False

    def format_new_follows_message(self, twitter_username: str, new_follows: List[Dict],
                                   is_initial: bool = False) -> str:
        """Format message for new follows"""
        if is_initial:
            header = f"🔍 <b>Initial Scrape - @{twitter_username}</b>\n\n"
            header += f"📊 Seeded database with {len(new_follows)} following accounts\n\n"

            if len(new_follows) <= 10:
                users_text = "\n".join([
                    f"• @{follow['username']} ({follow.get('display_name', 'N/A')})"
                    for follow in new_follows[:10]
                ])
            else:
                users_text = "\n".join([
                    f"• @{follow['username']} ({follow.get('display_name', 'N/A')})"
                    for follow in new_follows[:10]
                ])
                users_text += f"\n\n... and {len(new_follows) - 10} more"

            return header + users_text
        else:
            header = f"🔔 <b>New Follows Detected</b>\n\n"
            header += f"👤 <b>@{twitter_username}</b> followed {len(new_follows)} new account(s):\n\n"

            users_text = "\n".join([
                f"• <a href='https://twitter.com/{follow['username']}'>@{follow['username']}</a>\n  {follow.get('display_name', 'N/A')}"
                for follow in new_follows
            ])

            return header + users_text

    def format_unfollow_message(self, twitter_username: str, unfollows: List[Dict]) -> str:
        """Format message for unfollows"""
        header = f"👋 <b>Unfollows Detected</b>\n\n"
        header += f"👤 <b>@{twitter_username}</b> unfollowed {len(unfollows)} account(s):\n\n"

        users_text = "\n".join([
            f"• <a href='https://twitter.com/{unfollow['username']}'>@{unfollow['username']}</a>\n  {unfollow.get('display_name', 'N/A')}"
            for unfollow in unfollows
        ])

        return header + users_text

    def scrape_tracked_account(self, tracked_account: Dict) -> Dict:
        """
        Scrape a single tracked account
        tracked_account contains: id, user_id, twitter_username, twitter_user_id, telegram_chat_id
        """
        result = {
            'tracked_account_id': tracked_account['id'],
            'user_id': tracked_account['user_id'],
            'twitter_username': tracked_account['twitter_username'],
            'telegram_chat_id': tracked_account['telegram_chat_id'],
            'success': False,
            'is_first_scrape': False,
            'following_count': 0,
            'new_follows': [],
            'unfollows': [],
            'error': None
        }

        username = tracked_account['twitter_username']
        tracked_account_id = tracked_account['id']

        # Distributed lock to prevent concurrent scraping
        with self.redis.lock(f"scraping:{username}", timeout=300) as acquired:
            if not acquired:
                print(f"⏳ Skipping @{username} - already being scraped")
                result['error'] = "Already being scraped"
                return result

            try:
                # Check if first scrape
                is_first_scrape = self.db.is_first_scrape(tracked_account_id)
                result['is_first_scrape'] = is_first_scrape

                # Get Twitter user ID if not stored
                twitter_user_id = tracked_account.get('twitter_user_id')
                if not twitter_user_id:
                    twitter_user_id = self.twitter_api.get_user_id(username)
                    if not twitter_user_id:
                        raise Exception(f"Could not find Twitter user ID for @{username}")

                # Fetch following from cache or API
                print(f"📡 Fetching following list for @{username}...")
                cached_following = self.redis.get_cached_following_list(twitter_user_id)

                if cached_following and not is_first_scrape:
                    print(f"  ✓ Using cached data for @{username}")
                    current_following_list = cached_following
                else:
                    current_following_list = self.twitter_api.get_following(twitter_user_id)
                    self.redis.cache_following_list(twitter_user_id, current_following_list, ttl=3600)

                current_following_ids = {user['user_id'] for user in current_following_list}
                result['following_count'] = len(current_following_list)

                if is_first_scrape:
                    # Initial scrape - seed database
                    print(f"🌱 Initial scrape for @{username}. Seeding with {len(current_following_list)} accounts...")
                    self.db.add_new_follows(tracked_account_id, current_following_list)
                    result['new_follows'] = current_following_list
                    result['success'] = True

                    # Send notification
                    message = self.format_new_follows_message(username, current_following_list, is_initial=True)
                    self.send_telegram_message(tracked_account['telegram_chat_id'], message)

                else:
                    # Subsequent scrape - detect changes
                    previous_following_ids = self.db.get_current_following(tracked_account_id)

                    new_follow_ids = current_following_ids - previous_following_ids
                    unfollow_ids = previous_following_ids - current_following_ids

                    # Get details for new follows
                    new_follows = [
                        user for user in current_following_list
                        if user['user_id'] in new_follow_ids
                    ]

                    # Get details for unfollows
                    unfollows_details = []
                    if unfollow_ids:
                        unfollow_data = self.db.get_following_details(tracked_account_id, list(unfollow_ids))
                        unfollows_details = [
                            {
                                'user_id': user_id,
                                'username': data['username'],
                                'display_name': data['display_name']
                            }
                            for user_id, data in unfollow_data.items()
                        ]

                    result['new_follows'] = new_follows
                    result['unfollows'] = unfollows_details
                    result['success'] = True

                    # Update database
                    if new_follows:
                        print(f"➕ Found {len(new_follows)} new follows for @{username}")
                        self.db.add_new_follows(tracked_account_id, new_follows)

                        # Send notification
                        message = self.format_new_follows_message(username, new_follows, is_initial=False)
                        self.send_telegram_message(tracked_account['telegram_chat_id'], message)

                    if unfollows_details:
                        print(f"➖ Found {len(unfollows_details)} unfollows for @{username}")
                        self.db.mark_unfollows(tracked_account_id, list(unfollow_ids))

                        # Send notification (optional - uncomment if you want unfollow notifications)
                        # message = self.format_unfollow_message(username, unfollows_details)
                        # self.send_telegram_message(tracked_account['telegram_chat_id'], message)

                    if not new_follows and not unfollows_details:
                        print(f"✓ No changes for @{username}")

                    # Invalidate cache if changes
                    if new_follows or unfollows_details:
                        self.redis.invalidate_following_cache(twitter_user_id)

                # Update timestamps and history
                self.db.update_last_scraped(tracked_account_id)
                self.db.add_scrape_history(
                    tracked_account_id=tracked_account_id,
                    user_id=tracked_account['user_id'],
                    following_count=result['following_count'],
                    new_follows=len(result['new_follows']),
                    unfollows=len(result['unfollows']),
                    success=True
                )

                # Record stats in Redis
                self.redis.record_scrape_stat(
                    username,
                    len(result['new_follows']),
                    len(result['unfollows'])
                )

            except Exception as e:
                error_msg = str(e)
                print(f"❌ Error scraping @{username}: {error_msg}")
                result['error'] = error_msg

                # Record error
                self.db.add_scrape_history(
                    tracked_account_id=tracked_account_id,
                    user_id=tracked_account['user_id'],
                    following_count=0,
                    new_follows=0,
                    unfollows=0,
                    success=False,
                    error_message=error_msg
                )

                # Send error notification to user
                error_message = f"❌ <b>Error scraping @{username}</b>\n\n{error_msg}"
                self.send_telegram_message(tracked_account['telegram_chat_id'], error_message)

        return result

    def enqueue_all_active_accounts(self) -> int:
        """
        Add all active tracked accounts to the Redis queue
        Returns the number of tasks enqueued
        """
        tracked_accounts = self.db.get_all_active_tracked_accounts()

        if not tracked_accounts:
            print("📭 No active tracked accounts found.")
            return 0

        print(f"\n{'='*60}")
        print(f"📤 Enqueueing {len(tracked_accounts)} accounts to queue")
        print(f"{'='*60}\n")

        for account in tracked_accounts:
            username = account['twitter_username']
            self.redis.enqueue_scrape_task(username)
            print(f"  ✓ Enqueued @{username}")

        queue_size = self.redis.get_queue_size()
        print(f"\n📊 Total queue size: {queue_size} tasks")

        return len(tracked_accounts)

    def scrape_all_active_accounts(self, concurrent: bool = True) -> List[Dict]:
        """
        Scrape all active tracked accounts across all users
        """
        # Get all active tracked accounts
        tracked_accounts = self.db.get_all_active_tracked_accounts()

        if not tracked_accounts:
            print("📭 No active tracked accounts found.")
            return []

        print(f"\n{'='*60}")
        print(f"Starting scrape run at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"Processing {len(tracked_accounts)} tracked account(s)")
        print(f"Mode: {'Concurrent' if concurrent else 'Sequential'}")
        if concurrent:
            print(f"Max Workers: {self.max_workers}")
        print(f"{'='*60}\n")

        start_time = time.time()

        if concurrent and len(tracked_accounts) > 1:
            results = self._scrape_concurrent(tracked_accounts)
        else:
            results = self._scrape_sequential(tracked_accounts)

        elapsed_time = time.time() - start_time

        print(f"\n{'='*60}")
        print(f"Scrape run completed at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"Total time: {elapsed_time:.2f} seconds")
        print(f"{'='*60}\n")

        # Print summary
        successful = sum(1 for r in results if r['success'])
        print(f"Summary:")
        print(f"  ✓ Successful: {successful}/{len(results)}")

        return results

    def _scrape_sequential(self, tracked_accounts: List[Dict]) -> List[Dict]:
        """Scrape accounts sequentially"""
        results = []
        for account in tracked_accounts:
            result = self.scrape_tracked_account(account)
            results.append(result)
            time.sleep(2)  # Delay between accounts
        return results

    def _scrape_concurrent(self, tracked_accounts: List[Dict]) -> List[Dict]:
        """Scrape accounts concurrently"""
        results = []

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            future_to_account = {
                executor.submit(self.scrape_tracked_account, account): account
                for account in tracked_accounts
            }

            for future in as_completed(future_to_account):
                account = future_to_account[future]
                try:
                    result = future.result()
                    results.append(result)
                except Exception as e:
                    print(f"Exception processing @{account['twitter_username']}: {e}")
                    results.append({
                        'tracked_account_id': account['id'],
                        'user_id': account['user_id'],
                        'twitter_username': account['twitter_username'],
                        'success': False,
                        'error': str(e)
                    })

        return results
