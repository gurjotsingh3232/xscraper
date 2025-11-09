#!/usr/bin/env python3
"""
Worker - Processes scraping tasks from Redis queue
This is a background worker that pulls tasks from the queue and processes them
Can run multiple instances for parallel processing
"""

import time
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from scraper import TwitterScraper
from redis_cache import RedisCache
import config


class ScrapeWorker:
    """
    Worker that processes scrape tasks from Redis queue
    """

    def __init__(self, num_threads: int = 1):
        self.scraper = TwitterScraper()
        self.redis = RedisCache()
        self.running = True
        self.num_threads = num_threads

    def process_single_task(self) -> bool:
        """
        Process one task from the queue

        Returns:
            True if a task was processed, False if queue was empty
        """
        task = self.redis.dequeue_scrape_task()

        if not task:
            return False

        username = task['username']
        task_timestamp = task.get('timestamp', 0)
        queued_for = time.time() - task_timestamp

        print(f"\n{'='*60}")
        print(f"📦 Processing task: @{username}")
        print(f"⏱️  Queued for: {queued_for:.1f} seconds")
        print(f"{'='*60}\n")

        try:
            # Get tracked account details from database
            tracked_account = self.scraper.db.get_tracked_account_by_username(username)

            if not tracked_account:
                print(f"❌ @{username} is not in tracked accounts (may have been removed)")
                return True

            if not tracked_account['is_active']:
                print(f"⏸️  @{username} is inactive, skipping")
                return True

            # Rate limiting check (optional, already handled in Twitter API client)
            # But we can add explicit queue-level rate limiting here
            rate_limit_key = "worker_scrape_rate"
            max_scrapes_per_minute = config.MAX_CONCURRENT_WORKERS * 2  # 2 per worker per minute

            if not self.redis.check_rate_limit(rate_limit_key, max_scrapes_per_minute, 60):
                print(f"⏳ Rate limit reached, waiting...")
                self.redis.wait_for_rate_limit(rate_limit_key, max_scrapes_per_minute, 60)

            # Process the scrape
            result = self.scraper.scrape_tracked_account(tracked_account)

            if result['success']:
                print(f"✅ Successfully scraped @{username}")
                if result['new_follows']:
                    print(f"   ➕ {len(result['new_follows'])} new follows")
                if result['unfollows']:
                    print(f"   ➖ {len(result['unfollows'])} unfollows")
            else:
                print(f"❌ Failed to scrape @{username}: {result.get('error')}")

        except Exception as e:
            print(f"❌ Exception processing @{username}: {e}")

        return True

    def _worker_thread(self, thread_id: int, idle_sleep_seconds: int):
        """
        Worker thread that continuously processes tasks

        Args:
            thread_id: ID of this thread
            idle_sleep_seconds: How long to sleep when queue is empty
        """
        print(f"  [Thread {thread_id}] Started")

        while self.running:
            processed = self.process_single_task()

            if processed:
                # Small delay between tasks
                time.sleep(2)
            else:
                # Queue is empty, sleep
                time.sleep(idle_sleep_seconds)

    def run_continuous(self, idle_sleep_seconds: int = 30):
        """
        Run worker in continuous mode - keeps processing tasks from queue

        Args:
            idle_sleep_seconds: How long to sleep when queue is empty
        """
        print("\n" + "="*60)
        print("🔄 Worker starting in CONTINUOUS mode")
        print("="*60)
        print(f"Threads: {self.num_threads}")
        print(f"Idle sleep: {idle_sleep_seconds} seconds")
        print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"Worker will process tasks as they arrive in the queue")
        print(f"Press Ctrl+C to stop")
        print("="*60 + "\n")

        if self.num_threads == 1:
            # Single-threaded mode (simple)
            try:
                while self.running:
                    queue_size = self.redis.get_queue_size()

                    if queue_size > 0:
                        print(f"📊 Queue size: {queue_size} task(s)")

                    # Process one task
                    processed = self.process_single_task()

                    if processed:
                        # Small delay between tasks to avoid overwhelming APIs
                        time.sleep(2)
                    else:
                        # Queue is empty, sleep longer
                        print(f"💤 Queue empty, sleeping for {idle_sleep_seconds} seconds...")
                        time.sleep(idle_sleep_seconds)

            except KeyboardInterrupt:
                print("\n\n⏹️  Worker stopping...")
                print("Goodbye!")
                self.running = False
        else:
            # Multi-threaded mode
            try:
                with ThreadPoolExecutor(max_workers=self.num_threads) as executor:
                    # Start all worker threads
                    futures = [
                        executor.submit(self._worker_thread, i+1, idle_sleep_seconds)
                        for i in range(self.num_threads)
                    ]

                    # Monitor queue size periodically
                    while self.running:
                        time.sleep(30)
                        queue_size = self.redis.get_queue_size()
                        if queue_size > 0:
                            print(f"📊 Queue size: {queue_size} task(s) | {self.num_threads} threads active")

            except KeyboardInterrupt:
                print("\n\n⏹️  Worker stopping...")
                print("Goodbye!")
                self.running = False

    def run_until_empty(self):
        """
        Process all tasks in queue then exit
        Useful for batch processing
        """
        print("\n" + "="*60)
        print("⚡ Worker starting in BATCH mode")
        print("="*60)
        print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"Will process all tasks then exit")
        print("="*60 + "\n")

        queue_size = self.redis.get_queue_size()
        print(f"📊 Initial queue size: {queue_size} task(s)\n")

        tasks_processed = 0

        while True:
            processed = self.process_single_task()

            if not processed:
                # Queue is empty
                break

            tasks_processed += 1
            time.sleep(2)  # Delay between tasks

        print("\n" + "="*60)
        print(f"✅ Batch complete!")
        print(f"Tasks processed: {tasks_processed}")
        print(f"Finished at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print("="*60 + "\n")


def validate_config():
    """Validate configuration before running"""
    errors = []

    if not config.TWITTER_API_KEY:
        errors.append("TWITTER_API_KEY is not set")

    if not config.TELEGRAM_BOT_TOKEN:
        errors.append("TELEGRAM_BOT_TOKEN is not set")

    if not config.REDIS_HOST:
        errors.append("REDIS_HOST is not set")

    if errors:
        print("❌ Configuration errors found:\n")
        for error in errors:
            print(f"  • {error}")
        print("\nPlease check your .env file.")
        return False

    return True


if __name__ == "__main__":
    import sys

    # Validate configuration
    if not validate_config():
        sys.exit(1)

    # Parse command line arguments
    num_threads = 1
    mode = "continuous"

    if len(sys.argv) > 1:
        # First arg: mode
        mode = sys.argv[1]

        # Second arg: number of threads (optional)
        if len(sys.argv) > 2:
            try:
                num_threads = int(sys.argv[2])
                if num_threads < 1:
                    print("❌ Number of threads must be >= 1")
                    sys.exit(1)
            except ValueError:
                print("❌ Invalid number of threads")
                sys.exit(1)

    if mode not in ["continuous", "batch"]:
        print("Usage:")
        print("  python worker.py                    - Run continuously with 1 thread (default)")
        print("  python worker.py continuous         - Run continuously with 1 thread")
        print("  python worker.py continuous 4       - Run continuously with 4 threads")
        print("  python worker.py batch              - Process all tasks then exit")
        print("  python worker.py batch 4            - Process all tasks with 4 threads then exit")
        print("\nRecommended configurations:")
        print("  • Single machine: python worker.py continuous 4")
        print("  • Multiple machines: python worker.py continuous 2 (on each machine)")
        sys.exit(1)

    worker = ScrapeWorker(num_threads=num_threads)

    if mode == "continuous":
        worker.run_continuous(idle_sleep_seconds=30)
    elif mode == "batch":
        worker.run_until_empty()
