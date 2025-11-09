#!/usr/bin/env python3
"""
Twitter Following Scraper
Main entry point for scheduled scraping of all users' tracked accounts
"""

import time
import schedule
from datetime import datetime
from scraper import TwitterScraper
import config


def run_scraper():
    """Main scraper function that runs on schedule"""
    scraper = TwitterScraper()
    scraper.scrape_all_active_accounts()


def enqueue_all():
    """Enqueue all active accounts to Redis queue"""
    print("Adding all tracked accounts to queue...")
    scraper = TwitterScraper()
    count = scraper.enqueue_all_active_accounts()
    print(f"\n✅ Enqueued {count} account(s) to the queue")
    print("💡 Start worker with: python worker.py")


def run_once():
    """Run the scraper once and exit"""
    print("Running scraper once...")
    run_scraper()
    print("\nScraper run complete. Exiting.")


def run_scheduled():
    """Run the scraper on a schedule"""
    interval_minutes = config.SCRAPE_INTERVAL_MINUTES

    print(f"\n{'='*60}")
    print("Twitter Following Scraper - Scheduled Mode")
    print(f"{'='*60}")
    print(f"Interval: Every {interval_minutes} minutes")
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*60}\n")

    # Schedule the scraper
    schedule.every(interval_minutes).minutes.do(run_scraper)

    # Run immediately on start
    print("Running initial scrape...")
    run_scraper()

    # Keep running scheduled tasks
    print(f"\nScheduler active. Next run in {interval_minutes} minutes...")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            schedule.run_pending()
            time.sleep(30)  # Check every 30 seconds
    except KeyboardInterrupt:
        print("\n\nStopping scraper...")
        print("Goodbye!")


def validate_config():
    """Validate configuration before running"""
    errors = []

    if not config.TWITTER_API_KEY:
        errors.append("TWITTER_API_KEY is not set")

    if not config.TELEGRAM_BOT_TOKEN:
        errors.append("TELEGRAM_BOT_TOKEN is not set")

    if not config.DB_NAME:
        errors.append("DB_NAME is not set")

    if not config.DB_USER:
        errors.append("DB_USER is not set")

    if not config.DB_PASSWORD:
        errors.append("DB_PASSWORD is not set")

    if not config.REDIS_HOST:
        errors.append("REDIS_HOST is not set")

    if errors:
        print("❌ Configuration errors found:\n")
        for error in errors:
            print(f"  • {error}")
        print("\nPlease check your .env file and ensure all required variables are set.")
        print("See .env.example for reference.")
        print("\n⚠️  REDIS IS REQUIRED - Make sure Redis is installed and running.")
        return False

    return True


if __name__ == "__main__":
    import sys

    print("\n" + "="*60)
    print("🐦 Twitter Following Scraper")
    print("="*60 + "\n")

    # Validate configuration
    if not validate_config():
        sys.exit(1)

    # Parse command line arguments
    if len(sys.argv) > 1:
        if sys.argv[1] == "once":
            run_once()
        elif sys.argv[1] == "schedule":
            run_scheduled()
        elif sys.argv[1] == "enqueue":
            enqueue_all()
        else:
            print("Usage:")
            print("  python main.py          - Run on schedule (default)")
            print("  python main.py once     - Run once and exit")
            print("  python main.py schedule - Run on schedule (explicit)")
            print("  python main.py enqueue  - Add all accounts to queue")
            print("\nQueue mode (recommended for production):")
            print("  1. python main.py enqueue    - Add tasks to queue")
            print("  2. python worker.py          - Start worker to process tasks")
            sys.exit(1)
    else:
        # Default to scheduled mode
        run_scheduled()
