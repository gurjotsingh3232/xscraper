import psycopg2
from psycopg2 import pool
from psycopg2.extras import RealDictCursor
from datetime import datetime
from typing import List, Set, Optional, Dict
from contextlib import contextmanager
import config


class MultiUserDatabase:
    """
    Multi-user database supporting multiple Telegram users
    Each user can track their own set of Twitter accounts
    """

    def __init__(self):
        """Initialize PostgreSQL connection pool"""
        self.connection_pool = psycopg2.pool.ThreadedConnectionPool(
            minconn=1,
            maxconn=20,
            host=config.DB_HOST,
            port=config.DB_PORT,
            database=config.DB_NAME,
            user=config.DB_USER,
            password=config.DB_PASSWORD
        )
        self.init_database()

    @contextmanager
    def get_connection(self):
        """Context manager for database connections from pool"""
        conn = self.connection_pool.getconn()
        try:
            yield conn
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            self.connection_pool.putconn(conn)

    def init_database(self):
        """Initialize multi-user database schema"""
        with self.get_connection() as conn:
            cursor = conn.cursor()

            # Users table - Telegram users who use the service
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS users (
                    id SERIAL PRIMARY KEY,
                    telegram_chat_id TEXT UNIQUE NOT NULL,
                    telegram_username TEXT,
                    telegram_first_name TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_active_at TIMESTAMP,
                    is_active BOOLEAN DEFAULT TRUE,
                    max_tracked_accounts INTEGER DEFAULT 10,
                    plan_type TEXT DEFAULT 'free'
                )
            ''')

            # Twitter accounts being tracked (per user)
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS user_tracked_accounts (
                    id SERIAL PRIMARY KEY,
                    user_id INTEGER NOT NULL,
                    twitter_username TEXT NOT NULL,
                    twitter_user_id TEXT,
                    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active BOOLEAN DEFAULT TRUE,
                    last_scraped_at TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE,
                    UNIQUE(user_id, twitter_username)
                )
            ''')

            # Following relationships (who each tracked account follows)
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS following (
                    id SERIAL PRIMARY KEY,
                    tracked_account_id INTEGER NOT NULL,
                    followed_user_id TEXT NOT NULL,
                    followed_username TEXT NOT NULL,
                    followed_display_name TEXT,
                    first_seen_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    is_active BOOLEAN DEFAULT TRUE,
                    unfollowed_at TIMESTAMP,
                    FOREIGN KEY (tracked_account_id) REFERENCES user_tracked_accounts(id) ON DELETE CASCADE,
                    UNIQUE(tracked_account_id, followed_user_id)
                )
            ''')

            # Scrape history
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS scrape_history (
                    id SERIAL PRIMARY KEY,
                    tracked_account_id INTEGER NOT NULL,
                    user_id INTEGER NOT NULL,
                    scrape_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    following_count INTEGER,
                    new_follows_count INTEGER DEFAULT 0,
                    unfollows_count INTEGER DEFAULT 0,
                    success BOOLEAN DEFAULT TRUE,
                    error_message TEXT,
                    FOREIGN KEY (tracked_account_id) REFERENCES user_tracked_accounts(id) ON DELETE CASCADE,
                    FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE CASCADE
                )
            ''')

            # Indices for performance
            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_users_telegram_chat_id
                ON users(telegram_chat_id)
            ''')

            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_tracked_accounts_user_id
                ON user_tracked_accounts(user_id, is_active)
            ''')

            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_following_tracked_account
                ON following(tracked_account_id, is_active)
            ''')

            cursor.execute('''
                CREATE INDEX IF NOT EXISTS idx_scrape_history_user_id
                ON scrape_history(user_id, scrape_time)
            ''')

    # ==================== USER MANAGEMENT ====================

    def get_or_create_user(self, telegram_chat_id: str, telegram_username: str = None,
                          telegram_first_name: str = None) -> Dict:
        """Get existing user or create new one"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)

            # Try to get existing user
            cursor.execute('''
                SELECT * FROM users WHERE telegram_chat_id = %s
            ''', (telegram_chat_id,))

            user = cursor.fetchone()

            if user:
                # Update last active
                cursor.execute('''
                    UPDATE users SET last_active_at = CURRENT_TIMESTAMP
                    WHERE telegram_chat_id = %s
                ''', (telegram_chat_id,))
                return dict(user)

            # Create new user
            cursor.execute('''
                INSERT INTO users (telegram_chat_id, telegram_username, telegram_first_name)
                VALUES (%s, %s, %s)
                RETURNING *
            ''', (telegram_chat_id, telegram_username, telegram_first_name))

            return dict(cursor.fetchone())

    def get_user_by_chat_id(self, telegram_chat_id: str) -> Optional[Dict]:
        """Get user by Telegram chat ID"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute('SELECT * FROM users WHERE telegram_chat_id = %s', (telegram_chat_id,))
            row = cursor.fetchone()
            return dict(row) if row else None

    def get_all_active_users(self) -> List[Dict]:
        """Get all active users"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute('SELECT * FROM users WHERE is_active = TRUE')
            return [dict(row) for row in cursor.fetchall()]

    # ==================== TRACKED ACCOUNTS MANAGEMENT ====================

    def add_tracked_account(self, user_id: int, twitter_username: str,
                           twitter_user_id: str = None) -> Dict:
        """Add a Twitter account to track for a user"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)

            # Check user's limit
            cursor.execute('''
                SELECT COUNT(*) as count, max_tracked_accounts
                FROM user_tracked_accounts
                JOIN users ON users.id = %s
                WHERE user_id = %s AND is_active = TRUE
                GROUP BY max_tracked_accounts
            ''', (user_id, user_id))

            result = cursor.fetchone()
            if result and result['count'] >= result['max_tracked_accounts']:
                raise Exception(f"Maximum tracked accounts limit reached ({result['max_tracked_accounts']})")

            # Add account
            cursor.execute('''
                INSERT INTO user_tracked_accounts (user_id, twitter_username, twitter_user_id, is_active)
                VALUES (%s, %s, %s, TRUE)
                ON CONFLICT (user_id, twitter_username)
                DO UPDATE SET is_active = TRUE, added_at = CURRENT_TIMESTAMP
                RETURNING *
            ''', (user_id, twitter_username.lstrip('@'), twitter_user_id))

            return dict(cursor.fetchone())

    def remove_tracked_account(self, user_id: int, twitter_username: str) -> bool:
        """Remove a tracked account for a user"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE user_tracked_accounts
                SET is_active = FALSE
                WHERE user_id = %s AND twitter_username = %s
            ''', (user_id, twitter_username.lstrip('@')))
            return cursor.rowcount > 0

    def get_user_tracked_accounts(self, user_id: int, active_only: bool = True) -> List[Dict]:
        """Get all tracked accounts for a user"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)

            if active_only:
                cursor.execute('''
                    SELECT * FROM user_tracked_accounts
                    WHERE user_id = %s AND is_active = TRUE
                    ORDER BY added_at DESC
                ''', (user_id,))
            else:
                cursor.execute('''
                    SELECT * FROM user_tracked_accounts
                    WHERE user_id = %s
                    ORDER BY added_at DESC
                ''', (user_id,))

            return [dict(row) for row in cursor.fetchall()]

    def get_tracked_account_by_id(self, tracked_account_id: int) -> Optional[Dict]:
        """Get tracked account by ID"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute('SELECT * FROM user_tracked_accounts WHERE id = %s', (tracked_account_id,))
            row = cursor.fetchone()
            return dict(row) if row else None

    def get_tracked_account_by_username(self, twitter_username: str) -> Optional[Dict]:
        """Get tracked account by Twitter username (returns first match with chat_id)"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute('''
                SELECT ta.*, u.telegram_chat_id
                FROM user_tracked_accounts ta
                JOIN users u ON u.id = ta.user_id
                WHERE ta.twitter_username = %s
                LIMIT 1
            ''', (twitter_username.lower(),))
            row = cursor.fetchone()
            return dict(row) if row else None

    def get_all_active_tracked_accounts(self) -> List[Dict]:
        """Get all active tracked accounts across all users"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute('''
                SELECT ta.*, u.telegram_chat_id
                FROM user_tracked_accounts ta
                JOIN users u ON u.id = ta.user_id
                WHERE ta.is_active = TRUE AND u.is_active = TRUE
                ORDER BY ta.last_scraped_at ASC NULLS FIRST
            ''')
            return [dict(row) for row in cursor.fetchall()]

    # ==================== FOLLOWING MANAGEMENT ====================

    def get_current_following(self, tracked_account_id: int) -> Set[str]:
        """Get current active following for a tracked account"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT followed_user_id FROM following
                WHERE tracked_account_id = %s AND is_active = TRUE
            ''', (tracked_account_id,))
            return {row[0] for row in cursor.fetchall()}

    def get_following_details(self, tracked_account_id: int, user_ids: List[str]) -> Dict:
        """Get details of followed users"""
        if not user_ids:
            return {}

        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute('''
                SELECT followed_user_id, followed_username, followed_display_name
                FROM following
                WHERE tracked_account_id = %s AND followed_user_id = ANY(%s)
            ''', (tracked_account_id, user_ids))

            return {
                row['followed_user_id']: {
                    'username': row['followed_username'],
                    'display_name': row['followed_display_name']
                }
                for row in cursor.fetchall()
            }

    def add_new_follows(self, tracked_account_id: int, follows: List[dict]) -> int:
        """Add new following relationships"""
        if not follows:
            return 0

        with self.get_connection() as conn:
            cursor = conn.cursor()

            values = [
                (tracked_account_id, follow['user_id'], follow['username'],
                 follow.get('display_name', ''))
                for follow in follows
            ]

            cursor.executemany('''
                INSERT INTO following
                (tracked_account_id, followed_user_id, followed_username, followed_display_name, is_active, first_seen_at)
                VALUES (%s, %s, %s, %s, TRUE, CURRENT_TIMESTAMP)
                ON CONFLICT (tracked_account_id, followed_user_id)
                DO UPDATE SET
                    is_active = TRUE,
                    followed_username = EXCLUDED.followed_username,
                    followed_display_name = EXCLUDED.followed_display_name
            ''', values)

            return cursor.rowcount

    def mark_unfollows(self, tracked_account_id: int, unfollowed_ids: List[str]) -> int:
        """Mark users as unfollowed"""
        if not unfollowed_ids:
            return 0

        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE following
                SET is_active = FALSE, unfollowed_at = CURRENT_TIMESTAMP
                WHERE tracked_account_id = %s
                AND followed_user_id = ANY(%s)
                AND is_active = TRUE
            ''', (tracked_account_id, unfollowed_ids))

            return cursor.rowcount

    def update_last_scraped(self, tracked_account_id: int):
        """Update last scraped timestamp"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                UPDATE user_tracked_accounts
                SET last_scraped_at = CURRENT_TIMESTAMP
                WHERE id = %s
            ''', (tracked_account_id,))

    # ==================== SCRAPE HISTORY ====================

    def add_scrape_history(self, tracked_account_id: int, user_id: int,
                          following_count: int, new_follows: int, unfollows: int,
                          success: bool = True, error_message: str = None):
        """Add scrape history entry"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                INSERT INTO scrape_history
                (tracked_account_id, user_id, following_count, new_follows_count, unfollows_count, success, error_message)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            ''', (tracked_account_id, user_id, following_count, new_follows, unfollows, success, error_message))

    def is_first_scrape(self, tracked_account_id: int) -> bool:
        """Check if this is the first scrape for a tracked account"""
        with self.get_connection() as conn:
            cursor = conn.cursor()
            cursor.execute('''
                SELECT COUNT(*) FROM scrape_history
                WHERE tracked_account_id = %s AND success = TRUE
            ''', (tracked_account_id,))
            return cursor.fetchone()[0] == 0

    def get_user_stats(self, user_id: int) -> Dict:
        """Get statistics for a user"""
        with self.get_connection() as conn:
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute('''
                SELECT
                    COUNT(DISTINCT ta.id) as tracked_accounts,
                    COUNT(sh.id) as total_scrapes,
                    SUM(sh.new_follows_count) as total_new_follows,
                    SUM(sh.unfollows_count) as total_unfollows,
                    MAX(sh.scrape_time) as last_scrape
                FROM users u
                LEFT JOIN user_tracked_accounts ta ON ta.user_id = u.id AND ta.is_active = TRUE
                LEFT JOIN scrape_history sh ON sh.user_id = u.id
                WHERE u.id = %s
                GROUP BY u.id
            ''', (user_id,))

            result = cursor.fetchone()
            return dict(result) if result else {}

    def close_pool(self):
        """Close all connections in the pool"""
        if self.connection_pool:
            self.connection_pool.closeall()
