#!/usr/bin/env python3
"""
Telegram Bot Command Handler
Allows users to interact with the scraper via Telegram commands
"""

from telegram import Update
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters
)
from database import MultiUserDatabase
from twitter_api import TwitterAPIClient
from redis_cache import RedisCache
import config
import logging

# Setup logging
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)


class TelegramBotCommands:
    """Telegram bot command handlers for multi-user scraper"""

    def __init__(self):
        self.db = MultiUserDatabase()
        self.twitter_api = TwitterAPIClient()
        self.redis = RedisCache()

    async def start_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /start command - welcome new users"""
        user = update.effective_user
        chat_id = str(update.effective_chat.id)

        # Register user
        db_user = self.db.get_or_create_user(
            telegram_chat_id=chat_id,
            telegram_username=user.username,
            telegram_first_name=user.first_name
        )

        welcome_message = f"""
👋 Welcome to Twitter Following Tracker, {user.first_name}!

I help you track when Twitter users follow new accounts.

📝 **Commands:**
/track @username - Start tracking a Twitter account
/untrack @username - Stop tracking an account
/list - Show all accounts you're tracking
/stats - View your usage statistics
/help - Show this help message

🎯 **Example:**
`/track elonmusk`
`/track @naval`

💡 **Note:** You can track up to {db_user['max_tracked_accounts']} accounts on the free plan.

Get started by tracking your first account! 🚀
"""
        await update.message.reply_text(welcome_message, parse_mode='Markdown')

    async def help_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /help command"""
        help_message = """
📚 **Available Commands:**

/track @username - Start tracking a Twitter account
  Example: `/track elonmusk` or `/track @naval`

/untrack @username - Stop tracking an account
  Example: `/untrack elonmusk`

/list - Show all accounts you're tracking

/stats - View your usage statistics

/help - Show this help message

💡 **How it works:**
1. Add accounts to track using /track
2. I'll check who they follow every hour
3. You'll get instant notifications when they follow someone new!

🔔 **Notifications:**
- ✅ New follows detected
- 👋 Unfollows detected (optional)
- 📊 Summary after each check
"""
        await update.message.reply_text(help_message, parse_mode='Markdown')

    async def track_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /track command - add account to tracking"""
        chat_id = str(update.effective_chat.id)
        user = self.db.get_or_create_user(
            telegram_chat_id=chat_id,
            telegram_username=update.effective_user.username,
            telegram_first_name=update.effective_user.first_name
        )

        # Check if username provided
        if not context.args or len(context.args) == 0:
            await update.message.reply_text(
                "❌ Please provide a Twitter username.\n"
                "Example: `/track elonmusk` or `/track @naval`",
                parse_mode='Markdown'
            )
            return

        twitter_username = context.args[0].lstrip('@').lower()

        # Check if already tracking
        existing = self.db.get_user_tracked_accounts(user['id'])
        if any(acc['twitter_username'] == twitter_username for acc in existing):
            await update.message.reply_text(
                f"ℹ️ You're already tracking @{twitter_username}"
            )
            return

        try:
            # Verify Twitter user exists and get user ID
            await update.message.reply_text(f"🔍 Checking if @{twitter_username} exists...")

            twitter_user_id = self.twitter_api.get_user_id(twitter_username)

            if not twitter_user_id:
                await update.message.reply_text(
                    f"❌ Twitter user @{twitter_username} not found.\n"
                    "Please check the username and try again."
                )
                return

            # Add to tracking
            tracked = self.db.add_tracked_account(
                user_id=user['id'],
                twitter_username=twitter_username,
                twitter_user_id=twitter_user_id
            )

            # Count current tracked accounts
            current_count = len(self.db.get_user_tracked_accounts(user['id']))

            # Enqueue immediate scrape task
            self.redis.enqueue_scrape_task(twitter_username)
            queue_size = self.redis.get_queue_size()

            await update.message.reply_text(
                f"✅ Now tracking @{twitter_username}!\n\n"
                f"📊 You're tracking {current_count}/{user['max_tracked_accounts']} accounts.\n\n"
                f"🔄 Initial scrape queued (queue position: {queue_size})\n"
                f"I'll notify you when @{twitter_username} follows someone new!"
            )

        except Exception as e:
            error_msg = str(e)
            if "Maximum tracked accounts limit" in error_msg:
                await update.message.reply_text(
                    f"❌ {error_msg}\n\n"
                    f"Use /untrack to remove an account first, or upgrade your plan."
                )
            else:
                logger.error(f"Error tracking {twitter_username}: {e}")
                await update.message.reply_text(
                    f"❌ Error: {error_msg}\n"
                    "Please try again later."
                )

    async def untrack_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /untrack command - remove account from tracking"""
        chat_id = str(update.effective_chat.id)
        user = self.db.get_user_by_chat_id(chat_id)

        if not user:
            await update.message.reply_text("❌ User not found. Use /start first.")
            return

        if not context.args or len(context.args) == 0:
            await update.message.reply_text(
                "❌ Please provide a Twitter username.\n"
                "Example: `/untrack elonmusk`",
                parse_mode='Markdown'
            )
            return

        twitter_username = context.args[0].lstrip('@').lower()

        # Remove from tracking
        removed = self.db.remove_tracked_account(user['id'], twitter_username)

        if removed:
            await update.message.reply_text(
                f"✅ Stopped tracking @{twitter_username}.\n"
                f"You won't receive notifications for this account anymore."
            )
        else:
            await update.message.reply_text(
                f"ℹ️ You're not tracking @{twitter_username}.\n"
                f"Use /list to see accounts you're tracking."
            )

    async def list_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /list command - show tracked accounts"""
        chat_id = str(update.effective_chat.id)
        user = self.db.get_user_by_chat_id(chat_id)

        if not user:
            await update.message.reply_text("❌ User not found. Use /start first.")
            return

        tracked_accounts = self.db.get_user_tracked_accounts(user['id'])

        if not tracked_accounts:
            await update.message.reply_text(
                "📭 You're not tracking any accounts yet.\n\n"
                "Use /track @username to start tracking someone!"
            )
            return

        # Build list message
        message = f"📋 **Your Tracked Accounts** ({len(tracked_accounts)}/{user['max_tracked_accounts']}):\n\n"

        for acc in tracked_accounts:
            last_scraped = acc['last_scraped_at']
            if last_scraped:
                last_scraped_str = last_scraped.strftime('%Y-%m-%d %H:%M')
                message += f"• @{acc['twitter_username']} (last checked: {last_scraped_str})\n"
            else:
                message += f"• @{acc['twitter_username']} (not checked yet)\n"

        message += f"\n💡 Use /untrack @username to stop tracking an account."

        await update.message.reply_text(message, parse_mode='Markdown')

    async def stats_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle /stats command - show user statistics"""
        chat_id = str(update.effective_chat.id)
        user = self.db.get_user_by_chat_id(chat_id)

        if not user:
            await update.message.reply_text("❌ User not found. Use /start first.")
            return

        stats = self.db.get_user_stats(user['id'])

        message = f"""
📊 **Your Statistics**

👤 Account: {user['telegram_first_name'] or 'User'}
📅 Member since: {user['created_at'].strftime('%Y-%m-%d')}

📋 Tracked accounts: {stats.get('tracked_accounts', 0)}/{user['max_tracked_accounts']}
🔄 Total scrapes: {stats.get('total_scrapes', 0)}
➕ New follows detected: {stats.get('total_new_follows', 0) or 0}
➖ Unfollows detected: {stats.get('total_unfollows', 0) or 0}
"""

        if stats.get('last_scrape'):
            message += f"⏰ Last check: {stats['last_scrape'].strftime('%Y-%m-%d %H:%M')}\n"

        message += f"\n💎 Plan: {user['plan_type'].upper()}"

        await update.message.reply_text(message, parse_mode='Markdown')

    async def error_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE):
        """Handle errors"""
        logger.error(f"Update {update} caused error {context.error}")

        if update and update.effective_message:
            await update.effective_message.reply_text(
                "❌ An error occurred. Please try again or contact support."
            )


def run_bot():
    """Start the Telegram bot"""
    print("🤖 Starting Telegram Bot...")

    bot_handler = TelegramBotCommands()

    # Build application
    app = ApplicationBuilder().token(config.TELEGRAM_BOT_TOKEN).build()

    # Add command handlers
    app.add_handler(CommandHandler("start", bot_handler.start_command))
    app.add_handler(CommandHandler("help", bot_handler.help_command))
    app.add_handler(CommandHandler("track", bot_handler.track_command))
    app.add_handler(CommandHandler("untrack", bot_handler.untrack_command))
    app.add_handler(CommandHandler("list", bot_handler.list_command))
    app.add_handler(CommandHandler("stats", bot_handler.stats_command))

    # Add error handler
    app.add_error_handler(bot_handler.error_handler)

    print("✅ Bot is running! Press Ctrl+C to stop.")
    print(f"📱 Users can interact at: https://t.me/{config.TELEGRAM_BOT_TOKEN.split(':')[0]}")

    # Start polling
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    run_bot()
