#!/usr/bin/env python3
"""
enterprise_reddit_bot.py

Enterprise-Level Reddit Automation Bot:
✅ Multi-account posting system (24 accounts)
✅ Cross-account engagement (upvotes, comments)
✅ Intelligent rate limit management per account
✅ Real-time x-ratelimit header monitoring
✅ Smart cooldown mechanisms
✅ Account rotation and load balancing
✅ Subreddit coverage across all configured subreddits
✅ Comprehensive logging and monitoring
✅ Fault tolerance and auto-recovery
"""

import os
import json
import asyncio
import aiohttp
import asyncpraw
from asyncprawcore import Requestor
from asyncprawcore.exceptions import ResponseException, RequestException
from datetime import datetime, timedelta
from typing import List, Dict, Optional, Any
import random
import time
import logging
import re
from dataclasses import dataclass, asdict
from collections import deque

# Import tracker for zero-API-call data storage
from bot_data_tracker import get_tracker

# Configuration
ACCOUNTS_FILE = "envActive"
CONFIG_FILE = "scraping_config.json"
BOT_TRACKING_FILE = "bot_tracking.json"
CONTENT_FILE = "bot_content.json"  # Store content templates

# Rate Limiting
RATE_LIMIT_WARNING = 100  # Slow down when remaining <= 100
RATE_LIMIT_CRITICAL = 50  # Pause when remaining <= 50
MIN_DELAY_BETWEEN_ACTIONS = 10  # Minimum 10 seconds between actions
MAX_DELAY_BETWEEN_ACTIONS = 30  # Maximum 30 seconds between actions
COOLDOWN_AFTER_ACTION = 15  # Cooldown after posting/commenting

# Engagement Settings
UPVOTE_PROBABILITY = 0.7  # 70% chance to upvote
COMMENT_PROBABILITY = 0.4  # 40% chance to comment
CROSS_ACCOUNT_ENGAGEMENT = True  # Enable cross-account engagement

# Posting Settings
POSTS_PER_ACCOUNT_PER_HOUR = 0  # DISABLED - Only commenting to build karma
COMMENTS_PER_ACCOUNT_PER_HOUR = 10  # Increased for karma building
COMMENT_ON_REAL_POSTS = True  # Comment on actual subreddit posts, not just bot posts

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('enterprise_bot.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


@dataclass
class Account:
    """Reddit account with credentials"""
    client_id: str
    client_secret: str
    username: str
    password: str
    proxy_url: str
    
    def to_dict(self) -> Dict[str, str]:
        return asdict(self)


@dataclass
class RateLimitStatus:
    """Rate limit tracking for an account"""
    remaining: float = 600
    reset_time: float = 0
    last_update: float = 0
    used: float = 0
    
    def to_dict(self) -> Dict:
        return {
            "remaining": self.remaining,
            "reset_in_seconds": max(0, self.reset_time - time.time()),
            "last_update": datetime.fromtimestamp(self.last_update).isoformat() if self.last_update else None,
            "used": self.used
        }


@dataclass
class AccountStats:
    """Statistics for an account"""
    username: str
    total_posts: int = 0
    total_comments: int = 0
    total_upvotes: int = 0
    total_downvotes: int = 0
    errors: int = 0
    last_action_time: float = 0
    last_post_time: float = 0
    last_comment_time: float = 0
    status: str = "active"  # active, cooldown, rate_limited, error
    rate_limit_until: float = 0  # Unix timestamp when rate limit expires
    
    def to_dict(self) -> Dict:
        return {
            "username": self.username,
            "total_posts": self.total_posts,
            "total_comments": self.total_comments,
            "total_upvotes": self.total_upvotes,
            "total_downvotes": self.total_downvotes,
            "errors": self.errors,
            "last_action": datetime.fromtimestamp(self.last_action_time).isoformat() if self.last_action_time else None,
            "status": self.status,
            "posts_last_hour": self.get_posts_last_hour(),
            "comments_last_hour": self.get_comments_last_hour()
        }
    
    def get_posts_last_hour(self) -> int:
        """Calculate posts in last hour"""
        if not self.last_post_time:
            return 0
        if time.time() - self.last_post_time < 3600:
            return self.total_posts
        return 0
    
    def get_comments_last_hour(self) -> int:
        """Calculate comments in last hour"""
        if not self.last_comment_time:
            return 0
        if time.time() - self.last_comment_time < 3600:
            return self.total_comments
        return 0


class TrackingRequestor(Requestor):
    """Custom requestor that tracks rate limits"""
    
    def __init__(self, account_name: str, rate_status: RateLimitStatus, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.account_name = account_name
        self.rate_status = rate_status
    
    async def request(self, *args, **kwargs):
        response = await super().request(*args, **kwargs)
        headers = response.headers
        
        if "x-ratelimit-remaining" in headers:
            self.rate_status.remaining = float(headers.get("x-ratelimit-remaining", 0))
            self.rate_status.reset_time = time.time() + float(headers.get("x-ratelimit-reset", 0))
            self.rate_status.used = float(headers.get("x-ratelimit-used", 0))
            self.rate_status.last_update = time.time()
            
            logger.debug(
                f"[RATE {self.account_name}] remaining={self.rate_status.remaining:.1f}, "
                f"resets_in={self.rate_status.reset_time - time.time():.1f}s"
            )
        
        return response


class BotAccount:
    """Represents a bot account with Reddit client and tracking"""
    
    def __init__(self, account: Account, subreddits: List[str]):
        self.account = account
        self.subreddits = subreddits
        self.reddit: Optional[asyncpraw.Reddit] = None
        self.session: Optional[aiohttp.ClientSession] = None
        self.rate_status = RateLimitStatus()
        self.stats = AccountStats(username=account.username)
        self.action_history = deque(maxlen=100)  # Keep last 100 actions
        
    async def initialize(self):
        """Initialize Reddit client with proxy"""
        try:
            # Setup proxy
            proxy_url, proxy_auth = None, None
            if self.account.proxy_url:
                try:
                    proxy_clean = self.account.proxy_url.replace("http://", "").replace("https://", "")
                    parts = proxy_clean.split("@")
                    if len(parts) == 2:
                        user_pass = parts[0].split(":")
                        host_port = parts[1]
                        proxy_url = f"http://{host_port}"
                        proxy_auth = aiohttp.BasicAuth(user_pass[0], user_pass[1])
                except Exception as e:
                    logger.warning(f"[{self.account.username}] Proxy parse error: {e}")
            
            # Create session
            timeout = aiohttp.ClientTimeout(total=120)
            conn = aiohttp.TCPConnector(ssl=False)
            self.session = aiohttp.ClientSession(timeout=timeout, connector=conn)
            
            if proxy_url:
                original_request = self.session._request
                async def proxy_request(method, url, **kwargs):
                    kwargs["proxy"] = proxy_url
                    kwargs["proxy_auth"] = proxy_auth
                    return await original_request(method, url, **kwargs)
                self.session._request = proxy_request
            
            # Create requestor
            requestor = TrackingRequestor(
                self.account.username,
                self.rate_status,
                session=self.session,
                user_agent=f"EnterpriseBot/1.0 by {self.account.username}"
            )
            
            # Create Reddit client
            self.reddit = asyncpraw.Reddit(
                client_id=self.account.client_id,
                client_secret=self.account.client_secret,
                username=self.account.username,
                password=self.account.password,
                user_agent=f"EnterpriseBot/1.0 by {self.account.username}",
                requestor_class=lambda *a, **kw: requestor
            )
            
            logger.info(f"[{self.account.username}] Initialized successfully")
            return True
            
        except Exception as e:
            logger.error(f"[{self.account.username}] Initialization failed: {e}")
            self.stats.status = "error"
            self.stats.errors += 1
            return False
    
    async def close(self):
        """Close connections"""
        if self.reddit:
            await self.reddit.close()
        if self.session:
            await self.session.close()
    
    def should_wait_rate_limit(self) -> tuple[bool, float]:
        """Check if we should wait due to rate limits"""
        if self.rate_status.remaining <= RATE_LIMIT_CRITICAL:
            wait_time = max(60, self.rate_status.reset_time - time.time())
            self.stats.status = "rate_limited"
            logger.warning(
                f"[{self.account.username}] CRITICAL rate limit: {self.rate_status.remaining:.1f} remaining, "
                f"waiting {wait_time:.1f}s"
            )
            return True, wait_time
        
        if self.rate_status.remaining <= RATE_LIMIT_WARNING:
            wait_time = random.uniform(15, 25)
            logger.warning(
                f"[{self.account.username}] Rate limit warning: {self.rate_status.remaining:.1f} remaining, "
                f"slowing down"
            )
            return True, wait_time
        
        return False, 0
    
    def can_post(self) -> bool:
        """Check if account can post (rate limiting)"""
        if self.stats.get_posts_last_hour() >= POSTS_PER_ACCOUNT_PER_HOUR:
            return False
        if self.stats.last_action_time and time.time() - self.stats.last_action_time < MIN_DELAY_BETWEEN_ACTIONS:
            return False
        return True
    
    def can_comment(self) -> bool:
        """Check if account can comment (rate limiting)"""
        # Check if account is still rate-limited from a previous error
        if self.stats.rate_limit_until > 0 and time.time() < self.stats.rate_limit_until:
            remaining = self.stats.rate_limit_until - time.time()
            logger.debug(f"[{self.account.username}] Still rate-limited for {remaining:.0f}s")
            return False
        elif self.stats.rate_limit_until > 0 and time.time() >= self.stats.rate_limit_until:
            # Rate limit expired, reset status
            self.stats.rate_limit_until = 0
            self.stats.status = "active"
            logger.info(f"[{self.account.username}] ✅ Rate limit expired, account available again")
        
        if self.stats.get_comments_last_hour() >= COMMENTS_PER_ACCOUNT_PER_HOUR:
            return False
        if self.stats.last_action_time and time.time() - self.stats.last_action_time < MIN_DELAY_BETWEEN_ACTIONS:
            return False
        return True
    
    def parse_ratelimit_wait_time(self, error_message: str) -> int:
        """Parse wait time from Reddit's RATELIMIT error message
        
        Example: "Looks like you've been doing that a lot. Take a break for 9 minutes before trying again."
        Returns: wait time in seconds
        """
        try:
            # Try to find "X minute" or "X minutes"
            match = re.search(r'(\d+)\s+minute', error_message, re.IGNORECASE)
            if match:
                minutes = int(match.group(1))
                return minutes * 60
            
            # Try to find "X second" or "X seconds"
            match = re.search(r'(\d+)\s+second', error_message, re.IGNORECASE)
            if match:
                seconds = int(match.group(1))
                return seconds
            
            # Default to 10 minutes if we can't parse
            logger.warning(f"[{self.account.username}] Could not parse rate limit time from: {error_message}")
            return 600  # 10 minutes default
            
        except Exception as e:
            logger.error(f"[{self.account.username}] Error parsing rate limit: {e}")
            return 600  # 10 minutes default
    
    async def submit_post(self, subreddit_name: str, title: str, content: str, is_selftext: bool = True):
        """Submit a post to a subreddit"""
        try:
            # Check rate limits
            should_wait, wait_time = self.should_wait_rate_limit()
            if should_wait:
                await asyncio.sleep(wait_time)
            
            if not self.can_post():
                logger.debug(f"[{self.account.username}] Cannot post yet (rate limiting)")
                return None
            
            subreddit = await self.reddit.subreddit(subreddit_name)
            
            if is_selftext:
                submission = await subreddit.submit(title, selftext=content)
            else:
                submission = await subreddit.submit(title, url=content)
            
            self.stats.total_posts += 1
            self.stats.last_post_time = time.time()
            self.stats.last_action_time = time.time()
            self.stats.status = "active"
            
            self.action_history.append({
                "type": "post",
                "subreddit": subreddit_name,
                "post_id": submission.id,
                "timestamp": time.time()
            })
            
            # Track in database - ZERO ADDITIONAL API CALLS
            try:
                tracker = get_tracker()
                tracker.track_post(
                    post_id=submission.id,
                    username=self.account.username,
                    subreddit=subreddit_name,
                    title=title,
                    body=content,
                    url=f"https://reddit.com/r/{subreddit_name}/comments/{submission.id}",
                    created_at=datetime.utcnow(),
                    score=1,
                    num_comments=0
                )
            except Exception as e:
                logger.warning(f"[TRACKER] Failed to track post: {e}")
            
            logger.info(
                f"[{self.account.username}] ✅ Posted to r/{subreddit_name}: '{title[:50]}...' "
                f"(ID: {submission.id})"
            )
            
            return submission
            
        except ResponseException as e:
            self.stats.errors += 1
            if hasattr(e, 'response') and e.response.status == 429:
                logger.error(f"[{self.account.username}] 429 rate limit on posting")
                self.stats.status = "rate_limited"
            else:
                logger.error(f"[{self.account.username}] Post error: {e}")
                self.stats.status = "error"
            return None
        except Exception as e:
            self.stats.errors += 1
            logger.error(f"[{self.account.username}] Unexpected post error: {e}")
            self.stats.status = "error"
            return None
    
    async def comment_on_submission(self, submission_id: str, comment_text: str):
        """Comment on a submission"""
        try:
            # Check rate limits
            should_wait, wait_time = self.should_wait_rate_limit()
            if should_wait:
                await asyncio.sleep(wait_time)
            
            if not self.can_comment():
                logger.debug(f"[{self.account.username}] Cannot comment yet (rate limiting)")
                return None
            
            submission = await self.reddit.submission(id=submission_id)
            comment = await submission.reply(comment_text)
            
            self.stats.total_comments += 1
            self.stats.last_comment_time = time.time()
            self.stats.last_action_time = time.time()
            self.stats.status = "active"
            
            self.action_history.append({
                "type": "comment",
                "submission_id": submission_id,
                "comment_id": comment.id,
                "timestamp": time.time()
            })
            
            # Track in database - ZERO ADDITIONAL API CALLS
            try:
                tracker = get_tracker()
                # Get subreddit from submission (already loaded, no extra API call)
                subreddit_name = submission.subreddit.display_name
                tracker.track_comment(
                    comment_id=comment.id,
                    username=self.account.username,
                    subreddit=subreddit_name,
                    body=comment_text,
                    url=f"https://reddit.com{comment.permalink}",
                    parent_id=submission_id,
                    created_at=datetime.utcnow(),
                    score=1
                )
            except Exception as e:
                logger.warning(f"[TRACKER] Failed to track comment: {e}")
            
            logger.info(
                f"[{self.account.username}] ✅ Commented on {submission_id}: '{comment_text[:50]}...'"
            )
            
            return comment
            
        except ResponseException as e:
            self.stats.errors += 1
            error_message = str(e)
            
            # Check if it's a RATELIMIT error (the "take a break for X minutes" message)
            if "RATELIMIT" in error_message or "doing that a lot" in error_message.lower():
                wait_seconds = self.parse_ratelimit_wait_time(error_message)
                self.stats.rate_limit_until = time.time() + wait_seconds
                self.stats.status = "rate_limited"
                
                logger.error(
                    f"❌ [{self.account.username}] Comment failed: RATELIMIT - "
                    f"Account will be unavailable for {wait_seconds//60}m {wait_seconds%60}s. "
                    f"Will automatically rotate to another account. "
                    f"Error: {error_message[:100]}"
                )
            elif hasattr(e, 'response') and e.response.status == 429:
                logger.error(f"[{self.account.username}] 429 rate limit on commenting")
                self.stats.status = "rate_limited"
                # Set a default 10 minute cooldown for 429 errors
                self.stats.rate_limit_until = time.time() + 600
            else:
                logger.error(f"[{self.account.username}] Comment error: {e}")
                self.stats.status = "error"
            return None
        except Exception as e:
            self.stats.errors += 1
            logger.error(f"[{self.account.username}] Unexpected comment error: {e}")
            self.stats.status = "error"
            return None
    
    async def upvote_submission(self, submission_id: str):
        """Upvote a submission"""
        try:
            # Check rate limits
            should_wait, wait_time = self.should_wait_rate_limit()
            if should_wait:
                await asyncio.sleep(wait_time)
            
            submission = await self.reddit.submission(id=submission_id)
            await submission.upvote()
            
            self.stats.total_upvotes += 1
            self.stats.last_action_time = time.time()
            
            self.action_history.append({
                "type": "upvote",
                "submission_id": submission_id,
                "timestamp": time.time()
            })
            
            logger.info(f"[{self.account.username}] 👍 Upvoted {submission_id}")
            return True
            
        except Exception as e:
            self.stats.errors += 1
            logger.error(f"[{self.account.username}] Upvote error: {e}")
            return False


class EnterpriseBotManager:
    """Manages all bot accounts and coordinates actions"""
    
    def __init__(self):
        self.bot_accounts: List[BotAccount] = []
        self.subreddits: List[str] = []
        self.content_templates: Dict[str, List[str]] = {}
        self.shutdown_flag = False
        self.tracking_data = {
            "manager_start_time": datetime.now().isoformat(),
            "total_posts": 0,
            "total_comments": 0,
            "total_upvotes": 0,
            "total_errors": 0
        }
    
    def load_accounts(self) -> List[Account]:
        """Load all accounts from envActive"""
        accounts = []
        
        try:
            with open(ACCOUNTS_FILE, 'r') as f:
                lines = f.readlines()
            
            current_account = {}
            for line in lines:
                line = line.strip()
                if not line or line.startswith('#'):
                    continue
                
                parts = line.split('\t')
                if len(parts) == 2:
                    key = parts[0].strip()
                    value = parts[1].strip().strip('"')
                    current_account[key] = value
                    
                    if len(current_account) == 5:
                        accounts.append(Account(**current_account))
                        current_account = {}
            
            logger.info(f"[CONFIG] Loaded {len(accounts)} accounts from {ACCOUNTS_FILE}")
            return accounts
            
        except Exception as e:
            logger.error(f"[CONFIG] Error loading accounts: {e}")
            return []
    
    def load_subreddits(self) -> List[str]:
        """Load subreddits from config"""
        try:
            with open(CONFIG_FILE, 'r') as f:
                subreddits = json.load(f)
            
            cleaned = [s.replace('r/', '').strip() for s in subreddits]
            logger.info(f"[CONFIG] Loaded {len(cleaned)} subreddits from {CONFIG_FILE}")
            return cleaned
            
        except Exception as e:
            logger.error(f"[CONFIG] Error loading subreddits: {e}")
            return []
    
    def load_content_templates(self):
        """Load content templates for posts and comments"""
        # Default templates if file doesn't exist
        default_templates = {
            "post_titles": [
                "Interesting insights on {}",
                "What are your thoughts on {}?",
                "Discussion: {} - Let's talk",
                "Analysis of {}",
                "New perspective on {}"
            ],
            "post_content": [
                "I've been researching this topic and wanted to share my findings with the community...",
                "This is an interesting development. What does everyone think?",
                "Looking for insights and opinions on this matter.",
                "I believe this is worth discussing in detail.",
                "Wanted to get the community's perspective on this."
            ],
            "comments": [
                "Great point! I completely agree with this perspective.",
                "This is really interesting. Thanks for sharing!",
                "I've been thinking about this too. Very insightful.",
                "Excellent analysis. This adds a lot of value to the discussion.",
                "Thanks for bringing this up. It's an important topic."
            ]
        }
        
        try:
            if os.path.exists(CONTENT_FILE):
                with open(CONTENT_FILE, 'r') as f:
                    self.content_templates = json.load(f)
                logger.info(f"[CONFIG] Loaded content templates from {CONTENT_FILE}")
            else:
                self.content_templates = default_templates
                with open(CONTENT_FILE, 'w') as f:
                    json.dump(default_templates, f, indent=2)
                logger.info(f"[CONFIG] Created default content templates in {CONTENT_FILE}")
        except Exception as e:
            logger.error(f"[CONFIG] Error loading templates: {e}")
            self.content_templates = default_templates
    
    def distribute_subreddits(self, subreddits: List[str], num_accounts: int) -> List[List[str]]:
        """Distribute subreddits across accounts"""
        if num_accounts == 0:
            return []
        
        # Each account gets all subreddits for maximum coverage
        distributions = [subreddits.copy() for _ in range(num_accounts)]
        
        logger.info(f"[DISTRIBUTION] All {num_accounts} accounts covering all {len(subreddits)} subreddits")
        return distributions
    
    async def initialize_accounts(self):
        """Initialize all bot accounts"""
        accounts = self.load_accounts()
        self.subreddits = self.load_subreddits()
        self.load_content_templates()
        
        if not accounts:
            logger.error("[ERROR] No accounts loaded")
            return False
        
        if not self.subreddits:
            logger.error("[ERROR] No subreddits configured")
            return False
        
        # Give each account access to all subreddits
        distributions = self.distribute_subreddits(self.subreddits, len(accounts))
        
        for i, (account, subs) in enumerate(zip(accounts, distributions)):
            bot_account = BotAccount(account, subs)
            success = await bot_account.initialize()
            
            if success:
                self.bot_accounts.append(bot_account)
                logger.info(
                    f"[INIT {i+1}/{len(accounts)}] {account.username} ready "
                    f"(covering {len(subs)} subreddits)"
                )
            else:
                logger.error(f"[INIT {i+1}/{len(accounts)}] {account.username} failed")
        
        logger.info(f"[MANAGER] Initialized {len(self.bot_accounts)}/{len(accounts)} accounts")
        return len(self.bot_accounts) > 0
    
    async def posting_worker(self, bot_account: BotAccount):
        """Worker that continuously posts for an account"""
        while not self.shutdown_flag:
            try:
                if bot_account.stats.status in ["rate_limited", "error"]:
                    await asyncio.sleep(60)
                    bot_account.stats.status = "active"
                    continue
                
                if not bot_account.can_post():
                    await asyncio.sleep(random.uniform(30, 60))
                    continue
                
                # Select random subreddit
                subreddit = random.choice(bot_account.subreddits)
                
                # Generate content
                title_template = random.choice(self.content_templates["post_titles"])
                title = title_template.format(subreddit)
                content = random.choice(self.content_templates["post_content"])
                
                # Submit post
                submission = await bot_account.submit_post(subreddit, title, content, is_selftext=True)
                
                if submission:
                    self.tracking_data["total_posts"] += 1
                    
                    # Cooldown after posting
                    await asyncio.sleep(random.uniform(COOLDOWN_AFTER_ACTION, COOLDOWN_AFTER_ACTION + 10))
                else:
                    # Failed, wait longer
                    await asyncio.sleep(60)
                
                # Random delay between posts
                await asyncio.sleep(random.uniform(MIN_DELAY_BETWEEN_ACTIONS, MAX_DELAY_BETWEEN_ACTIONS))
                
            except Exception as e:
                logger.error(f"[POSTING {bot_account.account.username}] Error: {e}")
                await asyncio.sleep(60)
    
    async def engagement_worker(self, bot_account: BotAccount):
        """Worker that engages with content (upvote, comment)"""
        while not self.shutdown_flag:
            try:
                if bot_account.stats.status in ["rate_limited", "error"]:
                    await asyncio.sleep(60)
                    bot_account.stats.status = "active"
                    continue
                
                # Find recent posts from other accounts to engage with
                target_posts = []
                for other_account in self.bot_accounts:
                    if other_account.account.username != bot_account.account.username:
                        recent_posts = [
                            action for action in other_account.action_history
                            if action["type"] == "post" and time.time() - action["timestamp"] < 3600
                        ]
                        target_posts.extend(recent_posts)
                
                if not target_posts:
                    await asyncio.sleep(60)
                    continue
                
                # Engage with random post
                target = random.choice(target_posts)
                post_id = target["post_id"]
                
                # Upvote with probability
                if random.random() < UPVOTE_PROBABILITY:
                    await bot_account.upvote_submission(post_id)
                    self.tracking_data["total_upvotes"] += 1
                    await asyncio.sleep(random.uniform(5, 10))
                
                # Comment with probability
                if random.random() < COMMENT_PROBABILITY and bot_account.can_comment():
                    comment_text = random.choice(self.content_templates["comments"])
                    await bot_account.comment_on_submission(post_id, comment_text)
                    self.tracking_data["total_comments"] += 1
                    await asyncio.sleep(random.uniform(COOLDOWN_AFTER_ACTION, COOLDOWN_AFTER_ACTION + 5))
                
                # Delay before next engagement
                await asyncio.sleep(random.uniform(20, 40))
                
            except Exception as e:
                logger.error(f"[ENGAGEMENT {bot_account.account.username}] Error: {e}")
                await asyncio.sleep(60)
    
    async def real_comment_worker(self, bot_account: BotAccount):
        """NEW: Comment on REAL Reddit posts from configured subreddits"""
        while not self.shutdown_flag:
            try:
                if bot_account.stats.status in ["rate_limited", "error"]:
                    await asyncio.sleep(60)
                    bot_account.stats.status = "active"
                    continue
                
                if not bot_account.can_comment():
                    await asyncio.sleep(random.uniform(30, 60))
                    continue
                
                # Select random subreddit
                subreddit_name = random.choice(bot_account.subreddits)
                
                try:
                    subreddit = await bot_account.reddit.subreddit(subreddit_name)
                    
                    # Get hot posts from subreddit
                    posts_to_comment = []
                    async for submission in subreddit.hot(limit=20):
                        # Skip removed/deleted/locked posts
                        if not submission.locked and not submission.removed_by_category:
                            posts_to_comment.append(submission)
                    
                    if not posts_to_comment:
                        logger.debug(f"[{bot_account.account.username}] No posts found in r/{subreddit_name}")
                        await asyncio.sleep(30)
                        continue
                    
                    # Pick random post
                    target_submission = random.choice(posts_to_comment)
                    
                    # Generate comment
                    comment_text = random.choice(self.content_templates["comments"])
                    
                    # Comment on it (this will auto-track in database!)
                    comment = await bot_account.comment_on_submission(
                        target_submission.id,
                        comment_text
                    )
                    
                    if comment:
                        self.tracking_data["total_comments"] += 1
                        logger.info(
                            f"[{bot_account.account.username}] 💬 REAL POST COMMENT in r/{subreddit_name}: "
                            f"'{target_submission.title[:40]}...'"
                        )
                        
                        # Cooldown after commenting
                        await asyncio.sleep(random.uniform(COOLDOWN_AFTER_ACTION, COOLDOWN_AFTER_ACTION + 10))
                    else:
                        await asyncio.sleep(60)
                    
                except Exception as e:
                    logger.error(f"[{bot_account.account.username}] Error in r/{subreddit_name}: {e}")
                    await asyncio.sleep(60)
                
                # Delay before next comment
                await asyncio.sleep(random.uniform(MIN_DELAY_BETWEEN_ACTIONS, MAX_DELAY_BETWEEN_ACTIONS))
                
            except Exception as e:
                logger.error(f"[REAL_COMMENT {bot_account.account.username}] Error: {e}")
                await asyncio.sleep(60)
    
    async def monitoring_worker(self):
        """Monitor and log system status"""
        while not self.shutdown_flag:
            try:
                # Calculate totals
                total_posts = sum(acc.stats.total_posts for acc in self.bot_accounts)
                total_comments = sum(acc.stats.total_comments for acc in self.bot_accounts)
                total_upvotes = sum(acc.stats.total_upvotes for acc in self.bot_accounts)
                total_errors = sum(acc.stats.errors for acc in self.bot_accounts)
                
                self.tracking_data.update({
                    "total_posts": total_posts,
                    "total_comments": total_comments,
                    "total_upvotes": total_upvotes,
                    "total_errors": total_errors
                })
                
                # Log status
                active = sum(1 for acc in self.bot_accounts if acc.stats.status == "active")
                rate_limited = sum(1 for acc in self.bot_accounts if acc.stats.status == "rate_limited")
                
                logger.info(
                    f"[MONITOR] Accounts: {active} active, {rate_limited} rate_limited | "
                    f"Posts: {total_posts}, Comments: {total_comments}, Upvotes: {total_upvotes}, Errors: {total_errors}"
                )
                
                # Save tracking data
                self.save_tracking_data()
                
                await asyncio.sleep(60)  # Monitor every minute
                
            except Exception as e:
                logger.error(f"[MONITOR] Error: {e}")
                await asyncio.sleep(60)
    
    def save_tracking_data(self):
        """Save tracking data to JSON"""
        try:
            tracking = {
                "timestamp": datetime.now().isoformat(),
                "manager_info": self.tracking_data,
                "accounts": {
                    acc.account.username: {
                        **acc.stats.to_dict(),
                        "rate_limit": acc.rate_status.to_dict()
                    }
                    for acc in self.bot_accounts
                },
                "configuration": {
                    "total_accounts": len(self.bot_accounts),
                    "total_subreddits": len(self.subreddits),
                    "cross_account_engagement": CROSS_ACCOUNT_ENGAGEMENT
                }
            }
            
            with open(BOT_TRACKING_FILE, 'w') as f:
                json.dump(tracking, f, indent=2)
                
        except Exception as e:
            logger.error(f"[TRACKING] Error saving: {e}")
    
    async def shutdown(self):
        """Graceful shutdown"""
        logger.info("[SHUTDOWN] Initiating shutdown...")
        self.shutdown_flag = True
        
        for bot_account in self.bot_accounts:
            await bot_account.close()
        
        self.save_tracking_data()
        logger.info("[SHUTDOWN] Complete")
    
    async def run(self):
        """Main run loop"""
        logger.info("="*80)
        logger.info("Enterprise Reddit Bot System Starting")
        logger.info("="*80)
        
        # Initialize
        success = await self.initialize_accounts()
        if not success:
            logger.error("[FATAL] Failed to initialize accounts")
            return
        
        # Start workers
        tasks = []
        
        # POSTING DISABLED - Comment out posting workers
        # Posting workers (one per account)
        # for bot_account in self.bot_accounts:
        #     tasks.append(asyncio.create_task(self.posting_worker(bot_account)))
        
        # Engagement workers (one per account) - NOW COMMENTS ON REAL REDDIT POSTS
        for bot_account in self.bot_accounts:
            tasks.append(asyncio.create_task(self.real_comment_worker(bot_account)))
        
        # Monitoring worker
        tasks.append(asyncio.create_task(self.monitoring_worker()))
        
        logger.info(f"[MANAGER] Started {len(tasks)} workers ({len(self.bot_accounts)} posting, "
                   f"{len(self.bot_accounts)} engagement, 1 monitoring)")
        
        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            logger.info("[MANAGER] Tasks cancelled")
        except Exception as e:
            logger.error(f"[MANAGER] Fatal error: {e}")
        finally:
            await self.shutdown()


async def main():
    """Entry point"""
    manager = EnterpriseBotManager()
    
    try:
        await manager.run()
    except KeyboardInterrupt:
        logger.info("[INTERRUPT] Keyboard interrupt received")
        await manager.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
