#!/usr/bin/env python3
"""
test_proxy_rotation.py

Test if 1 account + 500 proxies can comment 24/7
Tests proxy rotation to bypass IP-based rate limits
"""

import asyncio
import asyncpraw
import aiohttp
from asyncprawcore import Requestor
from asyncprawcore.exceptions import ResponseException
import random
import time
import logging
import re
from datetime import datetime
from typing import List
from bot_data_tracker import get_tracker

# Configuration
TEST_SUBREDDITS = ["test", "CryptoMoonShots", "SatoshiStreetBets", "altcoin"]
COMMENTS_PER_HOUR_TARGET = 100  # Aggressive test
MIN_DELAY = 30  # 30 seconds between comments
MAX_DELAY = 60  # 60 seconds between comments

# Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('proxy_rotation_test.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


class ProxyRotator:
    """Manages proxy rotation"""
    
    def __init__(self, proxy_file: str = "proxy.txt"):
        self.proxies = []
        self.current_index = 0
        self.load_proxies(proxy_file)
        self.proxy_stats = {}  # Track success/failure per proxy
    
    def load_proxies(self, proxy_file: str):
        """Load all proxies from file"""
        try:
            with open(proxy_file, 'r') as f:
                for line in f:
                    line = line.strip()
                    if line and not line.startswith('#'):
                        self.proxies.append(line)
            
            logger.info(f"✅ Loaded {len(self.proxies)} proxies from {proxy_file}")
        except Exception as e:
            logger.error(f"❌ Failed to load proxies: {e}")
    
    def get_next_proxy(self) -> tuple:
        """Get next proxy with auth"""
        if not self.proxies:
            return None, None
        
        # Rotate to next proxy
        proxy_line = self.proxies[self.current_index]
        self.current_index = (self.current_index + 1) % len(self.proxies)
        
        try:
            # Parse proxy: host:port:user:pass OR user:pass@host:port
            proxy_clean = proxy_line.replace("http://", "").replace("https://", "")
            
            # Check if format is user:pass@host:port
            if "@" in proxy_clean:
                parts = proxy_clean.split("@")
                user_pass = parts[0].split(":")
                host_port = parts[1]
                proxy_url = f"http://{host_port}"
                proxy_auth = aiohttp.BasicAuth(user_pass[0], user_pass[1])
                return proxy_url, proxy_auth
            
            # Format is host:port:user:pass
            parts = proxy_clean.split(":")
            if len(parts) == 4:
                host = parts[0]
                port = parts[1]
                user = parts[2]
                password = parts[3]
                proxy_url = f"http://{host}:{port}"
                proxy_auth = aiohttp.BasicAuth(user, password)
                return proxy_url, proxy_auth
            elif len(parts) == 2:
                # No auth proxy: host:port
                proxy_url = f"http://{proxy_clean}"
                return proxy_url, None
            else:
                logger.error(f"❌ Unknown proxy format: {proxy_line}")
                return None, None
        except Exception as e:
            logger.error(f"❌ Failed to parse proxy {proxy_line}: {e}")
            return None, None
    
    def mark_proxy_success(self, proxy_url: str):
        """Mark proxy as successful"""
        if proxy_url not in self.proxy_stats:
            self.proxy_stats[proxy_url] = {"success": 0, "failure": 0}
        self.proxy_stats[proxy_url]["success"] += 1
    
    def mark_proxy_failure(self, proxy_url: str):
        """Mark proxy as failed"""
        if proxy_url not in self.proxy_stats:
            self.proxy_stats[proxy_url] = {"success": 0, "failure": 0}
        self.proxy_stats[proxy_url]["failure"] += 1
    
    def get_stats(self) -> dict:
        """Get proxy statistics"""
        total_success = sum(s["success"] for s in self.proxy_stats.values())
        total_failure = sum(s["failure"] for s in self.proxy_stats.values())
        working_proxies = sum(1 for s in self.proxy_stats.values() if s["success"] > 0)
        
        return {
            "total_proxies": len(self.proxies),
            "working_proxies": working_proxies,
            "total_success": total_success,
            "total_failure": total_failure,
            "success_rate": total_success / (total_success + total_failure) * 100 if (total_success + total_failure) > 0 else 0
        }


class ProxyRotatingBot:
    """Bot that rotates proxies for each request"""
    
    def __init__(self, account_data: dict, proxy_rotator: ProxyRotator, subreddits: List[str]):
        self.account = account_data
        self.proxy_rotator = proxy_rotator
        self.subreddits = subreddits
        self.reddit = None
        self.session = None
        self.total_comments = 0
        self.total_errors = 0
        self.start_time = time.time()
        self.current_proxy = None
    
    async def create_reddit_client(self):
        """Create Reddit client with next proxy"""
        # Get next proxy
        proxy_url, proxy_auth = self.proxy_rotator.get_next_proxy()
        self.current_proxy = proxy_url
        
        if not proxy_url:
            logger.error("❌ No proxies available")
            return False
        
        try:
            # Close old session if exists
            if self.session:
                await self.session.close()
            
            # Create new session with new proxy
            timeout = aiohttp.ClientTimeout(total=60)
            conn = aiohttp.TCPConnector(ssl=False, limit=10)
            self.session = aiohttp.ClientSession(timeout=timeout, connector=conn)
            
            # Setup proxy request
            if proxy_url:
                original_request = self.session._request
                async def proxy_request(method, url, **kwargs):
                    kwargs["proxy"] = proxy_url
                    if proxy_auth:
                        kwargs["proxy_auth"] = proxy_auth
                    return await original_request(method, url, **kwargs)
                self.session._request = proxy_request
            
            # Create Reddit client
            requestor = Requestor(
                session=self.session,
                user_agent=f"TestBot/1.0 by {self.account['username']}"
            )
            
            self.reddit = asyncpraw.Reddit(
                client_id=self.account['client_id'],
                client_secret=self.account['client_secret'],
                username=self.account['username'],
                password=self.account['password'],
                user_agent=f"TestBot/1.0 by {self.account['username']}",
                requestor_class=lambda *a, **kw: requestor
            )
            
            logger.debug(f"🔄 Using proxy: {proxy_url}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to create client with proxy {proxy_url}: {e}")
            self.proxy_rotator.mark_proxy_failure(proxy_url)
            return False
    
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
            logger.warning(f"⚠️ Could not parse rate limit time from: {error_message}")
            return 600  # 10 minutes default
            
        except Exception as e:
            logger.error(f"❌ Error parsing rate limit: {e}")
            return 600  # 10 minutes default
    
    async def comment_on_post(self, subreddit_name: str, comment_text: str):
        """Comment on a random post in subreddit"""
        try:
            # Get subreddit
            subreddit = await self.reddit.subreddit(subreddit_name)
            
            # Get hot posts
            posts = []
            async for submission in subreddit.hot(limit=20):
                if not submission.locked and not submission.removed_by_category:
                    posts.append(submission)
            
            if not posts:
                logger.warning(f"⚠️ No posts found in r/{subreddit_name}")
                return False
            
            # Pick random post
            target = random.choice(posts)
            
            # Comment on it
            comment = await target.reply(comment_text)
            
            # Track in database
            try:
                tracker = get_tracker()
                tracker.track_comment(
                    comment_id=comment.id,
                    username=self.account['username'],
                    subreddit=subreddit_name,
                    body=comment_text,
                    url=f"https://reddit.com{comment.permalink}",
                    parent_id=target.id,
                    created_at=datetime.utcnow(),
                    score=1
                )
            except Exception as e:
                logger.warning(f"⚠️ Tracking failed: {e}")
            
            self.total_comments += 1
            self.proxy_rotator.mark_proxy_success(self.current_proxy)
            
            logger.info(
                f"✅ [{self.total_comments}] Commented on r/{subreddit_name}: "
                f"'{target.title[:40]}...' | Proxy: {self.current_proxy}"
            )
            
            return True
            
        except ResponseException as e:
            self.total_errors += 1
            error_message = str(e)
            
            # Check if it's a RATELIMIT error (account-level, not proxy-level!)
            if "RATELIMIT" in error_message or "doing that a lot" in error_message.lower():
                wait_seconds = self.parse_ratelimit_wait_time(error_message)
                
                logger.error(
                    f"❌ ACCOUNT RATE LIMITED (not proxy issue!): "
                    f"Account '{self.account['username']}' must wait {wait_seconds//60}m {wait_seconds%60}s. "
                    f"Error: {error_message[:150]}"
                )
                
                # IMPORTANT: Rotating proxy won't help here - it's account-based!
                # We must wait before continuing with this account
                logger.warning(f"⏳ Waiting {wait_seconds}s for account rate limit to expire...")
                await asyncio.sleep(wait_seconds)
                
                return False
            else:
                # Other error - might be proxy-related
                self.proxy_rotator.mark_proxy_failure(self.current_proxy)
                logger.error(f"❌ Comment failed: {error_message[:150]}")
                return False
                
        except Exception as e:
            self.total_errors += 1
            self.proxy_rotator.mark_proxy_failure(self.current_proxy)
            logger.error(f"❌ Comment failed: {e}")
            return False
    
    async def run_test(self, duration_hours: float = 24):
        """Run continuous commenting test"""
        logger.info("="*80)
        logger.info(f"🚀 PROXY ROTATION TEST STARTED")
        logger.info(f"Account: {self.account['username']}")
        logger.info(f"Proxies: {len(self.proxy_rotator.proxies)}")
        logger.info(f"Subreddits: {', '.join(self.subreddits)}")
        logger.info(f"Duration: {duration_hours} hours")
        logger.info("="*80)
        
        end_time = time.time() + (duration_hours * 3600)
        
        comment_templates = [
            "Great point! I completely agree with this perspective.",
            "This is really interesting. Thanks for sharing!",
            "I've been thinking about this too. Very insightful.",
            "Excellent analysis. This adds a lot of value to the discussion.",
            "Thanks for bringing this up. It's an important topic.",
            "This resonates with my experience as well.",
            "Well said! This captures the essence perfectly.",
            "Appreciate you sharing this insight.",
            "This is valuable information. Thanks!",
            "Interesting take! I hadn't considered this angle."
        ]
        
        while time.time() < end_time:
            try:
                # Create new Reddit client with next proxy
                success = await self.create_reddit_client()
                if not success:
                    logger.error("❌ Failed to create client, waiting 10s...")
                    await asyncio.sleep(10)
                    continue
                
                # Pick random subreddit
                subreddit = random.choice(self.subreddits)
                
                # Pick random comment
                comment_text = random.choice(comment_templates)
                
                # Try to comment
                success = await self.comment_on_post(subreddit, comment_text)
                
                # Log progress every 10 comments
                if self.total_comments % 10 == 0:
                    elapsed_hours = (time.time() - self.start_time) / 3600
                    comments_per_hour = self.total_comments / elapsed_hours if elapsed_hours > 0 else 0
                    proxy_stats = self.proxy_rotator.get_stats()
                    
                    logger.info("="*80)
                    logger.info(f"📊 PROGRESS REPORT")
                    logger.info(f"Total Comments: {self.total_comments}")
                    logger.info(f"Total Errors: {self.total_errors}")
                    logger.info(f"Success Rate: {self.total_comments/(self.total_comments+self.total_errors)*100:.1f}%")
                    logger.info(f"Comments/Hour: {comments_per_hour:.1f}")
                    logger.info(f"Elapsed: {elapsed_hours:.2f} hours")
                    logger.info(f"Working Proxies: {proxy_stats['working_proxies']}/{proxy_stats['total_proxies']}")
                    logger.info(f"Proxy Success Rate: {proxy_stats['success_rate']:.1f}%")
                    logger.info("="*80)
                
                # Delay before next comment
                delay = random.uniform(MIN_DELAY, MAX_DELAY)
                await asyncio.sleep(delay)
                
            except KeyboardInterrupt:
                logger.info("\n⏸️ Test interrupted by user")
                break
            except Exception as e:
                logger.error(f"❌ Unexpected error: {e}")
                await asyncio.sleep(30)
        
        # Final report
        elapsed_hours = (time.time() - self.start_time) / 3600
        comments_per_hour = self.total_comments / elapsed_hours if elapsed_hours > 0 else 0
        proxy_stats = self.proxy_rotator.get_stats()
        
        logger.info("\n" + "="*80)
        logger.info("🏁 TEST COMPLETED")
        logger.info("="*80)
        logger.info(f"Total Comments: {self.total_comments}")
        logger.info(f"Total Errors: {self.total_errors}")
        logger.info(f"Success Rate: {self.total_comments/(self.total_comments+self.total_errors)*100:.1f}%" if (self.total_comments+self.total_errors) > 0 else "0%")
        logger.info(f"Average Comments/Hour: {comments_per_hour:.1f}")
        logger.info(f"Total Duration: {elapsed_hours:.2f} hours")
        logger.info(f"Working Proxies: {proxy_stats['working_proxies']}/{proxy_stats['total_proxies']}")
        logger.info(f"Proxy Success Rate: {proxy_stats['success_rate']:.1f}%")
        logger.info("="*80)
        
        # Close connections
        if self.reddit:
            await self.reddit.close()
        if self.session:
            await self.session.close()


async def main():
    """Main entry point"""
    # Load first account from envActive
    account = None
    try:
        with open('envActive', 'r') as f:
            lines = f.readlines()
        
        acc_data = {}
        for line in lines:
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            parts = line.split('\t')
            if len(parts) == 2:
                key = parts[0].strip()
                value = parts[1].strip().strip('"')
                acc_data[key] = value
                if len(acc_data) == 5:
                    account = acc_data
                    break
        
        if not account:
            logger.error("❌ No account found in envActive")
            return
        
        logger.info(f"✅ Loaded account: {account['username']}")
        
    except Exception as e:
        logger.error(f"❌ Failed to load account: {e}")
        return
    
    # Create proxy rotator
    proxy_rotator = ProxyRotator("proxy.txt")
    
    if len(proxy_rotator.proxies) == 0:
        logger.error("❌ No proxies loaded! Cannot proceed.")
        return
    
    # Create bot
    bot = ProxyRotatingBot(account, proxy_rotator, TEST_SUBREDDITS)
    
    # Run test (24 hours by default, can be interrupted)
    await bot.run_test(duration_hours=24)


if __name__ == "__main__":
    print("="*80)
    print("🔄 PROXY ROTATION TEST")
    print("="*80)
    print("\nThis script tests if 1 account + 500 proxies can comment 24/7")
    print("by rotating proxies to bypass IP-based rate limits.")
    print("\nPress Ctrl+C to stop the test anytime.")
    print("\nLogs: proxy_rotation_test.log")
    print("="*80)
    print()
    
    asyncio.run(main())
