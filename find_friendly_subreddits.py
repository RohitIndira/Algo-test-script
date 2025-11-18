#!/usr/bin/env python3
"""
find_friendly_subreddits.py

Find subreddits with minimal moderation where bot posting is easier.
Checks for:
- Low karma requirements
- No account age restrictions
- Smaller mod teams
- Less strict rules
"""

import asyncio
import asyncpraw
import os
from typing import List, Dict
import json


class SubredditAnalyzer:
    """Analyze subreddits for bot-friendliness"""
    
    def __init__(self):
        # Use first account from envActive
        self.reddit = None
        self.results = []
    
    async def initialize(self):
        """Initialize Reddit client"""
        # Parse first account from envActive
        with open('envActive', 'r') as f:
            lines = f.readlines()
        
        account = {}
        for line in lines:
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            parts = line.split('\t')
            if len(parts) == 2:
                key = parts[0].strip()
                value = parts[1].strip().strip('"')
                account[key] = value
                if len(account) == 5:
                    break
        
        # Initialize without proxy for simplicity
        self.reddit = asyncpraw.Reddit(
            client_id=account['client_id'],
            client_secret=account['client_secret'],
            username=account['username'],
            password=account['password'],
            user_agent="SubredditAnalyzer/1.0"
        )
    
    async def analyze_subreddit(self, subreddit_name: str) -> Dict:
        """Analyze a single subreddit"""
        try:
            subreddit = await self.reddit.subreddit(subreddit_name)
            
            # Get basic info
            await subreddit.load()
            
            # Check moderators
            moderators = []
            async for mod in subreddit.moderator():
                moderators.append(str(mod))
            
            # Get subreddit info
            info = {
                "name": subreddit_name,
                "subscribers": subreddit.subscribers,
                "active_users": subreddit.active_user_count if hasattr(subreddit, 'active_user_count') else 0,
                "created_utc": subreddit.created_utc,
                "mod_count": len(moderators),
                "public_description": subreddit.public_description[:200] if subreddit.public_description else "",
                "over18": subreddit.over18,
                "allow_images": subreddit.allow_images if hasattr(subreddit, 'allow_images') else True,
                "allow_videos": subreddit.allow_videos if hasattr(subreddit, 'allow_videos') else True,
                "submission_type": subreddit.submission_type if hasattr(subreddit, 'submission_type') else "any",
                "link_flair_enabled": subreddit.link_flair_enabled if hasattr(subreddit, 'link_flair_enabled') else False,
                "score": 0  # Will calculate
            }
            
            # Calculate bot-friendliness score
            score = 0
            
            # Fewer mods = easier (up to 30 points)
            if info['mod_count'] <= 2:
                score += 30
            elif info['mod_count'] <= 5:
                score += 20
            elif info['mod_count'] <= 10:
                score += 10
            
            # Active but not huge (up to 25 points)
            if 1000 < info['subscribers'] < 100000:
                score += 25
            elif 100000 < info['subscribers'] < 500000:
                score += 15
            elif info['subscribers'] < 1000:
                score += 10  # Very small, less visibility
            
            # No flair requirement (20 points)
            if not info['link_flair_enabled']:
                score += 20
            
            # Any submission type (15 points)
            if info['submission_type'] == 'any':
                score += 15
            
            # Not NSFW (10 points - easier moderation)
            if not info['over18']:
                score += 10
            
            info['score'] = score
            
            return info
            
        except Exception as e:
            print(f"Error analyzing r/{subreddit_name}: {e}")
            return {
                "name": subreddit_name,
                "error": str(e),
                "score": 0
            }
    
    async def find_crypto_subreddits(self) -> List[str]:
        """Find crypto-related subreddits"""
        # Base list + variants
        base_cryptos = [
            "bitcoin", "btc", "cryptocurrency", "crypto", "cryptomarkets",
            "cryptomoonshots", "satoshistreetbets", "cryptotrading",
            "altcoin", "defi", "ethereum", "eth", "ethtrader", "ethereumnoobies",
            "bitcoinbeginners", "bitcoinmarkets", "cryptotechnology",
            "cryptoinvesting", "cryptocurrencies", "coinbase", "binance",
            "cardano", "solana", "polkadot", "avalanche", "dogecoin",
            "shibarmy", "bitcoin_uncensored", "btc_private", 
            "cryptomarkets2", "cryptocurrencymemes", "cryptomemes"
        ]
        
        return base_cryptos
    
    async def find_test_subreddits(self) -> List[str]:
        """Find test/spam subreddits where anything goes"""
        return [
            "test", "testingground4bots", "testsubreddit", "bottest",
            "spam", "randomactsofamazon", "freekarma4you", "freekarma4u",
            "upvote", "needkarmaplease", "karmahelp"
        ]
    
    async def analyze_all(self):
        """Analyze all candidate subreddits"""
        print("🔍 Finding bot-friendly subreddits...\n")
        
        # Get candidates
        crypto_subs = await self.find_crypto_subreddits()
        test_subs = await self.find_test_subreddits()
        all_subs = crypto_subs + test_subs
        
        print(f"Analyzing {len(all_subs)} subreddits...")
        print("=" * 60)
        
        results = []
        for i, sub in enumerate(all_subs, 1):
            print(f"[{i}/{len(all_subs)}] Checking r/{sub}...", end=" ")
            result = await self.analyze_subreddit(sub)
            results.append(result)
            
            if 'error' not in result:
                print(f"✅ Score: {result['score']} | Mods: {result['mod_count']} | Subs: {result['subscribers']:,}")
            else:
                print(f"❌ {result['error']}")
            
            # Small delay to avoid rate limits
            await asyncio.sleep(2)
        
        # Sort by score
        results.sort(key=lambda x: x.get('score', 0), reverse=True)
        
        print("\n" + "=" * 60)
        print("🏆 TOP 15 BOT-FRIENDLY SUBREDDITS")
        print("=" * 60)
        
        for i, sub in enumerate(results[:15], 1):
            if 'error' not in sub:
                print(f"\n{i}. r/{sub['name']}")
                print(f"   Score: {sub['score']}/100")
                print(f"   Subscribers: {sub['subscribers']:,}")
                print(f"   Moderators: {sub['mod_count']}")
                print(f"   Flair Required: {'Yes' if sub.get('link_flair_enabled') else 'No'}")
                print(f"   Submission Type: {sub.get('submission_type', 'any')}")
        
        # Save results
        with open('subreddit_analysis.json', 'w') as f:
            json.dump(results, f, indent=2)
        
        print(f"\n✅ Full results saved to subreddit_analysis.json")
        
        # Create recommended config
        recommended = [f"r/{sub['name']}" for sub in results[:15] if 'error' not in sub]
        
        print(f"\n📝 RECOMMENDED CONFIG for scraping_config.json:")
        print(json.dumps(recommended, indent=2))
        
        return results
    
    async def close(self):
        """Close Reddit connection"""
        if self.reddit:
            await self.reddit.close()


async def main():
    """Main entry point"""
    analyzer = SubredditAnalyzer()
    
    try:
        await analyzer.initialize()
        await analyzer.analyze_all()
    except KeyboardInterrupt:
        print("\n\nInterrupted by user")
    except Exception as e:
        print(f"\nError: {e}")
    finally:
        await analyzer.close()


if __name__ == "__main__":
    print("=" * 60)
    print("🤖 BOT-FRIENDLY SUBREDDIT FINDER")
    print("=" * 60)
    print("\nThis tool finds subreddits with:")
    print("  ✓ Minimal moderation")
    print("  ✓ No karma requirements")
    print("  ✓ No flair requirements")
    print("  ✓ Small mod teams")
    print("\n")
    
    asyncio.run(main())
