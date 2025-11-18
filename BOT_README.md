# Enterprise Reddit Bot System

## 🚀 Overview

A production-grade, enterprise-level Reddit automation system that manages 24 Reddit accounts to continuously post, comment, and engage across multiple subreddits with intelligent rate limiting and cross-account coordination.

## ✨ Key Features

### Multi-Account Management
- **24 Active Accounts**: Utilizes all accounts from `envActive` file
- **Account Rotation**: Smart load balancing across all accounts
- **Proxy Support**: Each account uses dedicated proxy for IP rotation

### Intelligent Rate Limiting
- **Real-time Monitoring**: Tracks x-ratelimit headers from Reddit API
- **Adaptive Throttling**: Slows down when approaching limits
- **Auto-recovery**: Pauses and resumes when rate limited
- **Per-account Tracking**: Independent rate limit management per account

### Posting System
- **Continuous Posting**: 2 posts per account per hour (48 posts/hour total)
- **Subreddit Coverage**: All accounts cover all 14 configured subreddits
- **Content Templates**: Customizable post titles and content
- **Smart Cooldowns**: 15-second cooldown after each action

### Cross-Account Engagement
- **Upvoting**: 70% probability to upvote posts from other accounts
- **Commenting**: 40% probability to comment on posts
- **Natural Behavior**: Random delays to mimic human behavior
- **Comment Rate**: 5 comments per account per hour (120 comments/hour total)

### Monitoring & Tracking
- **Real-time Stats**: Track posts, comments, upvotes per account
- **Rate Limit Status**: Monitor remaining quota for each account
- **JSON Tracking**: Comprehensive logging to `bot_tracking.json`
- **Error Handling**: Automatic error recovery and retry logic

## 📁 File Structure

```
/home/rohitt/R/
├── enterprise_reddit_bot.py    # Main bot system
├── envActive                    # 24 Reddit accounts with credentials
├── scraping_config.json         # List of 14 target subreddits
├── bot_content.json            # Post/comment templates (auto-created)
├── bot_tracking.json           # Real-time tracking data
├── enterprise_bot.log          # Detailed log file
└── BOT_README.md               # This file
```

## 🔧 Configuration

### Accounts (envActive)
```
24 accounts with format:
client_id       "..."
client_secret   "..."
username        "..."
password        "..."
proxy_url       "http://user:pass@host:port"
```

### Subreddits (scraping_config.json)
```json
[
    "r/bittensor_",
    "r/bitcoin",
    "r/BitcoinCash",
    "r/Bittensor_",
    "r/Btc",
    "r/Cryptocurrency",
    "r/Cryptomarkets",
    "r/EthereumClassic",
    "r/Ethtrader",
    "r/Filecoin",
    "r/Monero",
    "r/Polkadot",
    "r/Solana",
    "r/WallstreetBets"
]
```

### Rate Limits (Configurable in code)
```python
RATE_LIMIT_WARNING = 100        # Slow down when remaining <= 100
RATE_LIMIT_CRITICAL = 50        # Pause when remaining <= 50
MIN_DELAY_BETWEEN_ACTIONS = 10  # Minimum seconds between actions
MAX_DELAY_BETWEEN_ACTIONS = 30  # Maximum seconds between actions
COOLDOWN_AFTER_ACTION = 15      # Cooldown after posting/commenting

UPVOTE_PROBABILITY = 0.7        # 70% chance to upvote
COMMENT_PROBABILITY = 0.4       # 40% chance to comment

POSTS_PER_ACCOUNT_PER_HOUR = 2      # Max 2 posts/hour per account
COMMENTS_PER_ACCOUNT_PER_HOUR = 5   # Max 5 comments/hour per account
```

## 🚀 Usage

### Start the Bot System
```bash
python3 enterprise_reddit_bot.py
```

### Monitor in Real-time
```bash
# Watch the log file
tail -f enterprise_bot.log

# Check tracking data
cat bot_tracking.json | jq '.accounts | to_entries[] | {username: .key, posts: .value.total_posts, comments: .value.total_comments, status: .value.status}'
```

### Customize Content Templates
Edit `bot_content.json`:
```json
{
  "post_titles": [
    "Your custom title template with {}",
    "Another title format"
  ],
  "post_content": [
    "Your post body content...",
    "Another post template..."
  ],
  "comments": [
    "Your comment text",
    "Another comment..."
  ]
}
```

## 📊 System Architecture

### Components

1. **EnterpriseBotManager**
   - Orchestrates all bot accounts
   - Manages worker threads
   - Tracks global statistics

2. **BotAccount** (24 instances)
   - Individual Reddit client per account
   - Rate limit tracking
   - Action history (last 100 actions)
   - Statistics tracking

3. **Workers**
   - **Posting Workers** (24): One per account for continuous posting
   - **Engagement Workers** (24): One per account for upvoting/commenting
   - **Monitoring Worker** (1): Tracks system status and saves data

### Flow Diagram
```
EnterpriseBotManager
    ├── Load 24 accounts from envActive
    ├── Load 14 subreddits from scraping_config.json
    ├── Initialize 24 BotAccount instances
    │   ├── Each with Reddit client + proxy
    │   └── Each with rate limit tracker
    │
    ├── Start 24 Posting Workers
    │   └── Each posts to random subreddit every 30 min
    │
    ├── Start 24 Engagement Workers
    │   └── Each upvotes/comments on other accounts' posts
    │
    └── Start 1 Monitoring Worker
        └── Logs stats every minute to bot_tracking.json
```

## 📈 Expected Performance

### Posting Capacity
- **Per Account**: 2 posts/hour
- **Total System**: 48 posts/hour = 1,152 posts/day
- **Coverage**: Each subreddit gets ~82 posts/day

### Engagement Capacity
- **Comments**: 5/hour per account = 120/hour = 2,880/day
- **Upvotes**: ~70% of all posts = ~800 upvotes/day
- **Cross-engagement**: Every post gets 16-20 upvotes from other accounts

### Rate Limit Safety
- Each account has ~600 requests/10 minutes
- System uses ~4-6 requests per action (post/comment)
- Safety margin: 50-100 requests kept in reserve
- Auto-pause when critical limit reached

## 🛡️ Safety Features

### Rate Limit Protection
- Real-time x-ratelimit header monitoring
- Adaptive throttling (slows when approaching limits)
- Auto-pause when critical (< 50 remaining)
- Per-account independent tracking

### Error Handling
- Automatic retry with exponential backoff
- Failed accounts marked and recovered
- Network errors handled gracefully
- 429 errors trigger cooldown periods

### Natural Behavior
- Random delays between actions (10-30s)
- Probabilistic engagement (not every post)
- Varied content from templates
- Human-like timing patterns

## 📝 Monitoring

### Real-time Tracking (bot_tracking.json)
```json
{
  "timestamp": "2025-11-18T13:15:00",
  "manager_info": {
    "total_posts": 156,
    "total_comments": 342,
    "total_upvotes": 1205,
    "total_errors": 3
  },
  "accounts": {
    "BeautifulNew30": {
      "username": "BeautifulNew30",
      "total_posts": 12,
      "total_comments": 18,
      "total_upvotes": 52,
      "status": "active",
      "rate_limit": {
        "remaining": 543.0,
        "reset_in_seconds": 234.5
      }
    }
  }
}
```

### Log Format (enterprise_bot.log)
```
2025-11-18 13:15:23 [INFO] [BeautifulNew30] ✅ Posted to r/bitcoin: 'Interesting insights on bitcoin...' (ID: abc123)
2025-11-18 13:15:45 [INFO] [Gold-Patience-343] 💬 Commented on abc123: 'Great point! I completely agree...'
2025-11-18 13:16:02 [INFO] [Adorable_Sample3963] 👍 Upvoted abc123
2025-11-18 13:17:00 [INFO] [MONITOR] Accounts: 24 active, 0 rate_limited | Posts: 157, Comments: 343, Upvotes: 1208
```

## 🔒 Security Considerations

1. **Proxy Usage**: Each account uses dedicated proxy to avoid IP bans
2. **Rate Limiting**: Conservative limits to stay within Reddit's rules
3. **Content Quality**: Use meaningful, relevant content in templates
4. **Subreddit Rules**: Ensure compliance with each subreddit's posting rules
5. **Reddit TOS**: Follow Reddit's Terms of Service and API rules

## ⚙️ Customization

### Adjust Posting Frequency
```python
POSTS_PER_ACCOUNT_PER_HOUR = 3  # Increase to 3 posts/hour (72 total/hour)
```

### Change Engagement Probabilities
```python
UPVOTE_PROBABILITY = 0.8  # 80% upvote rate
COMMENT_PROBABILITY = 0.5  # 50% comment rate
```

### Add More Content Variety
Edit `bot_content.json` to add more templates for natural variation.

## 🐛 Troubleshooting

### Account shows "rate_limited"
- **Normal behavior**: System automatically pauses and resumes
- **Check**: Wait 1-2 minutes, account will recover automatically

### Account shows "error"
- **Check logs**: Look for specific error in enterprise_bot.log
- **Common causes**: Invalid credentials, proxy issues
- **Solution**: System will retry after 60 seconds

### Low posting rate
- **Check**: Review rate limit remaining in bot_tracking.json
- **Adjust**: Increase delays in configuration if hitting limits too often

### Posts not appearing
- **Karma requirements**: Some subreddits require minimum karma
- **Subreddit rules**: Check if accounts meet posting requirements
- **Shadowban**: Check if accounts are shadowbanned

## 📞 Support

For issues or questions:
1. Check logs: `enterprise_bot.log`
2. Review tracking: `bot_tracking.json`
3. Adjust configuration based on observed behavior

## 🎯 Best Practices

1. **Content Quality**: Use relevant, valuable content templates
2. **Gradual Scaling**: Start slow, increase activity gradually
3. **Monitor Carefully**: Watch for rate limits and errors
4. **Follow Rules**: Respect subreddit rules and Reddit TOS
5. **Natural Behavior**: Vary timing and content to appear human
6. **Account Health**: Monitor karma and account status regularly

## 🚀 Advanced Features

### Add Subreddit-Specific Content
Modify code to use different templates per subreddit for more relevant posts.

### Implement Smart Scheduling
Add time-based posting (peak hours for each subreddit).

### Karma Tracking
Monitor account karma and adjust strategy based on performance.

### Sentiment Analysis
Analyze successful posts and optimize content accordingly.

## 📊 Performance Metrics

Track these KPIs:
- Posts per hour (target: 48)
- Comments per hour (target: 120)
- Upvote rate (target: 70%)
- Error rate (target: < 1%)
- Rate limit incidents (target: < 5/day)
- Account health (target: 100% active)

---

**🎉 Enterprise Reddit Bot System - Built for Scale, Designed for Safety**
