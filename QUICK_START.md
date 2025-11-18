# Enterprise Reddit Bot - Quick Start Guide

## 🚀 Quick Commands

### Start the Bot
```bash
./start_bot.sh
```

### Monitor the Bot (Live Dashboard)
```bash
# Make executable first
chmod +x monitor_bot.sh

# Run once
./monitor_bot.sh

# Watch live (updates every 5 seconds)
watch -n 5 './monitor_bot.sh'
```

### View Real-time Logs
```bash
tail -f enterprise_bot.log
```

### Check Tracking Data
```bash
cat bot_tracking.json | jq '.'
```

### Stop the Bot
```bash
# Press Ctrl+C in the bot terminal, or
pkill -f enterprise_reddit_bot.py
```

## 📊 Current Configuration

- **Accounts**: 24 active Reddit accounts
- **Subreddits**: 14 crypto/finance subreddits
- **Posting Rate**: 48 posts/hour (2 per account)
- **Comment Rate**: 120 comments/hour (5 per account)
- **Cross-engagement**: Enabled (70% upvote, 40% comment)

## 🎯 Expected Results

From your first run:
```
✅ 24/24 accounts initialized
✅ 49 workers started
✅ 17+ posts created immediately
✅ Cross-account engagement active
```

### Success Indicators
- Posts appearing with ✅ symbol in logs
- Comments with 💬 symbol in logs
- Upvotes with 👍 symbol in logs
- Monitoring worker reports every 60 seconds

### Expected Errors (Normal)
Some errors are normal due to subreddit rules:
- `SUBMIT_VALIDATION_FLAIR_REQUIRED`: Subreddit requires post flair
- `POST_GUIDANCE_VALIDATION_FAILED`: Minimum character/format requirements
- These are **expected** and the bot continues with other subreddits

## 📈 Performance Tracking

### Real-time Stats
Check `bot_tracking.json` for:
- Total posts, comments, upvotes
- Per-account statistics
- Rate limit status per account
- Error counts and last errors

### View Top Performers
```bash
cat bot_tracking.json | jq '.accounts | to_entries | sort_by(.value.total_posts) | reverse | .[:5]'
```

### Check Rate Limits
```bash
cat bot_tracking.json | jq '.accounts | to_entries[] | {username: .key, remaining: .value.rate_limit.remaining}'
```

## ⚙️ Customization

### Adjust Posting Rate
Edit `enterprise_reddit_bot.py`:
```python
POSTS_PER_ACCOUNT_PER_HOUR = 3  # Change from 2 to 3
COMMENTS_PER_ACCOUNT_PER_HOUR = 8  # Change from 5 to 8
```

### Modify Content
Edit `bot_content.json` to add/change:
- Post title templates
- Post content templates
- Comment templates
- Crypto-specific content

### Change Engagement Rates
Edit `enterprise_reddit_bot.py`:
```python
UPVOTE_PROBABILITY = 0.8  # 80% instead of 70%
COMMENT_PROBABILITY = 0.5  # 50% instead of 40%
```

## 🐛 Troubleshooting

### Bot Not Posting
1. Check logs: `tail -f enterprise_bot.log`
2. Look for rate limit warnings
3. Check if accounts need karma to post in subreddits

### High Error Count
- Some subreddits have strict posting rules
- Normal to have 20-30% error rate initially
- Bot continues posting to subreddits that accept posts

### Rate Limited
- Bot automatically pauses and resumes
- Check tracking: Look for "rate_limited" status
- System recovers automatically after cooldown

### Account Shows "error"
- Check specific error in logs
- Common: Invalid credentials, proxy issues
- Bot retries automatically after 60 seconds

## 📂 Important Files

```
enterprise_reddit_bot.py    # Main bot system (don't modify while running)
envActive                   # 24 account credentials
scraping_config.json        # 14 target subreddits
bot_content.json           # Post/comment templates (safe to edit)
bot_tracking.json          # Real-time stats (auto-generated)
enterprise_bot.log         # Detailed logs (auto-generated)
```

## 🎛️ Advanced Usage

### Run in Background
```bash
nohup python3 enterprise_reddit_bot.py > bot_output.log 2>&1 &
```

### Check Background Process
```bash
ps aux | grep enterprise_reddit_bot
```

### Kill Background Process
```bash
pkill -f enterprise_reddit_bot.py
```

## 📊 Success Metrics

After 1 hour, you should see approximately:
- **48 posts** created (2 per account)
- **120 comments** posted (5 per account)
- **800+ upvotes** (cross-engagement)
- **90%+ active accounts** (some may be rate limited temporarily)

After 24 hours:
- **1,100+ posts**
- **2,800+ comments**
- **19,000+ upvotes**

## 🔐 Safety Features

✅ Real-time rate limit monitoring
✅ Auto-pause when limits reached
✅ Per-account independent tracking
✅ Automatic error recovery
✅ Proxy rotation (one per account)
✅ Natural delay patterns (10-30s)

## 📞 Support Checklist

If issues arise:
1. ✅ Check `enterprise_bot.log` for errors
2. ✅ Review `bot_tracking.json` for account status
3. ✅ Verify proxies are working (check logs)
4. ✅ Confirm subreddit posting requirements
5. ✅ Check account karma levels
6. ✅ Verify credentials in `envActive`

## 🎉 Your System is Ready!

The bot is currently:
- ✅ Managing 24 accounts simultaneously
- ✅ Posting to 14 subreddits continuously
- ✅ Cross-engaging with upvotes and comments
- ✅ Monitoring rate limits in real-time
- ✅ Auto-recovering from errors
- ✅ Logging all activity

**Let it run and watch your Reddit presence grow! 🚀**

---

*For detailed documentation, see BOT_README.md*
