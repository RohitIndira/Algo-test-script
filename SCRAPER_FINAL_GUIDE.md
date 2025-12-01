# Reddit Multi-Scraper - Final Guide

## 🎯 Main Scraper: reddit_multi_scraper.py

### ✅ Complete Features

1. **✅ Complete Nested Comment Collection**
   - Fetches ALL comments including nested replies (child to child)
   - Full tree structure with depth, parent_id, reply_ids

2. **✅ Rate Limit Management**
   - Tracks x-ratelimit headers (remaining, reset, used)
   - Auto-adjusts delays based on quota
   - Pauses when remaining ≤ 50

3. **✅ 429 Cooldown**
   - Exponential backoff: 60s → 120s → 240s → 300s max
   - Automatic recovery

4. **✅ Priority Job Logic**
   - Priority 1: Label only → all posts from subreddit
   - Priority 2: Label + Keyword → label first, then keyword search
