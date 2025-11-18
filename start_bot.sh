#!/bin/bash
# Enterprise Reddit Bot Startup Script

echo "=================================="
echo "Enterprise Reddit Bot System"
echo "=================================="
echo ""

# Check if required files exist
echo "Checking required files..."

if [ ! -f "enterprise_reddit_bot.py" ]; then
    echo "❌ Error: enterprise_reddit_bot.py not found"
    exit 1
fi

if [ ! -f "envActive" ]; then
    echo "❌ Error: envActive file not found"
    exit 1
fi

if [ ! -f "scraping_config.json" ]; then
    echo "❌ Error: scraping_config.json not found"
    exit 1
fi

if [ ! -f "bot_content.json" ]; then
    echo "⚠️  Warning: bot_content.json not found, will be auto-created"
fi

echo "✅ All required files present"
echo ""

# Check Python and dependencies
echo "Checking Python environment..."

if ! command -v python3 &> /dev/null; then
    echo "❌ Error: python3 not found"
    exit 1
fi

echo "✅ Python3 found: $(python3 --version)"
echo ""

# Check for asyncpraw
echo "Checking dependencies..."
python3 -c "import asyncpraw" 2>/dev/null
if [ $? -ne 0 ]; then
    echo "❌ Error: asyncpraw not installed"
    echo "Install with: pip install asyncpraw"
    exit 1
fi

python3 -c "import aiohttp" 2>/dev/null
if [ $? -ne 0 ]; then
    echo "❌ Error: aiohttp not installed"
    echo "Install with: pip install aiohttp"
    exit 1
fi

echo "✅ Dependencies installed"
echo ""

# Count accounts and subreddits
ACCOUNT_COUNT=$(grep -c "username" envActive)
SUBREDDIT_COUNT=$(jq '. | length' scraping_config.json)

echo "Configuration Summary:"
echo "  📊 Accounts: $ACCOUNT_COUNT"
echo "  📊 Subreddits: $SUBREDDIT_COUNT"
echo "  📊 Expected Posts/Hour: $((ACCOUNT_COUNT * 2))"
echo "  📊 Expected Comments/Hour: $((ACCOUNT_COUNT * 5))"
echo ""

# Prompt user
read -p "Start the bot? (y/n): " -n 1 -r
echo ""

if [[ ! $REPLY =~ ^[Yy]$ ]]; then
    echo "Cancelled."
    exit 0
fi

echo ""
echo "🚀 Starting Enterprise Reddit Bot..."
echo "📝 Logs: enterprise_bot.log"
echo "📊 Tracking: bot_tracking.json"
echo "⏹️  Stop with: Ctrl+C"
echo ""
echo "=================================="
echo ""

# Start the bot
python3 enterprise_reddit_bot.py

echo ""
echo "Bot stopped."
