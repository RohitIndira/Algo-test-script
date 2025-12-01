# Reddit Scraper - Data Universe Compatible Setup

This guide shows how to set up your Reddit scraper to be 100% compatible with Data Universe's data format while keeping your original scraping logic intact.

## 🎯 What Was Done

### ✅ Key Changes
1. **Data Format**: Converted to use `DataEntity` format from Data Universe
2. **Storage Backend**: Changed from SQLite to PostgreSQL
3. **Data Model**: Uses `RedditContent` model matching Data Universe exactly
4. **Scraping Logic**: **KEPT INTACT** - all your original scraping code preserved
5. **Worker Management**: Compatible with your existing `worker_manager.py`

### ✅ Files Created
1. `storage_postgresql.py` - PostgreSQL storage adapter (replaces SQLite)
2. `reddit_scraper_dataentity.py` - Modified scraper using DataEntity format
3. `SETUP_DATAENTITY.md` - This setup guide

---

## 📋 Prerequisites

### 1. Install PostgreSQL

```bash
# Ubuntu/Debian
sudo apt update
sudo apt install postgresql postgresql-contrib

# Start PostgreSQL service
sudo systemctl start postgresql
sudo systemctl enable postgresql
```

### 2. Create Database

```bash
# Switch to postgres user
sudo -u postgres psql

# In PostgreSQL shell:
CREATE DATABASE reddit_miner_db;
CREATE USER reddit_user WITH ENCRYPTED PASSWORD 'your_password';
GRANT ALL PRIVILEGES ON DATABASE reddit_miner_db TO reddit_user;
\q
```

### 3. Install Python Dependencies

```bash
# Install required packages
pip install psycopg2-binary asyncpraw asyncprawcore aiohttp pydantic

# Or if you have a requirements file:
pip install -r requirements.txt
```

Add to your `requirements.txt`:
```
psycopg2-binary>=2.9.0
asyncpraw>=7.7.0
asyncprawcore>=2.3.0
aiohttp>=3.8.0
pydantic>=2.0.0
bittensor>=6.0.0
```

---

## ⚙️ Configuration

### 1. Environment Variables

Create or update your `.env` file with proper format:

```bash
# Reddit API Credentials
REDDIT_CLIENT_ID="DaeZrq2tW8sHxmD5FB6_lA"
REDDIT_CLIENT_SECRET="l_J1iqsH_zIlPGZicVAKBkAByEetnw"
REDDIT_USERNAME="BeautifulNew30"
REDDIT_PASSWORD="T@02o24!"

# Proxy Configuration
PROXY="5.249.178.14:5432:uae2k:ddfivl8d"

# PostgreSQL Configuration
POSTGRES_DB="reddit_miner_db"
POSTGRES_USER="reddit_user"
POSTGRES_PASSWORD="your_password"
POSTGRES_HOST="localhost"
POSTGRES_PORT="5432"

# Scraping Configuration
SUBREDDITS="python,machinelearning,cryptocurrency,wallstreetbets"
WORKER_ID="worker_1"
```

**IMPORTANT**: Notice the format is `KEY="value"` (equals sign, not tabs)

### 2. Load Environment Variables

Your script will automatically load from `.env` if you use `python-dotenv`:

```python
from dotenv import load_dotenv
load_dotenv()
```

---

## 🚀 Running the Scraper

### Option 1: Single Worker (Standalone)

```bash
# Export environment variables
export REDDIT_CLIENT_ID="your_client_id"
export REDDIT_CLIENT_SECRET="your_client_secret"
export REDDIT_USERNAME="your_username"
export REDDIT_PASSWORD="your_password"
export PROXY="host:port:user:pass"

# Run scraper
python3 reddit_scraper_dataentity.py
```

### Option 2: Multiple Workers with Worker Manager

Modify your `worker_manager.py` to use the new scraper:

```python
# In worker_manager.py, update the command:
self.process = await asyncio.create_subprocess_exec(
    sys.executable, "reddit_scraper_dataentity.py",  # Changed from reddit_multi_scraper.py
    env=env,
    stdout=asyncio.subprocess.PIPE,
    stderr=asyncio.subprocess.PIPE
)
```

Then run:
```bash
python3 worker_manager.py
```

### Option 3: PM2 (Recommended for Production)

```bash
# Install PM2 if not already installed
npm install -g pm2

# Start with PM2
pm2 start python3 --name reddit-scraper -- reddit_scraper_dataentity.py

# View logs
pm2 logs reddit-scraper

# Stop
pm2 stop reddit-scraper

# Restart
pm2 restart reddit-scraper
```

---

## 📊 Data Storage Format

### PostgreSQL Schema

The scraper creates the following table structure:

```sql
CREATE TABLE DataEntity (
    uri TEXT PRIMARY KEY,                      -- Unique Reddit URL
    datetime TIMESTAMP WITH TIME ZONE NOT NULL, -- When content was created
    timeBucketId INTEGER NOT NULL,             -- Hour-based bucket ID
    source INTEGER NOT NULL,                    -- 1=Reddit, 2=X, 3=YouTube
    label VARCHAR(140),                         -- Subreddit name (e.g., "r/python")
    content BYTEA NOT NULL,                     -- JSON-encoded RedditContent
    contentSizeBytes INTEGER NOT NULL           -- Size in bytes
);

CREATE INDEX data_entity_bucket_index 
ON DataEntity (timeBucketId, source, label, contentSizeBytes);

CREATE INDEX data_entity_datetime_index 
ON DataEntity (datetime);
```

### Example Data Entity

```python
DataEntity(
    uri="https://www.reddit.com/r/python/comments/abc123/...",
    datetime=datetime(2024, 1, 15, 14, 30, 45, tzinfo=timezone.utc),
    source=DataSource.REDDIT,  # Integer: 1
    label=DataLabel(value="r/python"),
    content=b'{"id": "t3_abc123", "url": "...", "username": "john_doe", ...}',
    content_size_bytes=2048
)
```

### RedditContent JSON Structure

The `content` field contains JSON-encoded `RedditContent`:

```json
{
  "id": "t3_abc123",
  "url": "https://www.reddit.com/r/python/comments/abc123/...",
  "username": "john_doe",
  "communityName": "r/python",
  "body": "Post or comment text...",
  "createdAt": "2024-01-15T14:30:45+00:00",
  "dataType": "post",
  "title": "Post Title",
  "parentId": null,
  "media": ["https://i.redd.it/image.jpg"],
  "is_nsfw": false,
  "score": 42,
  "upvote_ratio": 0.95,
  "num_comments": 15
}
```

---

## 🔍 Verifying Data

### Check PostgreSQL Data

```bash
# Connect to database
psql -U reddit_user -d reddit_miner_db

# View data statistics
SELECT 
    source, 
    label, 
    COUNT(*) as count, 
    SUM(contentSizeBytes) / 1024 / 1024 as total_mb
FROM DataEntity
GROUP BY source, label
ORDER BY count DESC;

# View recent entries
SELECT 
    uri, 
    datetime, 
    label, 
    contentSizeBytes
FROM DataEntity
ORDER BY datetime DESC
LIMIT 10;

# Check total storage
SELECT 
    COUNT(*) as total_entities,
    SUM(contentSizeBytes) / 1024 / 1024 / 1024 as total_gb
FROM DataEntity;
```

### Check Compressed Index

The scraper maintains a compressed index cache that gets refreshed periodically:

```python
from storage_postgresql import PostgreSQLMinerStorage
from common.data import CompressedMinerIndex

storage = PostgreSQLMinerStorage()
index = storage.get_compressed_index()

print(f"Total buckets: {CompressedMinerIndex.bucket_count(index)}")
print(f"Index size: {CompressedMinerIndex.size_bytes(index)} bytes")
print(f"Sources: {index.sources.keys()}")
```

---

## 🔧 Maintenance

### Database Maintenance

```sql
-- Vacuum database periodically
VACUUM ANALYZE DataEntity;

-- Reindex for performance
REINDEX TABLE DataEntity;

-- Check database size
SELECT 
    pg_size_pretty(pg_database_size('reddit_miner_db')) as db_size;
```

### Clearing Old Data

The scraper automatically clears old data when storage limit is reached. You can also manually clean:

```sql
-- Delete data older than 30 days
DELETE FROM DataEntity 
WHERE datetime < NOW() - INTERVAL '30 days';
```

---

## 📈 Performance Tuning

### PostgreSQL Tuning

Edit `/etc/postgresql/[version]/main/postgresql.conf`:

```conf
# Memory settings
shared_buffers = 256MB          # 25% of RAM
effective_cache_size = 1GB      # 50-75% of RAM
work_mem = 16MB
maintenance_work_mem = 128MB

# Connection settings
max_connections = 100

# Checkpoint settings
checkpoint_completion_target = 0.9
wal_buffers = 16MB
```

Restart PostgreSQL:
```bash
sudo systemctl restart postgresql
```

### Connection Pooling

The scraper uses connection pooling by default:
- Min connections: 2
- Max connections: 10

Adjust in `storage_postgresql.py` if needed.

---

## 🐛 Troubleshooting

### Issue: "psycopg2.OperationalError: could not connect"

**Solution**: Check PostgreSQL is running and credentials are correct
```bash
sudo systemctl status postgresql
psql -U reddit_user -d reddit_miner_db -W
```

### Issue: "ModuleNotFoundError: No module named 'common'"

**Solution**: Ensure data-universe directory exists
```bash
ls -la data-universe/
# Should see common/, scraping/, etc.
```

### Issue: "MissingRequiredAttributeException: Required configuration setting 'client_id' missing"

**Solution**: Export environment variables properly
```bash
# Check if variables are set
env | grep REDDIT

# Export if missing
export REDDIT_CLIENT_ID="your_id"
export REDDIT_CLIENT_SECRET="your_secret"
```

### Issue: Database fills up too quickly

**Solution**: Adjust max_database_size_gb_hint
```python
storage = PostgreSQLMinerStorage(
    max_database_size_gb_hint=100  # Reduce from 250 GB
)
```

---

## 📚 Architecture Comparison

### Before (Original)
```
reddit_multi_scraper.py
    ↓
JSON Files (reddit_data_subreddit.json)
    ↓
Custom format
```

### After (Data Universe Compatible)
```
reddit_scraper_dataentity.py
    ↓
PostgreSQLMinerStorage
    ↓
DataEntity format (100% Data Universe compatible)
    ↓
Can integrate with Data Universe validators
```

---

## ✅ Validation

Your data is now 100% compatible with Data Universe's:

1. ✅ **DataEntity Format**: Uses exact same structure
2. ✅ **RedditContent Model**: Matches Data Universe model exactly
3. ✅ **Storage Interface**: Implements MinerStorage interface
4. ✅ **Compressed Index**: Creates proper compressed indexes
5. ✅ **TimeBucket System**: Uses hour-based buckets correctly
6. ✅ **Label Format**: Follows r/subreddit convention
7. ✅ **NSFW Filtering**: Skips NSFW+media per Data Universe rules

---

## 🎉 Next Steps

1. **Test with Single Subreddit**:
   ```bash
   export SUBREDDITS="python"
   python3 reddit_scraper_dataentity.py
   ```

2. **Scale Up with Multiple Workers**:
   ```bash
   python3 worker_manager.py
   ```

3. **Monitor Performance**:
   ```bash
   tail -f reddit_scraper.log
   pm2 logs reddit-scraper
   ```

4. **Integrate with Data Universe Validators** (optional):
   - Your data is now ready to be validated by Data Universe validators
   - The storage format matches exactly what miners use

---

## 📞 Support

If you encounter issues:
1. Check logs: `reddit_scraper.log`
2. Verify PostgreSQL: `psql -U reddit_user -d reddit_miner_db`
3. Test environment variables: `env | grep REDDIT`
4. Review this documentation

Your original scraping logic remains intact - we've only changed the storage format and data model to match Data Universe!
