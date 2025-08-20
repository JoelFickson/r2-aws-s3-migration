# R2 to AWS S3 Migration Tool

A robust Python tool for migrating files from Cloudflare R2 to AWS S3 with support for large files, rate limiting, and resumable transfers.

## Features

- **Large File Support**: Handles files of any size with multipart upload for files >100MB
- **Rate Limiting**: Respects AWS API rate limits to prevent throttling
- **Resumable Transfers**: Save and resume migration state if interrupted
- **Parallel Processing**: Concurrent file transfers with configurable worker threads
- **Progress Tracking**: Real-time progress bars and detailed logging
- **Verification**: Verify migrated files by comparing metadata
- **Error Handling**: Automatic retries with exponential backoff
- **Dry Run Mode**: Preview migration without transferring files

## Installation

### Option 1: Install as Package

```bash
cd tools/r2-aws-migrate
pip install -e .
```

### Option 2: Direct Usage

```bash
cd tools/r2-aws-migrate
pip install -r requirements.txt
python src/migrate.py --help
```

## Configuration

### Environment Variables

Copy `.env.example` to `.env` and configure. The script automatically loads `.env` from the project directory:

```bash
# Cloudflare R2 Configuration
R2_ENDPOINT=https://YOUR_ACCOUNT_ID.r2.cloudflarestorage.com
R2_ACCESS_KEY_ID=your_r2_access_key_id
R2_SECRET_ACCESS_KEY=your_r2_secret_access_key
R2_BUCKET_NAME=your-r2-bucket-name
R2_REGION=auto

# AWS S3 Configuration
AWS_ACCESS_KEY_ID=your_aws_access_key_id
AWS_SECRET_ACCESS_KEY=your_aws_secret_access_key
AWS_BUCKET_NAME=your-s3-bucket-name
AWS_REGION=us-east-1

# Migration Settings (Optional)
MAX_WORKERS=10
MAX_RETRIES=3
REQUESTS_PER_SECOND=100
```

### JSON Configuration File

Alternatively, copy `config.sample.json` to `config.json` and edit:

```bash
cp config.sample.json config.json
# Edit config.json with your credentials
```

Example config.json:
```json
{
  "r2_endpoint": "https://YOUR_ACCOUNT_ID.r2.cloudflarestorage.com",
  "r2_access_key_id": "your_r2_access_key_id",
  "r2_secret_access_key": "your_r2_secret_access_key",
  "r2_bucket_name": "your-r2-bucket-name",
  "r2_region": "auto",
  "aws_access_key_id": "your_aws_access_key_id",
  "aws_secret_access_key": "your_aws_secret_access_key",
  "aws_bucket_name": "your-s3-bucket-name",
  "aws_region": "us-east-1",
  "max_workers": 10,
  "max_retries": 3,
  "requests_per_second": 100
}
```

## Usage

### Basic Migration

```bash
# Using environment variables
python src/migrate.py

# Using config file
python src/migrate.py --config config.json
```

### Advanced Options

```bash
# Migrate files with specific prefix
python src/migrate.py --prefix "uploads/2024/"

# Dry run to preview migration
python src/migrate.py --dry-run

# Set custom worker count and rate limit
python src/migrate.py --workers 20 --rate-limit 200

# Resume interrupted migration
python src/migrate.py --resume

# Verify migrated files
python src/migrate.py --verify

# Clean up source after migration (use with caution!)
python src/migrate.py --cleanup
```

## Command Line Options

- `--config`: Path to JSON configuration file
- `--prefix`: Only migrate files with this prefix
- `--resume`: Resume from previous migration state (default: True)
- `--dry-run`: List files without migrating
- `--verify`: Verify migration by comparing files
- `--cleanup`: Delete migrated files from source (use with caution!)
- `--workers`: Number of parallel workers (default: 10)
- `--rate-limit`: Requests per second limit (default: 100)

## Migration Process

1. **Discovery**: Lists all files in R2 bucket
2. **State Management**: Saves progress to `migration_state.pkl`
3. **Transfer**: 
   - Small files (<100MB): Direct copy
   - Large files (≥100MB): Multipart upload with chunking
4. **Verification**: Compares ETags and file sizes
5. **Logging**: Detailed logs in `migration.log` and errors in `migration_errors.log`

## Performance Considerations

### Rate Limiting

The tool implements rate limiting to prevent AWS API throttling:
- Default: 100 requests/second
- Adjustable via `--rate-limit` or `REQUESTS_PER_SECOND` env var

### Parallel Processing

- Default: 10 concurrent workers
- Increase for better throughput: `--workers 20`
- Monitor AWS CloudWatch for throttling

### Large Files

Files larger than 100MB use multipart upload:
- 8MB chunks by default
- Automatic retry on part failure
- Progress tracking per part

## Monitoring

### Log Files

- `migration.log`: General migration progress and info
- `migration_errors.log`: Failed transfers and errors
- `migration_state.pkl`: Persistent state for resume capability

### Progress Tracking

- Real-time progress bar with tqdm
- File count and data transferred metrics
- Average throughput calculation

## Error Handling

- **Automatic Retries**: 3 attempts with exponential backoff
- **Connection Issues**: Handles network interruptions gracefully
- **State Persistence**: Can resume after crashes or interruptions
- **Validation**: Checks file integrity after transfer

## Best Practices

1. **Test First**: Run with `--dry-run` to preview
2. **Start Small**: Test with a specific `--prefix` first
3. **Monitor Logs**: Check both log files regularly
4. **Verify Migration**: Use `--verify` before cleanup
5. **Gradual Scaling**: Start with fewer workers, increase gradually

## Troubleshooting

### Common Issues

1. **Rate Limiting**: Reduce `--rate-limit` if seeing 429 errors
2. **Memory Usage**: Reduce `--workers` for large file counts
3. **Network Timeouts**: Check internet connection stability
4. **Authentication**: Verify credentials in environment/config

### Debug Mode

Enable detailed logging:

```python
# In src/migrate.py, change logging level
logging.basicConfig(level=logging.DEBUG)
```

## Safety Features

- **No Deletion by Default**: Source files are never deleted unless `--cleanup` is used
- **Verification Required**: Cleanup requires verification and confirmation
- **State Preservation**: Migration state saved continuously
- **Duplicate Detection**: Skips files already in destination

## License

MIT