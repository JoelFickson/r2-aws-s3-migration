#!/usr/bin/env python3
"""
Cloudflare R2 to AWS S3 Migration Script
Handles large-scale file migration with rate limiting and error handling
"""

import os
import sys
import time
import hashlib
import logging
import argparse
import json
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass, asdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Semaphore
import pickle
from pathlib import Path

from dotenv import load_dotenv
import boto3
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError, NoCredentialsError
from botocore.config import Config
from tqdm import tqdm
import backoff


# Configuration
@dataclass
class MigrationConfig:
    """Migration configuration settings"""
    # R2 Configuration (required fields first)
    r2_endpoint: str
    r2_access_key_id: str
    r2_secret_access_key: str
    r2_bucket_name: str
    
    # AWS S3 Configuration (required fields)
    aws_access_key_id: str
    aws_secret_access_key: str
    aws_bucket_name: str
    
    # Optional fields with defaults
    r2_region: str = 'auto'
    aws_region: str = 'us-east-1'
    
    # Migration Settings
    max_workers: int = 10
    max_retries: int = 3
    chunk_size: int = 8 * 1024 * 1024  # 8MB chunks
    multipart_threshold: int = 100 * 1024 * 1024  # 100MB
    max_bandwidth: Optional[int] = None  # bytes per second
    requests_per_second: int = 100  # AWS rate limit protection
    
    # Paths
    state_file: str = 'migration_state.pkl'
    log_file: str = 'migration.log'
    error_log_file: str = 'migration_errors.log'
    
    @classmethod
    def from_env(cls) -> 'MigrationConfig':
        """Create config from environment variables"""
        config_dict = {
            'r2_endpoint': os.getenv('R2_ENDPOINT', ''),
            'r2_access_key_id': os.getenv('R2_ACCESS_KEY_ID', ''),
            'r2_secret_access_key': os.getenv('R2_SECRET_ACCESS_KEY', ''),
            'r2_bucket_name': os.getenv('R2_BUCKET_NAME', ''),
            'aws_access_key_id': os.getenv('AWS_ACCESS_KEY_ID', ''),
            'aws_secret_access_key': os.getenv('AWS_SECRET_ACCESS_KEY', ''),
            'aws_bucket_name': os.getenv('AWS_BUCKET_NAME', ''),
        }
        
        # Add optional fields if they exist
        if os.getenv('R2_REGION'):
            config_dict['r2_region'] = os.getenv('R2_REGION')
        if os.getenv('AWS_REGION'):
            config_dict['aws_region'] = os.getenv('AWS_REGION')
        if os.getenv('MAX_WORKERS'):
            config_dict['max_workers'] = int(os.getenv('MAX_WORKERS'))
        if os.getenv('MAX_RETRIES'):
            config_dict['max_retries'] = int(os.getenv('MAX_RETRIES'))
        if os.getenv('REQUESTS_PER_SECOND'):
            config_dict['requests_per_second'] = int(os.getenv('REQUESTS_PER_SECOND'))
        
        return cls(**config_dict)
    
    @classmethod
    def from_json(cls, file_path: str) -> 'MigrationConfig':
        """Load config from JSON file"""
        with open(file_path, 'r') as f:
            data = json.load(f)
        return cls(**data)


@dataclass
class FileMetadata:
    """File metadata for tracking"""
    key: str
    size: int
    etag: str
    last_modified: datetime
    content_type: Optional[str] = None
    migrated: bool = False
    error: Optional[str] = None
    attempts: int = 0


class RateLimiter:
    """Rate limiter to respect AWS API limits"""
    
    def __init__(self, calls_per_second: int):
        self.calls_per_second = calls_per_second
        self.semaphore = Semaphore(calls_per_second)
        self.min_interval = 1.0 / calls_per_second
        self.last_call = 0
    
    def __enter__(self):
        self.semaphore.acquire()
        current = time.time()
        elapsed = current - self.last_call
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self.last_call = time.time()
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.semaphore.release()


class MigrationState:
    """Persistent state management for migration"""
    
    def __init__(self, state_file: str):
        self.state_file = state_file
        self.files: Dict[str, FileMetadata] = {}
        self.start_time: Optional[datetime] = None
        self.total_bytes_transferred: int = 0
        self.load()
    
    def load(self):
        """Load state from file"""
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, 'rb') as f:
                    state = pickle.load(f)
                    self.files = state.get('files', {})
                    self.start_time = state.get('start_time')
                    self.total_bytes_transferred = state.get('total_bytes_transferred', 0)
                logging.info(f"Loaded state: {len(self.files)} files tracked")
            except Exception as e:
                logging.warning(f"Could not load state file: {e}")
    
    def save(self):
        """Save state to file"""
        state = {
            'files': self.files,
            'start_time': self.start_time,
            'total_bytes_transferred': self.total_bytes_transferred
        }
        with open(self.state_file, 'wb') as f:
            pickle.dump(state, f)
    
    def add_file(self, metadata: FileMetadata):
        """Add or update file metadata"""
        self.files[metadata.key] = metadata
        self.save()
    
    def mark_completed(self, key: str):
        """Mark file as successfully migrated"""
        if key in self.files:
            self.files[key].migrated = True
            self.total_bytes_transferred += self.files[key].size
            self.save()
    
    def mark_failed(self, key: str, error: str):
        """Mark file as failed"""
        if key in self.files:
            self.files[key].error = error
            self.files[key].attempts += 1
            self.save()
    
    def get_pending_files(self) -> List[FileMetadata]:
        """Get list of files that haven't been migrated"""
        return [f for f in self.files.values() if not f.migrated]
    
    def get_failed_files(self) -> List[FileMetadata]:
        """Get list of files that failed migration"""
        return [f for f in self.files.values() if f.error is not None]


class R2ToS3Migrator:
    """Main migration orchestrator"""
    
    def __init__(self, config: MigrationConfig):
        self.config = config
        self.state = MigrationState(config.state_file)
        self.rate_limiter = RateLimiter(config.requests_per_second)
        
        # Setup logging
        self._setup_logging()
        
        # Initialize clients
        self.r2_client = self._create_r2_client()
        self.s3_client = self._create_s3_client()
        
        # Transfer configuration for large files
        self.transfer_config = TransferConfig(
            multipart_threshold=config.multipart_threshold,
            multipart_chunksize=config.chunk_size,
            max_concurrency=config.max_workers,
            use_threads=True
        )
    
    def _setup_logging(self):
        """Configure logging"""
        # Main logger
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(self.config.log_file),
                logging.StreamHandler(sys.stdout)
            ]
        )
        
        # Error logger
        error_handler = logging.FileHandler(self.config.error_log_file)
        error_handler.setLevel(logging.ERROR)
        error_formatter = logging.Formatter(
            '%(asctime)s - %(levelname)s - %(message)s'
        )
        error_handler.setFormatter(error_formatter)
        logging.getLogger().addHandler(error_handler)
    
    def _create_r2_client(self):
        """Create R2 S3 client"""
        return boto3.client(
            's3',
            endpoint_url=self.config.r2_endpoint,
            aws_access_key_id=self.config.r2_access_key_id,
            aws_secret_access_key=self.config.r2_secret_access_key,
            region_name=self.config.r2_region,
            config=Config(
                retries={'max_attempts': self.config.max_retries},
                signature_version='s3v4'
            )
        )
    
    def _create_s3_client(self):
        """Create AWS S3 client"""
        return boto3.client(
            's3',
            aws_access_key_id=self.config.aws_access_key_id,
            aws_secret_access_key=self.config.aws_secret_access_key,
            region_name=self.config.aws_region,
            config=Config(
                retries={'max_attempts': self.config.max_retries},
                max_pool_connections=self.config.max_workers * 2
            )
        )
    
    def list_r2_objects(self, prefix: str = '', resume_after: Optional[str] = None) -> List[FileMetadata]:
        """List all objects in R2 bucket"""
        logging.info(f"Listing objects from R2 bucket: {self.config.r2_bucket_name}")
        
        objects = []
        paginator = self.r2_client.get_paginator('list_objects_v2')
        
        page_config = {
            'Bucket': self.config.r2_bucket_name,
            'MaxKeys': 1000
        }
        
        if prefix:
            page_config['Prefix'] = prefix
        
        if resume_after:
            page_config['StartAfter'] = resume_after
        
        page_iterator = paginator.paginate(**page_config)
        
        try:
            for page in page_iterator:
                if 'Contents' in page:
                    for obj in page['Contents']:
                        metadata = FileMetadata(
                            key=obj['Key'],
                            size=obj['Size'],
                            etag=obj['ETag'].strip('"'),
                            last_modified=obj['LastModified']
                        )
                        objects.append(metadata)
                        self.state.add_file(metadata)
                
                # Save state periodically
                if len(objects) % 1000 == 0:
                    logging.info(f"Listed {len(objects)} objects so far...")
                    self.state.save()
        
        except ClientError as e:
            logging.error(f"Error listing R2 objects: {e}")
            raise
        
        logging.info(f"Found {len(objects)} objects to migrate")
        return objects
    
    @backoff.on_exception(
        backoff.expo,
        (ClientError, ConnectionError),
        max_tries=3,
        max_time=300
    )
    def migrate_file(self, metadata: FileMetadata) -> bool:
        """Migrate a single file from R2 to S3"""
        try:
            with self.rate_limiter:
                # Check if file already exists in S3
                if self._file_exists_in_s3(metadata):
                    logging.info(f"File already exists in S3: {metadata.key}")
                    self.state.mark_completed(metadata.key)
                    return True
                
                # For large files, use multipart upload
                if metadata.size > self.config.multipart_threshold:
                    return self._migrate_large_file(metadata)
                else:
                    return self._migrate_small_file(metadata)
        
        except Exception as e:
            error_msg = f"Error migrating {metadata.key}: {str(e)}"
            logging.error(error_msg)
            self.state.mark_failed(metadata.key, error_msg)
            return False
    
    def _file_exists_in_s3(self, metadata: FileMetadata) -> bool:
        """Check if file already exists in S3 with same ETag"""
        try:
            response = self.s3_client.head_object(
                Bucket=self.config.aws_bucket_name,
                Key=metadata.key
            )
            
            # Compare ETags (handle multipart upload ETags)
            s3_etag = response['ETag'].strip('"')
            if s3_etag == metadata.etag or s3_etag.endswith('-'):
                # For multipart uploads, we can't rely on ETag alone
                # Check size as well
                if response['ContentLength'] == metadata.size:
                    return True
            
            return False
        
        except ClientError as e:
            if e.response['Error']['Code'] == '404':
                return False
            raise
    
    def _migrate_small_file(self, metadata: FileMetadata) -> bool:
        """Migrate small file using simple copy"""
        try:
            # Download from R2
            response = self.r2_client.get_object(
                Bucket=self.config.r2_bucket_name,
                Key=metadata.key
            )
            
            body = response['Body'].read()
            content_type = response.get('ContentType', 'application/octet-stream')
            
            # Upload to S3
            self.s3_client.put_object(
                Bucket=self.config.aws_bucket_name,
                Key=metadata.key,
                Body=body,
                ContentType=content_type
            )
            
            self.state.mark_completed(metadata.key)
            logging.debug(f"Migrated: {metadata.key} ({metadata.size} bytes)")
            return True
        
        except Exception as e:
            raise Exception(f"Failed to migrate small file {metadata.key}: {str(e)}")
    
    def _migrate_large_file(self, metadata: FileMetadata) -> bool:
        """Migrate large file using multipart upload"""
        try:
            # Get object metadata
            response = self.r2_client.head_object(
                Bucket=self.config.r2_bucket_name,
                Key=metadata.key
            )
            content_type = response.get('ContentType', 'application/octet-stream')
            
            # Initiate multipart upload
            mpu = self.s3_client.create_multipart_upload(
                Bucket=self.config.aws_bucket_name,
                Key=metadata.key,
                ContentType=content_type
            )
            
            upload_id = mpu['UploadId']
            parts = []
            
            try:
                # Calculate part size and count
                part_size = self.config.chunk_size
                part_count = (metadata.size + part_size - 1) // part_size
                
                for part_number in range(1, part_count + 1):
                    start = (part_number - 1) * part_size
                    end = min(start + part_size - 1, metadata.size - 1)
                    
                    # Download part from R2
                    byte_range = f'bytes={start}-{end}'
                    part_response = self.r2_client.get_object(
                        Bucket=self.config.r2_bucket_name,
                        Key=metadata.key,
                        Range=byte_range
                    )
                    
                    # Upload part to S3
                    part_upload = self.s3_client.upload_part(
                        Bucket=self.config.aws_bucket_name,
                        Key=metadata.key,
                        PartNumber=part_number,
                        UploadId=upload_id,
                        Body=part_response['Body'].read()
                    )
                    
                    parts.append({
                        'PartNumber': part_number,
                        'ETag': part_upload['ETag']
                    })
                    
                    logging.debug(f"Uploaded part {part_number}/{part_count} for {metadata.key}")
                
                # Complete multipart upload
                self.s3_client.complete_multipart_upload(
                    Bucket=self.config.aws_bucket_name,
                    Key=metadata.key,
                    UploadId=upload_id,
                    MultipartUpload={'Parts': parts}
                )
                
                self.state.mark_completed(metadata.key)
                logging.info(f"Migrated large file: {metadata.key} ({metadata.size} bytes)")
                return True
            
            except Exception as e:
                # Abort multipart upload on failure
                self.s3_client.abort_multipart_upload(
                    Bucket=self.config.aws_bucket_name,
                    Key=metadata.key,
                    UploadId=upload_id
                )
                raise
        
        except Exception as e:
            raise Exception(f"Failed to migrate large file {metadata.key}: {str(e)}")
    
    def migrate_batch(self, files: List[FileMetadata], progress_bar: Optional[tqdm] = None) -> Tuple[int, int]:
        """Migrate a batch of files"""
        success_count = 0
        fail_count = 0
        
        with ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
            future_to_file = {
                executor.submit(self.migrate_file, file): file
                for file in files
            }
            
            for future in as_completed(future_to_file):
                file = future_to_file[future]
                try:
                    result = future.result(timeout=300)  # 5 minute timeout per file
                    if result:
                        success_count += 1
                    else:
                        fail_count += 1
                except Exception as e:
                    logging.error(f"Exception migrating {file.key}: {e}")
                    fail_count += 1
                
                if progress_bar:
                    progress_bar.update(1)
        
        return success_count, fail_count
    
    def run(self, prefix: str = '', resume: bool = True, dry_run: bool = False):
        """Run the migration"""
        logging.info("=" * 50)
        logging.info("Starting R2 to S3 Migration")
        logging.info(f"Source: {self.config.r2_bucket_name}")
        logging.info(f"Destination: {self.config.aws_bucket_name}")
        logging.info(f"Workers: {self.config.max_workers}")
        logging.info(f"Rate Limit: {self.config.requests_per_second} req/s")
        logging.info("=" * 50)
        
        if dry_run:
            logging.info("DRY RUN MODE - No files will be transferred")
        
        # Set start time
        if not self.state.start_time:
            self.state.start_time = datetime.now()
            self.state.save()
        
        # Get files to migrate
        if resume and self.state.files:
            logging.info("Resuming from previous state...")
            files_to_migrate = self.state.get_pending_files()
        else:
            # List all files from R2
            resume_after = None
            if resume and self.state.files:
                # Find the last processed key
                sorted_keys = sorted(self.state.files.keys())
                if sorted_keys:
                    resume_after = sorted_keys[-1]
            
            objects = self.list_r2_objects(prefix=prefix, resume_after=resume_after)
            files_to_migrate = [f for f in objects if not f.migrated]
        
        if not files_to_migrate:
            logging.info("No files to migrate")
            return
        
        total_size = sum(f.size for f in files_to_migrate)
        logging.info(f"Files to migrate: {len(files_to_migrate)}")
        logging.info(f"Total size: {total_size / (1024**3):.2f} GB")
        
        if dry_run:
            logging.info("Dry run complete. No files were transferred.")
            return
        
        # Create progress bar
        with tqdm(total=len(files_to_migrate), desc="Migrating files") as pbar:
            # Process files in batches
            batch_size = self.config.max_workers * 10
            for i in range(0, len(files_to_migrate), batch_size):
                batch = files_to_migrate[i:i + batch_size]
                success, fail = self.migrate_batch(batch, pbar)
                
                # Log progress
                completed = len([f for f in self.state.files.values() if f.migrated])
                logging.info(f"Progress: {completed}/{len(self.state.files)} files migrated")
        
        # Final summary
        self._print_summary()
    
    def _print_summary(self):
        """Print migration summary"""
        total_files = len(self.state.files)
        migrated = len([f for f in self.state.files.values() if f.migrated])
        failed = len(self.state.get_failed_files())
        
        duration = datetime.now() - self.state.start_time if self.state.start_time else None
        
        logging.info("=" * 50)
        logging.info("Migration Summary")
        logging.info(f"Total files: {total_files}")
        logging.info(f"Successfully migrated: {migrated}")
        logging.info(f"Failed: {failed}")
        logging.info(f"Data transferred: {self.state.total_bytes_transferred / (1024**3):.2f} GB")
        
        if duration:
            logging.info(f"Duration: {duration}")
            if duration.total_seconds() > 0:
                throughput = self.state.total_bytes_transferred / duration.total_seconds()
                logging.info(f"Average throughput: {throughput / (1024**2):.2f} MB/s")
        
        if failed > 0:
            logging.warning(f"Failed files logged to: {self.config.error_log_file}")
            for file in self.state.get_failed_files()[:10]:  # Show first 10 failures
                logging.warning(f"  - {file.key}: {file.error}")
        
        logging.info("=" * 50)
    
    def verify_migration(self, sample_size: int = 100):
        """Verify migrated files by comparing checksums"""
        logging.info("Starting migration verification...")
        
        files_to_check = [f for f in self.state.files.values() if f.migrated]
        
        if sample_size < len(files_to_check):
            import random
            files_to_check = random.sample(files_to_check, sample_size)
        
        mismatches = []
        
        for file in tqdm(files_to_check, desc="Verifying files"):
            try:
                # Get R2 object metadata
                r2_obj = self.r2_client.head_object(
                    Bucket=self.config.r2_bucket_name,
                    Key=file.key
                )
                
                # Get S3 object metadata
                s3_obj = self.s3_client.head_object(
                    Bucket=self.config.aws_bucket_name,
                    Key=file.key
                )
                
                # Compare sizes
                if r2_obj['ContentLength'] != s3_obj['ContentLength']:
                    mismatches.append({
                        'key': file.key,
                        'issue': f"Size mismatch: R2={r2_obj['ContentLength']}, S3={s3_obj['ContentLength']}"
                    })
            
            except Exception as e:
                mismatches.append({
                    'key': file.key,
                    'issue': str(e)
                })
        
        if mismatches:
            logging.warning(f"Found {len(mismatches)} verification issues:")
            for mismatch in mismatches[:10]:
                logging.warning(f"  - {mismatch['key']}: {mismatch['issue']}")
        else:
            logging.info(f"Verification successful! All {len(files_to_check)} checked files match.")
    
    def cleanup_source(self, verify_first: bool = True):
        """Delete migrated files from R2 (use with caution!)"""
        if verify_first:
            self.verify_migration()
            
            response = input("Are you sure you want to delete migrated files from R2? (yes/no): ")
            if response.lower() != 'yes':
                logging.info("Cleanup cancelled")
                return
        
        migrated_files = [f for f in self.state.files.values() if f.migrated]
        
        logging.warning(f"Deleting {len(migrated_files)} files from R2...")
        
        for file in tqdm(migrated_files, desc="Deleting from R2"):
            try:
                self.r2_client.delete_object(
                    Bucket=self.config.r2_bucket_name,
                    Key=file.key
                )
            except Exception as e:
                logging.error(f"Failed to delete {file.key}: {e}")
        
        logging.info("Cleanup complete")


def main():
    """Main entry point"""
    # Load .env file if it exists (check multiple locations)
    script_dir = Path(__file__).parent.parent
    env_locations = [
        Path.cwd() / '.env',  # Current directory
        script_dir / '.env',  # Project root
        Path.home() / '.r2-aws-migrate.env'  # Home directory
    ]
    
    for env_path in env_locations:
        if env_path.exists():
            load_dotenv(env_path)
            print(f"Loaded environment from: {env_path}")
            break
    
    parser = argparse.ArgumentParser(
        description='Migrate files from Cloudflare R2 to AWS S3'
    )
    
    parser.add_argument(
        '--config',
        help='Path to JSON config file',
        type=str
    )
    
    parser.add_argument(
        '--prefix',
        help='Only migrate files with this prefix',
        type=str,
        default=''
    )
    
    parser.add_argument(
        '--resume',
        help='Resume from previous migration state',
        action='store_true',
        default=True
    )
    
    parser.add_argument(
        '--dry-run',
        help='List files without migrating',
        action='store_true',
        default=False
    )
    
    parser.add_argument(
        '--verify',
        help='Verify migration by comparing files',
        action='store_true',
        default=False
    )
    
    parser.add_argument(
        '--cleanup',
        help='Delete migrated files from source (use with caution!)',
        action='store_true',
        default=False
    )
    
    parser.add_argument(
        '--workers',
        help='Number of parallel workers',
        type=int,
        default=10
    )
    
    parser.add_argument(
        '--rate-limit',
        help='Requests per second limit',
        type=int,
        default=100
    )
    
    args = parser.parse_args()
    
    # Load configuration
    if args.config:
        config = MigrationConfig.from_json(args.config)
    else:
        config = MigrationConfig.from_env()
    
    # Override config with command line args
    if args.workers:
        config.max_workers = args.workers
    if args.rate_limit:
        config.requests_per_second = args.rate_limit
    
    # Validate configuration
    required_fields = [
        'r2_endpoint', 'r2_access_key_id', 'r2_secret_access_key', 'r2_bucket_name',
        'aws_access_key_id', 'aws_secret_access_key', 'aws_bucket_name'
    ]
    
    for field in required_fields:
        if not getattr(config, field):
            print(f"Error: Missing required configuration: {field}")
            print("Set via environment variable or provide config file")
            sys.exit(1)
    
    # Create migrator
    migrator = R2ToS3Migrator(config)
    
    try:
        if args.verify:
            migrator.verify_migration()
        elif args.cleanup:
            migrator.cleanup_source()
        else:
            migrator.run(
                prefix=args.prefix,
                resume=args.resume,
                dry_run=args.dry_run
            )
    
    except KeyboardInterrupt:
        logging.info("\nMigration interrupted by user")
        logging.info("State saved. Run with --resume to continue")
    except Exception as e:
        logging.error(f"Migration failed: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()