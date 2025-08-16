#!/usr/bin/env python3


#  The following script is to migrate the redis from source to destination, (if direct connection is available) if not upload to s3
# Before running this make sure you have python 3.7 or greater installed and you have installed the dependencies using pip install -r requirements.txt
#
import argparse
import json
import boto3
import redis
import os
import requests
from datetime import datetime
import logging
from typing import Dict, Any
from urllib.parse import urlparse, parse_qs
from botocore.exceptions import NoCredentialsError, ClientError
import socket
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock
import time
import ssl


logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class RedisMigrator:
    def __init__(self, source_redis_url: str, target_redis_url: str, s3_bucket: str,
                 source_db: int = 0, target_db: int = 0, max_workers: int = 10):

        self.source_redis = self._create_redis_client(source_redis_url, source_db)
        self.target_redis = self._create_redis_client(target_redis_url, target_db)
        self.s3_bucket = s3_bucket or os.getenv('AWS_BUCKET_NAME')
        self.aws_region = os.getenv('AWS_S3_REGION', 'ap-south-1')
        self.max_workers = max_workers
        self.progress_lock = Lock()
        self.processed_keys = 0


        self.s3_client = self._create_s3_client()
        self.source_db = source_db
        self.target_db = target_db

    def _get_temp_credentials(self):
        """Get temporary credentials from API Gateway"""
        try:
            api_url = os.getenv('AWS_API_GATEWAY_GET_BUCKET_CRED_URL')
            x_key = os.getenv('AWS_API_GATEWAY_X_KEY')

            if not api_url or not x_key:
                raise ValueError("API Gateway URL or X-Key not found in environment variables")


            headers = {
                'x-api-key': x_key,
                'Content-Type': 'application/json',
                'Authorization': f'Bearer {x_key}'  # Try Bearer token as well
            }


            logger.info(f"Requesting temporary credentials from API Gateway: {api_url}")


            try:
                response = requests.post(api_url, headers=headers, json={})
            except requests.exceptions.RequestException:

                response = requests.get(api_url, headers=headers)


            logger.info(f"API Gateway Response Status: {response.status_code}")
            if response.status_code != 200:
                logger.error(f"API Gateway Response Headers: {dict(response.headers)}")
                logger.error(f"API Gateway Response Body: {response.text}")

            response.raise_for_status()

            credentials = response.json()


            required_fields = ['AccessKeyId', 'SecretAccessKey', 'SessionToken']
            missing_fields = [field for field in required_fields if field not in credentials]
            if missing_fields:
                raise ValueError(f"Missing required fields in credentials response: {missing_fields}")

            return credentials
        except requests.exceptions.RequestException as e:
            logger.error(f"API Gateway request failed: {str(e)}")
            if hasattr(e.response, 'text'):
                logger.error(f"Response body: {e.response.text}")
            raise
        except Exception as e:
            logger.error(f"Failed to get temporary credentials from API Gateway: {str(e)}")
            raise

    def _create_s3_client(self):
        """Create S3 client with credentials"""
        try:
            try:
                credentials = self._get_temp_credentials()
                session = boto3.Session(
                    aws_access_key_id=credentials['AccessKeyId'],
                    aws_secret_access_key=credentials['SecretAccessKey'],
                    aws_session_token=credentials['SessionToken'],
                    region_name=self.aws_region
                )
            except Exception as e:
                logger.warning(f"Failed to get credentials from API Gateway: {str(e)}")
                logger.info("Falling back to direct AWS credentials...")

                session = boto3.Session(
                    aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
                    aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
                    region_name=self.aws_region
                )

            return session.client('s3')
        except Exception as e:
            logger.error("Failed to create S3 client. Please ensure credentials are properly configured.")
            logger.error("Required environment variables for API Gateway:")
            logger.error("1. AWS_API_GATEWAY_GET_BUCKET_CRED_URL")
            logger.error("2. AWS_API_GATEWAY_X_KEY")
            logger.error("OR for direct AWS access:")
            logger.error("1. AWS_ACCESS_KEY_ID")
            logger.error("2. AWS_SECRET_ACCESS_KEY")
            logger.error("Optional environment variables:")
            logger.error("1. AWS_BUCKET_NAME (optional if provided in command line)")
            logger.error("2. AWS_S3_REGION (optional, defaults to ap-south-1)")
            raise

    def _create_redis_client(self, url: str, db: int) -> redis.Redis:
        """Create Redis client with proper authentication and optimized settings"""
        parsed_url = urlparse(url)

        host = parsed_url.hostname or 'localhost'
        port = parsed_url.port or 6379
        password = None
        username = None

        print(f"Host: {host}")
        print(f"Port: {port}")
        print(f"Username: {username}")
        print(f"Password: {password}")
        print(f"DB: {db}")

        if parsed_url.password:
            password = parsed_url.password
        print(f"Password: {password}")
        if parsed_url.username:
            username = parsed_url.username
        elif parsed_url.query:
            query_params = parse_qs(parsed_url.query)
            if 'password' in query_params:
                password = query_params['password'][0]
            if 'username' in query_params:
                username = query_params['username'][0]

        return redis.Redis(
            host=host,
            port=port,
            db=db,
            username=username,
            password=password,
            decode_responses=False,
            socket_timeout=60,  # Increased timeout
            socket_connect_timeout=30,  # Increased connection timeout
            retry_on_timeout=True,  # Enable retry on timeout
            retry_on_error=[redis.ConnectionError],  # Retry on connection errors
            health_check_interval=30,  # Health check every 30 seconds
            ssl=False,
            ssl_cert_reqs=None,
            ssl_check_hostname=False
        )

    def _verify_connection(self) -> bool:
        """Verify Redis connection is working with retries"""
        max_retries = 3
        retry_delay = 2

        for attempt in range(max_retries):
            try:
                self.target_redis.ping()
                print("Redis connection verified successfully")
                return True
            except Exception as e:
                if attempt < max_retries - 1:
                    logger.warning(f"Redis connection verification attempt {attempt + 1} failed: {str(e)}")
                    print(f"Redis connection verification attempt {attempt + 1} failed: {str(e)}")
                    time.sleep(retry_delay)
                    self.target_redis = self._create_redis_client(
                        f"redis://{self.target_redis.connection_pool.connection_kwargs['host']}:{self.target_redis.connection_pool.connection_kwargs['port']}",
                        self.target_db
                    )
                else:
                    logger.error(f"Redis connection verification failed after {max_retries} attempts: {str(e)}")
                    return False
        return False

    def export_to_s3(self):
        """Export Redis data to S3"""
        print("Exporting Redis data to S3")
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f'redis_backup_db{self.source_db}_{timestamp}.json'

        print("Pinging source Redis")
        print(self.source_redis.ping())

        all_data = {}
        total_keys = len(self.source_redis.keys())
        logger.info(f"Found {total_keys} keys in source Redis DB {self.source_db}")

        for i, key in enumerate(self.source_redis.keys(), 1):
            key_str = key.decode('utf-8')
            value = self.source_redis.get(key)
            if value:
                try:
                    parsed_value = json.loads(value)
                    all_data[key_str] = parsed_value
                except json.JSONDecodeError:
                    all_data[key_str] = value.decode('utf-8')

            if i % 1000 == 0:  # Log progress every 1000 keys
                logger.info(f"Processed {i}/{total_keys} keys")

        with open(filename, 'w') as f:
            json.dump(all_data, f)

        try:
            self.s3_client.upload_file(filename, self.s3_bucket, filename)
            logger.info(f"Successfully uploaded {filename} to S3 bucket {self.s3_bucket}")
        except ClientError as e:
            logger.error(f"AWS S3 error: {str(e)}")
            raise
        except Exception as e:
            logger.error(f"Failed to upload to S3: {str(e)}")
            raise


        return filename

    def _import_key(self, key: str, value: Any) -> bool:
        """Import a single key-value pair to Redis"""
        try:
            if isinstance(value, (dict, list)):
                self.target_redis.set(key, json.dumps(value))
            else:
                self.target_redis.set(key, str(value))

            with self.progress_lock:
                self.processed_keys += 1
                if self.processed_keys % 1000 == 0:
                    logger.info(f"Imported {self.processed_keys} keys")
            return True
        except Exception as e:
            logger.error(f"Error importing key {key}: {str(e)}")
            return False

    def import_from_s3(self, filename: str):
        """Import Redis data from S3 using optimized batch operations"""
        local_filename = f"temp_{filename}"

        try:
            self.s3_client.download_file(self.s3_bucket, filename, local_filename)
            logger.info(f"Successfully downloaded {filename} from S3")

            with open(local_filename, 'r') as f:
                all_data = json.load(f)

            total_keys = len(all_data)
            logger.info(f"Importing {total_keys} keys to target Redis DB {self.target_db}")

            processed_keys = 0
            failed_keys = []

            items = list(all_data.items())

            for key, value in items:
                retry_count = 0
                max_retries = 3
                success = False

                while retry_count < max_retries and not success:
                    try:
                        if not self._verify_connection():
                            logger.warning("Redis connection lost, creating new connection...")
                            time.sleep(2)
                            retry_count += 1
                            continue

                        if isinstance(value, (dict, list)):
                            self.target_redis.set(key, json.dumps(value))
                        else:
                            self.target_redis.set(key, str(value))

                        processed_keys += 1
                        logger.info(f"Successfully imported key {key} ({processed_keys}/{total_keys})")
                        success = True

                    except redis.RedisError as e:
                        retry_count += 1
                        if retry_count == max_retries:
                            logger.error(f"Failed to import key {key} after {max_retries} retries: {str(e)}")
                            failed_keys.append(key)
                        else:
                            logger.warning(f"Redis error during import (attempt {retry_count}/{max_retries}): {str(e)}")
                            time.sleep(2)
                            self.target_redis = self._create_redis_client(
                                f"redis://{self.target_redis.connection_pool.connection_kwargs['host']}:{self.target_redis.connection_pool.connection_kwargs['port']}",
                                self.target_db
                            )
                    except Exception as e:
                        logger.error(f"Unexpected error during import: {str(e)}")
                        failed_keys.append(key)
                        break

            if failed_keys:
                logger.warning(f"Failed to import {len(failed_keys)} keys")
                with open('failed_keys.json', 'w') as f:
                    json.dump(failed_keys, f)
                logger.info(f"Failed keys saved to failed_keys.json")

            logger.info(f"Successfully imported {processed_keys} keys to target Redis")

        except Exception as e:
            logger.error(f"Failed to import from S3: {str(e)}")
            raise
        finally:
            if os.path.exists(local_filename):
                os.remove(local_filename)

def main():
    parser = argparse.ArgumentParser(description='Redis Migration Tool')
    parser.add_argument('--mode', choices=['export', 'import'], required=True,
                      help='Mode: export (Redis to S3) or import (S3 to Redis)')
    parser.add_argument('--source-redis', required=True,
                      help='Source Redis URL (for export) or target Redis URL (for import). Format: redis://[:password@]host[:port][/db]')
    parser.add_argument('--target-redis', required=True,
                      help='Target Redis URL (for export) or source Redis URL (for import). Format: redis://[:password@]host[:port][/db]')
    parser.add_argument('--s3-bucket', required=False,
                      help='S3 bucket name (optional if AWS_BUCKET_NAME env var is set)')
    parser.add_argument('--source-db', type=int, default=0,
                      help='Source Redis database index (default: 0)')
    parser.add_argument('--target-db', type=int, default=0,
                      help='Target Redis database index (default: 0)')
    parser.add_argument('--filename', required=False,
                      help='S3 filename for import mode (required for import mode)')
    parser.add_argument('--max-workers', type=int, default=10,
                      help='Maximum number of worker threads for import (default: 10)')

    args = parser.parse_args()

    required_env_vars = ['AWS_API_GATEWAY_GET_BUCKET_CRED_URL', 'AWS_API_GATEWAY_X_KEY']
    missing_vars = [var for var in required_env_vars if not os.getenv(var)]
    if missing_vars:
        logger.warning(f"API Gateway credentials not found: {', '.join(missing_vars)}")
        logger.info("Will try to use direct AWS credentials if available")

    migrator = RedisMigrator(
        args.source_redis,
        args.target_redis,
        args.s3_bucket,
        args.source_db,
        args.target_db,
        args.max_workers
    )

    if args.mode == 'export':
        filename = migrator.export_to_s3()
        logger.info(f"Export completed. File saved as: {filename}")
    else:  # import mode
        if not args.filename:
            logger.error("Filename is required for import mode")
            return
        migrator.import_from_s3(args.filename)
        logger.info("Import completed successfully")

if __name__ == "__main__":
    main()



# redis_migration.py --mode export --source-redis redis://<username>@<host>:<port> --target-redis redis://<username>@<host>:<port> --s3-bucket <s3 bucket name> --source-db <db number> --target-db <db number>
# The above is the sample run command to export the redis db index to s3
# if you want to import use import mode and set the parameters accordingly
