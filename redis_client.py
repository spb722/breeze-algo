import redis
import json
import logging
import requests
import time
from datetime import datetime
from typing import Dict, Any, Optional
from trading_config import Config

logger = logging.getLogger(__name__)

class RedisClient:
    def __init__(self):
        self.redis_client = None
        self.connect()
    
    def connect(self):
        """Establish Redis connection"""
        try:
            self.redis_client = redis.Redis(
                host=Config.REDIS_HOST,
                port=Config.REDIS_PORT,
                db=Config.REDIS_DB,
                password=Config.REDIS_PASSWORD,
                decode_responses=True,
                socket_timeout=5,
                socket_connect_timeout=5,
                retry_on_timeout=True
            )
            # Test connection
            self.redis_client.ping()
            logger.info("Successfully connected to Redis")
        except redis.RedisError as e:
            logger.error(f"Failed to connect to Redis: {e}")
            raise
    
    def _send_webhook_request(self, recommendation: Dict[str, Any]) -> bool:
        """Send HTTP POST request to external webhook API"""
        if not Config.EXTERNAL_API_ENABLED:
            logger.debug("External API disabled, skipping webhook request")
            return True
            
        try:
            # Prepare headers
            headers = {
                'Content-Type': 'application/json'
            }
            
            # Convert recommendation to JSON
            payload = json.dumps(recommendation)
            
            # Retry logic with exponential backoff
            for attempt in range(Config.EXTERNAL_API_RETRY_COUNT):
                try:
                    logger.info(f"Sending webhook request (attempt {attempt + 1}/{Config.EXTERNAL_API_RETRY_COUNT}) to {Config.EXTERNAL_API_URL}")
                    
                    response = requests.post(
                        Config.EXTERNAL_API_URL,
                        data=payload,
                        headers=headers,
                        timeout=Config.EXTERNAL_API_TIMEOUT
                    )
                    
                    # Check if request was successful
                    if response.status_code in [200, 201, 202]:
                        logger.info(f"✅ Webhook request successful: {response.status_code} - {recommendation.get('stock_code', 'Unknown')}")
                        return True
                    else:
                        logger.warning(f"⚠️ Webhook request returned status {response.status_code}: {response.text}")
                        
                except requests.exceptions.Timeout:
                    logger.warning(f"⚠️ Webhook request timeout (attempt {attempt + 1}/{Config.EXTERNAL_API_RETRY_COUNT})")
                except requests.exceptions.ConnectionError as e:
                    logger.warning(f"⚠️ Webhook connection error (attempt {attempt + 1}/{Config.EXTERNAL_API_RETRY_COUNT}): {e}")
                except requests.exceptions.RequestException as e:
                    logger.warning(f"⚠️ Webhook request error (attempt {attempt + 1}/{Config.EXTERNAL_API_RETRY_COUNT}): {e}")
                
                # Wait before retrying (exponential backoff)
                if attempt < Config.EXTERNAL_API_RETRY_COUNT - 1:
                    wait_time = 2 ** attempt  # 1s, 2s, 4s
                    logger.info(f"Waiting {wait_time}s before retry...")
                    time.sleep(wait_time)
            
            # All attempts failed
            logger.error(f"❌ Webhook request failed after {Config.EXTERNAL_API_RETRY_COUNT} attempts for {recommendation.get('stock_code', 'Unknown')}")
            return False
            
        except Exception as e:
            logger.error(f"❌ Unexpected error sending webhook request: {e}")
            return False
    
    def push_recommendation(self, recommendation: Dict[str, Any]) -> bool:
        """Push trading recommendation to Redis queue and send webhook request"""
        try:
            # Add timestamp and unique ID
            recommendation['queued_at'] = datetime.now().isoformat()
            recommendation['recommendation_id'] = f"rec_{datetime.now().timestamp()}"
            
            # Send webhook request first (non-blocking for Redis operations)
            webhook_success = self._send_webhook_request(recommendation)
            if webhook_success:
                logger.info(f"Webhook notification sent for: {recommendation.get('stock_code', 'Unknown')}")
            else:
                logger.warning(f"Webhook notification failed for: {recommendation.get('stock_code', 'Unknown')} (continuing with Redis push)")
            
            # Serialize to JSON
            recommendation_json = json.dumps(recommendation)
            
            # Push to Redis list (FIFO queue) - this should always succeed regardless of webhook status
            self.redis_client.lpush(Config.TRADING_RECOMMENDATIONS_QUEUE, recommendation_json)
            logger.info(f"Pushed recommendation to Redis queue: {recommendation.get('stock_code', 'Unknown')}")
            return True
            
        except (redis.RedisError, json.JSONDecodeError) as e:
            logger.error(f"Failed to push recommendation to Redis queue: {e}")
            return False
    
    def pop_recommendation(self) -> Optional[Dict[str, Any]]:
        """Pop trading recommendation from Redis queue (blocking)"""
        try:
            # Block for up to 5 seconds waiting for new items
            result = self.redis_client.brpop(Config.TRADING_RECOMMENDATIONS_QUEUE, timeout=5)
            
            if result:
                queue_name, recommendation_json = result
                recommendation = json.loads(recommendation_json)
                logger.info(f"Popped recommendation from queue: {recommendation['stock_code']}")
                return recommendation
            
            # Timeout is normal when queue is empty - don't log as error
            return None
            
        except redis.TimeoutError:
            # Timeout is expected when queue is empty
            return None
        except redis.ConnectionError as e:
            logger.error(f"Redis connection error: {e}")
            return None
        except (redis.RedisError, json.JSONDecodeError) as e:
            # Only log actual errors, not timeouts
            if "Timeout reading from socket" not in str(e):
                logger.error(f"Failed to pop recommendation from queue: {e}")
            return None
    
    def get_queue_length(self, queue_name: str) -> int:
        """Get the length of a specific queue"""
        try:
            return self.redis_client.llen(queue_name)
        except redis.RedisError as e:
            logger.error(f"Failed to get queue length: {e}")
            return 0
    
    def move_to_failed_queue(self, recommendation: Dict[str, Any], error_message: str) -> bool:
        """Move failed recommendation to failed orders queue"""
        try:
            recommendation['failed_at'] = datetime.now().isoformat()
            recommendation['error_message'] = error_message
            recommendation['retry_count'] = recommendation.get('retry_count', 0) + 1
            
            failed_order_json = json.dumps(recommendation)
            self.redis_client.lpush(Config.FAILED_ORDERS_QUEUE, failed_order_json)
            logger.info(f"Moved to failed queue: {recommendation['stock_code']}")
            return True
            
        except (redis.RedisError, json.JSONDecodeError) as e:
            logger.error(f"Failed to move to failed queue: {e}")
            return False
    
    def move_to_completed_queue(self, recommendation: Dict[str, Any], order_details: Dict[str, Any]) -> bool:
        """Move completed recommendation to completed orders queue"""
        try:
            recommendation['completed_at'] = datetime.now().isoformat()
            recommendation['order_details'] = order_details
            
            completed_order_json = json.dumps(recommendation)
            self.redis_client.lpush(Config.COMPLETED_ORDERS_QUEUE, completed_order_json)
            logger.info(f"Moved to completed queue: {recommendation['stock_code']}")
            return True
            
        except (redis.RedisError, json.JSONDecodeError) as e:
            logger.error(f"Failed to move to completed queue: {e}")
            return False
    
    def push_avoided_recommendation(self, recommendation: Dict[str, Any], reason: str) -> bool:
        """Push avoided recommendation to Redis avoided queue"""
        try:
            # Add timestamp, unique ID, and reason for avoiding
            recommendation['avoided_at'] = datetime.now().isoformat()
            recommendation['recommendation_id'] = f"avoided_{datetime.now().timestamp()}"
            recommendation['avoided_reason'] = reason
            
            # Serialize to JSON
            recommendation_json = json.dumps(recommendation)
            
            # Push to Redis avoided queue
            self.redis_client.lpush(Config.AVOIDED_RECOMMENDATIONS_QUEUE, recommendation_json)
            logger.info(f"Pushed avoided recommendation to queue: {recommendation.get('stock_code', 'Unknown')} - Reason: {reason}")
            return True
            
        except (redis.RedisError, json.JSONDecodeError) as e:
            logger.error(f"Failed to push avoided recommendation to queue: {e}")
            return False

    def get_queue_stats(self) -> Dict[str, int]:
        """Get statistics for all queues"""
        try:
            return {
                'pending_recommendations': self.get_queue_length(Config.TRADING_RECOMMENDATIONS_QUEUE),
                'failed_orders': self.get_queue_length(Config.FAILED_ORDERS_QUEUE),
                'completed_orders': self.get_queue_length(Config.COMPLETED_ORDERS_QUEUE),
                'avoided_recommendations': self.get_queue_length(Config.AVOIDED_RECOMMENDATIONS_QUEUE)
            }
        except Exception as e:
            logger.error(f"Failed to get queue stats: {e}")
            return {}
    
    def close(self):
        """Close Redis connection"""
        if self.redis_client:
            self.redis_client.close()
            logger.info("Redis connection closed")