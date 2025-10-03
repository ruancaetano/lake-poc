import json
from datetime import datetime, timezone
import logging
from typing import Dict, List, Optional, Any
from dataclasses import dataclass

from confluent_kafka import Consumer, KafkaError, KafkaException

from infrastructure.configs.default_values import KAFKA_SERVERS

logger = logging.getLogger(__name__)
@dataclass
class KafkaConfig:
    """Configuration for Kafka client"""
    bootstrap_servers: str = KAFKA_SERVERS
    group_id: Optional[str] = None
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False


class KafkaConsumerClient:
    """Kafka consumer wrapper for data lake operations"""
    
    def __init__(self, config: KafkaConfig, topics: List[str]):
        self.config = config
        self.topics = topics
        
        # Validate required configuration
        if not config.group_id:
            raise ValueError("group_id is required for Kafka consumer")
        
        consumer_config = {
            'bootstrap.servers': config.bootstrap_servers,
            'auto.offset.reset': config.auto_offset_reset,
            'enable.auto.commit': config.enable_auto_commit,
            'group.id': config.group_id,
            # Network and timeout configurations
            'socket.timeout.ms': 60000,
            'socket.connection.setup.timeout.ms': 10000,
            'socket.keepalive.enable': True,
            'reconnect.backoff.ms': 100,
            'reconnect.backoff.max.ms': 10000,
            # Force IPv4
            'client.dns.lookup': 'use_all_dns_ips',
            'metadata.max.age.ms': 300000,
            'request.timeout.ms': 30000
        }
        
        self.consumer = Consumer(consumer_config)
        
        # Subscribe to topics
        self.consumer.subscribe(topics)
        logger.info(f"Kafka consumer initialized:")
    
    def consume_batch(self, batch_size: int, timeout: float) -> List[Dict[str, Any]]:
        """Consume a batch of messages from Kafka"""
        messages = []
        
        try:
            for _ in range(batch_size):
                msg = self.consumer.poll(timeout=timeout)
                
                if msg is None:
                    break
                    
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    else:
                        logger.error(f"Consumer error: {msg.error()}")
                        continue
                
                # Parse message
                try:
                    value = json.loads(msg.value().decode('utf-8')) if msg.value() else None
                    key = msg.key().decode('utf-8') if msg.key() else None
                    
                    message_data = {
                        'topic': msg.topic(),
                        'partition': msg.partition(),
                        'offset': msg.offset(),
                        'timestamp': msg.timestamp()[1] if msg.timestamp()[1] > 0 else None,
                        'key': key,
                        'value': value,
                        'processed_at': datetime.now(timezone.utc).isoformat()
                    }
                    
                    messages.append(message_data)
                    
                except json.JSONDecodeError as e:
                    logger.warning(f"Failed to decode message: {e}")
                    continue
                    
        except KafkaException as e:
            logger.error(f"Kafka exception: {e}")
        
        return messages
    
    def commit_offsets(self):
        """Commit current offsets"""
        try:
            self.consumer.commit()
        except KafkaException as e:
            logger.error(f"Failed to commit offsets: {e}")
    
    def close(self):
        """Close the consumer"""
        self.consumer.close()
        logger.info("Kafka consumer closed")

