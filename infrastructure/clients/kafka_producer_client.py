import json
import logging
from typing import Dict, Optional, Any
from dataclasses import dataclass

from confluent_kafka import Producer

from infrastructure.configs.default_values import KAFKA_SERVERS

logger = logging.getLogger(__name__)


@dataclass
class KafkaConfig:
    bootstrap_servers: str = KAFKA_SERVERS
    group_id: Optional[str] = None
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = False


class KafkaProducerClient:

    def __init__(self, config: KafkaConfig):
        self.config = config
        
        producer_config = {
            'bootstrap.servers': config.bootstrap_servers,
            'acks': 'all',
            'retries': 3,
            'batch.size': 16384,
            'linger.ms': 10,
            'socket.timeout.ms': 60000,
            'socket.connection.setup.timeout.ms': 10000,
            'socket.keepalive.enable': True,
            'reconnect.backoff.ms': 100,
            'reconnect.backoff.max.ms': 10000,
            'client.dns.lookup': 'use_all_dns_ips',
            'metadata.max.age.ms': 300000,
            'request.timeout.ms': 30000
        }
        
        self.producer = Producer(producer_config)
        logger.info(f"Kafka producer initialized for servers: {config.bootstrap_servers}")
    
    def produce_message(self, topic: str, key: Optional[str], value: Dict[str, Any]) -> bool:

        try:
            self.producer.produce(
                topic=topic,
                key=key,
                value=json.dumps(value),
                callback=self._delivery_callback
            )
            self.producer.poll(0)
            return True
        except Exception as e:
            logger.error(f"Failed to produce message to {topic}: {e}")
            return False
    
    def close(self):
        self.producer.flush()
        logger.info("Kafka producer closed")
    
    def _delivery_callback(self, err, msg):
        if err:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.debug(f"Message delivered to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")
