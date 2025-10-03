import os
import sys
import logging
from typing import Optional
from datetime import datetime, timedelta

from infrastructure.clients import KafkaProducerClient

from data_generators.customers import CustomerGenerator
from data_generators.products import ProductGenerator  
from data_generators.orders import OrderGenerator
from infrastructure.clients.kafka_producer_client import KafkaConfig
from infrastructure.configs.default_values import KAFKA_SERVERS, KAFKA_TOPICS

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

logger = logging.getLogger(__name__)
class EcommerceDataGenerator:

    def __init__(self, kafka_servers: str = KAFKA_SERVERS):
        self.kafka_servers = kafka_servers
        self.producer: Optional[KafkaProducerClient] = None
        self.running = False
        
        self.customer_gen = CustomerGenerator()
        self.product_gen = ProductGenerator()
        self.order_gen = OrderGenerator()
        
        self.topics = KAFKA_TOPICS
        
    def _create_producer(self) -> KafkaProducerClient:
        try:
            producer_config = KafkaConfig(
                bootstrap_servers=self.kafka_servers,
            )
            producer = KafkaProducerClient(producer_config)
            logger.info(f"Producer Kafka connected to {self.kafka_servers}")
            return producer
        except Exception as e:
            logger.error(f"Error creating producer Kafka: {e}")
            raise
            
    def generate_historical_data(self, days: int = 30, customers: int = 2000, products: int = 1000):
        logger.info(f"Generating historical data: {days} days, {customers} customers, {products} products")
        
        self.producer = self._create_producer()
        
        try:
            logger.info("Generating customers...")
            customer_ids = self._generate_customers(customers)
                    
            logger.info("Generating products...")
            product_ids = self._generate_products(products)
                    
            logger.info("Generating orders...")
            self._generate_orders(customer_ids, product_ids, days)
                    
            logger.info("Historical data generated successfully!")
            
        finally:
            if self.producer:
                self.producer.close()

    def _generate_customers(self, customers: int) -> list[str]:
        customer_ids = []

        for i in range(customers):
            customer = self.customer_gen.generate()
            self.producer.produce_message(
                self.topics['customers'],
                customer['customer_id'],
                customer)
            customer_ids.append(customer['customer_id'])
            if i % 100 == 0:
                logger.info(f"Generated {i+1}/{customers} customers")

        logger.info(f"Generated {customers} customers")
        return customer_ids
                    
    def _generate_products(self, products: int) -> list[str]:
        product_ids = []
        for i in range(products):
            product = self.product_gen.generate()
            self.producer.produce_message(
                self.topics['products'],
                product['product_id'],
                product)
            product_ids.append(product['product_id'])
            if i % 50 == 0:
                logger.info(f"Generated {i+1}/{products} products")
        logger.info(f"Generated {products} products")
        return product_ids

    def _generate_orders(self, customer_ids: list[str], product_ids: list[str], days: int):
        start_date = datetime.now() - timedelta(days=days)
        for day in range(days):
            current_date = start_date + timedelta(days=day)
            
            # Simulate pattern of orders by day (more on weekends)
            base_orders = 50
            daily_orders = base_orders
            if current_date.weekday() >= 5:  # Weekend
                daily_orders = int(base_orders * 1.5)
                
            for _ in range(daily_orders):
                # Generate order
                order = self.order_gen.generate(
                    customer_ids=customer_ids,
                    product_ids=product_ids,
                    timestamp=current_date
                )
                self.producer.produce_message(
                    self.topics['orders'],
                    order['order_id'],
                    order
                )

            log_after_each_day = 5
            if day % log_after_each_day == 0:
                logger.info(f"Processed day {day+1}/{days}")
    

def main():
    logger.info(f"Starting E-commerce data generator")
    logger.info(f"Kafka: {KAFKA_SERVERS}")
    
    generator = EcommerceDataGenerator(KAFKA_SERVERS)
    
    try:
        generator.generate_historical_data()
    except Exception as e:
        logger.error(f"Error in generator: {e}")
        sys.exit(1)

if __name__ == '__main__':
    main()

