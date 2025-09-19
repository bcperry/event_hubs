#!/usr/bin/env python
#
# Copyright (c) Microsoft Corporation. All rights reserved.
# Copyright 2016 Confluent Inc.
# Licensed under the MIT License.
# Licensed under the Apache License, Version 2.0
#
# Azure Event Hubs consumer using Kafka protocol with proper security practices

import os
import sys
import logging
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv
import signal
import time

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Global flag for graceful shutdown
running = True

def signal_handler(signum, frame):
    """Handle shutdown signals gracefully."""
    global running
    logger.info(f"Received signal {signum}, initiating graceful shutdown...")
    running = False

# Register signal handlers
signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

# Load configuration from environment variables
try:
    endpoint = os.environ['Endpoint']
    shared_access_key_name = os.environ['SharedAccessKeyName']
    shared_access_key = os.environ['SharedAccessKey']
    topic_name = os.environ['topic_name']
    
    # Build connection string from environment variables (more secure)
    connection_string = f"Endpoint=sb://{endpoint};SharedAccessKeyName={shared_access_key_name};SharedAccessKey={shared_access_key}"
    
except KeyError as e:
    logger.error(f"Missing required environment variable: {e}")
    sys.exit(1)

def create_consumer_config(endpoint, connection_string, consumer_group_id='python-eventhub-consumer'):
    """Create consumer configuration optimized for Azure Event Hubs."""
    return {
        'bootstrap.servers': endpoint,
        'security.protocol': 'SASL_SSL',
        'sasl.mechanism': 'PLAIN',
        'sasl.username': '$ConnectionString',
        'sasl.password': connection_string,
        'group.id': consumer_group_id,
        'client.id': 'python-eventhub-consumer',
        # Consumer-specific settings
        'auto.offset.reset': 'earliest',  # Start from beginning if no offset stored
        'enable.auto.commit': True,
        'auto.commit.interval.ms': 5000,  # Commit offsets every 5 seconds
        'session.timeout.ms': 30000,     # 30 seconds
        'heartbeat.interval.ms': 10000,  # 10 seconds
        'max.poll.interval.ms': 300000,  # 5 minutes
        # Fetch settings for optimal throughput
        'fetch.min.bytes': 1,
        # Error handling
        'request.timeout.ms': 30000,     # 30 seconds
        'retries': 3,
        'retry.backoff.ms': 100
    }

def process_message(message):
    """Process a received message - customize this function for your use case."""
    try:
        # Extract message details
        topic = message.topic()
        partition = message.partition()
        offset = message.offset()
        key = message.key().decode('utf-8') if message.key() else None
        value = message.value().decode('utf-8') if message.value() else None
        timestamp = message.timestamp()
        
        logger.info(f"Received message:")
        logger.info(f"  Topic: {topic}")
        logger.info(f"  Partition: {partition}")
        logger.info(f"  Offset: {offset}")
        logger.info(f"  Key: {key}")
        logger.info(f"  Value: {value}")
        logger.info(f"  Timestamp: {timestamp}")
        
        # Add your custom message processing logic here
        # For example:
        # - Parse JSON data
        # - Store to database
        # - Forward to another service
        # - Transform and republish
        
        return True  # Return True if processing was successful
        
    except Exception as e:
        logger.error(f"Error processing message: {e}")
        return False

def main():
    """Main consumer loop."""
    global running
    
    logger.info("Starting Azure Event Hubs consumer...")
    
    # Get consumer group ID from environment or use default
    consumer_group_id = os.getenv('CONSUMER_GROUP_ID', 'python-eventhub-consumer')
    
    # Consumer configuration
    conf = create_consumer_config(endpoint, connection_string, consumer_group_id)
    
    consumer = None
    try:
        # Create Consumer instance
        consumer = Consumer(**conf)
        logger.info(f"Consumer created successfully for endpoint: {endpoint}")
        logger.info(f"Consumer group: {consumer_group_id}")
        
        # Subscribe to topic
        consumer.subscribe([topic_name])
        logger.info(f"Subscribed to topic: {topic_name}")
        
        # Message processing counters
        total_messages = 0
        successful_processes = 0
        
        # Main consumption loop
        while running:
            try:
                # Poll for messages with timeout
                message = consumer.poll(timeout=1.0)
                
                if message is None:
                    # No message received within timeout
                    continue
                    
                if message.error():
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition event - not an error
                        logger.debug(f'Reached end of partition {message.partition()} at offset {message.offset()}')
                        continue
                    else:
                        # Real error
                        logger.error(f'Consumer error: {message.error()}')
                        continue
                
                # Process the message
                total_messages += 1
                if process_message(message):
                    successful_processes += 1
                
                # Periodic status update
                if total_messages % 10 == 0:
                    logger.info(f"Processed {successful_processes}/{total_messages} messages successfully")
                    
            except KeyboardInterrupt:
                logger.info("Received keyboard interrupt, shutting down...")
                running = False
                break
                
            except Exception as e:
                logger.error(f"Unexpected error in consumer loop: {e}")
                time.sleep(1)  # Brief pause before retrying
                
        logger.info(f"Final statistics: {successful_processes}/{total_messages} messages processed successfully")
        
    except Exception as e:
        logger.error(f"Failed to create or use consumer: {e}")
        sys.exit(1)
        
    finally:
        # Clean up
        if consumer:
            try:
                logger.info("Closing consumer...")
                consumer.close()
                logger.info("Consumer closed successfully")
            except Exception as e:
                logger.error(f"Error closing consumer: {e}")

if __name__ == '__main__':
    main()