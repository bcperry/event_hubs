#!/usr/bin/env python
#
# Copyright (c) Microsoft Corporation. All rights reserved.
# Copyright 2016 Confluent Inc.
# Licensed under the MIT License.
# Licensed under the Apache License, Version 2.0
#
# Azure Event Hubs producer using Kafka protocol with proper security practices

import os
import sys
import logging
from confluent_kafka import Producer
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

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

def create_producer_config(endpoint, connection_string):
    """Create producer configuration optimized for Azure Event Hubs."""
    return {
        'bootstrap.servers': endpoint,
        'security.protocol': 'SASL_SSL',
        'sasl.mechanism': 'PLAIN',
        'sasl.username': '$ConnectionString',
        'sasl.password': connection_string,
        'client.id': 'python-eventhub-producer',
        # Basic retry configuration
        'retries': 3,
        'retry.backoff.ms': 100,
        'request.timeout.ms': 30000,    # 30 seconds
        # Minimal compression that's compatible with Event Hubs
        'compression.type': 'none',  # Start with no compression for compatibility
        # Basic batch settings
        'batch.size': 16384,
        'linger.ms': 5
    }


def delivery_callback(err, msg):
    """Enhanced delivery callback with proper error handling."""
    if err:
        logger.error(f'Message delivery failed: {err}')
        logger.error(f'Failed message topic: {msg.topic() if msg else "Unknown"}')
    else:
        logger.info(f'Message delivered to {msg.topic()}[{msg.partition()}] @ offset {msg.offset()}')


if __name__ == '__main__':
    logger.info("Starting Azure Event Hubs producer...")
    
    # Producer configuration
    conf = create_producer_config(endpoint, connection_string)

    try:
        # Create Producer instance
        producer = Producer(**conf)
        logger.info(f"Producer created successfully for endpoint: {endpoint}")

        # Send messages with proper error handling
        messages_to_send = 10  # Configurable number of messages
        successful_sends = 0
        
        for i in range(messages_to_send):
            # Use JSON message format for Stream Analytics compatibility
            import json
            import datetime
            
            message_data = json.dumps({
                "messageId": i,
                "message": f"Hello from Event Hubs producer! Message {i}",
                "timestamp": datetime.datetime.utcnow().isoformat() + "Z",
                "producer": "python-eventhub-producer"
            })
            
            try:
                producer.produce(
                    topic=topic_name,
                    value=message_data,  # Simple string instead of JSON
                    key=str(i),  # Use message ID as key for better partitioning
                    callback=delivery_callback
                )
                successful_sends += 1
                logger.debug(f"Queued message {i}")
                
            except BufferError as e:
                logger.warning(f'Local producer queue is full ({len(producer)} messages awaiting delivery)')
                logger.info("Waiting for queue to drain...")
                producer.poll(10.0)  # Wait up to 10 seconds for queue to drain
                
                # Retry the message
                try:
                    message_data_retry = json.dumps({
                        "messageId": i,
                        "message": f"Hello from Event Hubs producer! Message {i} (retry)",
                        "timestamp": datetime.datetime.utcnow().isoformat() + "Z",
                        "producer": "python-eventhub-producer"
                    })
                    producer.produce(
                        topic=topic_name,
                        value=message_data_retry,
                        key=str(i),
                        callback=delivery_callback
                    )
                    successful_sends += 1
                    logger.info(f"Successfully retried message {i}")
                except Exception as retry_err:
                    logger.error(f"Failed to send message {i} after retry: {retry_err}")
                    
            except Exception as e:
                logger.error(f"Unexpected error sending message {i}: {e}")
            
            # Poll for delivery reports
            producer.poll(0)

        # Wait until all messages have been delivered
        logger.info(f'Waiting for {len(producer)} deliveries to complete...')
        producer.flush(timeout=30.0)  # Wait up to 30 seconds for all messages to be delivered
        
        logger.info(f"Successfully queued {successful_sends}/{messages_to_send} messages")
        logger.info("Producer finished successfully")
        
    except Exception as e:
        logger.error(f"Failed to create or use producer: {e}")
        sys.exit(1)
    finally:
        # Clean up
        if 'producer' in locals():
            producer.flush()
            logger.info("Producer resources cleaned up")