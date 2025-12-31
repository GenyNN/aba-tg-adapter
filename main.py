import json
import logging
import threading
import pika
from fastapi import FastAPI

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


app = FastAPI()

# RabbitMQ consumer function
def consume_rabbitmq():
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters('127.0.0.1'))
        channel = connection.channel()
        channel.queue_declare(queue='telegram_tasks', durable=True)
        
        def callback(ch, method, properties, body):
            try:
                message = json.loads(body)
                logger.info("Received message from RabbitMQ:")
                logger.info(json.dumps(message, indent=2))
            except json.JSONDecodeError as e:
                logger.error(f"Failed to decode JSON: {e}, body: {body}")
            except Exception as e:
                logger.error(f"Unexpected error in callback: {e}")
        
        channel.basic_consume(queue='telegram_tasks', on_message_callback=callback, auto_ack=True)
        logger.info(' [*] Waiting for messages. To exit press CTRL+C')
        channel.start_consuming()
    except pika.exceptions.AMQPConnectionError as e:
        logger.error(f"Failed to connect to RabbitMQ: {e}")
    except Exception as e:
        logger.error(f"Unexpected error in consumer: {e}")
    finally:
        if 'connection' in locals() and connection.is_open:
            connection.close()

# Start RabbitMQ consumer in a background thread
rabbit_thread = threading.Thread(target=consume_rabbitmq, daemon=True)
rabbit_thread.start()



@app.get("/")
def read_root():
    return {"Hello": "World11"}

if __name__ == "__main__":
    import uvicorn
    # Передаем "main:app" строкой, чтобы работал reload
    uvicorn.run("main:app", host="127.0.0.1", port=8000, reload=True)