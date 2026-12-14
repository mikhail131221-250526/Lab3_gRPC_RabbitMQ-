import asyncio
import os

import aio_pika


def load_env_manual():
    env_file = '.env'
    if os.path.exists(env_file):
        with open(env_file, 'r', encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith('#') and '=' in line:
                    key, value = line.split('=', 1)
                    os.environ[key.strip()] = value.strip()
        print('env loaded')
    else:
        print('.env not found, using defaults')

load_env_manual()


async def retry_dead_letters():
    rmq_user = os.getenv('RABBITMQ_DEFAULT_USER', 'mikhail')
    rmq_pass = os.getenv('RABBITMQ_DEFAULT_PASS', '134')
    rmq_host = os.getenv('RABBITMQ_HOST', 'rabbitmq')
    rmq_port = os.getenv('RABBITMQ_PORT', '5672')
    url = f'amqp://{rmq_user}:{rmq_pass}@{rmq_host}:{rmq_port}/'
    print(f'Connecting to RabbitMQ: {rmq_host}:{rmq_port}')
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()

    dlq = await channel.declare_queue('dead_letter_queue', durable=True)
    main_exchange = await channel.declare_exchange('telemetry_exchange', aio_pika.ExchangeType.DIRECT, durable=True)

    print('Retryer started. Listening to dead_letter_queue...')
    async with dlq.iterator() as queue_iter:
        async for msg in queue_iter:
            async with msg.process(requeue=False, ignore_processed=True):
                headers = msg.headers or {}
                death_info = headers.get('x-death', [])
                count = death_info[0].get('count', 0) if death_info else 0
                msg_id = msg.message_id
                print(f'Processing DLQ message {msg_id}: count={count}')

                if count < 3:
                    delay = 5 ** count
                    print(f'  Transient error. Waiting {delay}s before retry...')
                    await asyncio.sleep(delay)
                    retry_msg = aio_pika.Message(
                        body=msg.body,
                        headers=msg.headers,
                        message_id=msg_id,
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    )
                    await main_exchange.publish(retry_msg, routing_key='meter.reading')
                    print(f'  Retried {msg_id} (attempt {count + 1})')
                    await msg.ack()
                else:
                    print(f'  [FATAL] Message {msg_id} failed 3 attempts. Deleting.')
                    await msg.ack()


if __name__ == '__main__':
    asyncio.run(retry_dead_letters())
