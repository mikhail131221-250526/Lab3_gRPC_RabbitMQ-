import asyncio
import json
import os

import aio_pika
import asyncpg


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


async def setup_rabbitmq_topology(channel):
    dlx = await channel.declare_exchange('dlx_exchange', aio_pika.ExchangeType.DIRECT, durable=True)
    dlq = await channel.declare_queue('dead_letter_queue', durable=True)
    await dlq.bind(dlx, routing_key='dead')
    print('DLX topology: dlx_exchange -> dead_letter_queue')
    main_exchange = await channel.declare_exchange('telemetry_exchange', aio_pika.ExchangeType.DIRECT, durable=True)
    main_queue = await channel.declare_queue(
        'telemetry_processing',
        durable=True,
        arguments={
            'x-dead-letter-exchange': 'dlx_exchange',
            'x-dead-letter-routing-key': 'dead'
        }
    )
    await main_queue.bind(main_exchange, routing_key='meter.reading')
    print('Main queue: telemetry_processing (DLX bound)')
    return main_queue, main_exchange


async def init_db_pool():
    pg_user = os.getenv('POSTGRES_USER', 'mikhail')
    pg_pass = os.getenv('POSTGRES_PASSWORD', '134')
    pg_db = os.getenv('POSTGRES_DB', 'postgres')
    pg_host = os.getenv('POSTGRES_HOST', 'postgres')
    pg_port = os.getenv('POSTGRES_PORT', '5432')
    dsn = f'postgresql://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_db}'
    pool = await asyncpg.create_pool(dsn, min_size=2, max_size=10)
    print(f'PostgreSQL pool: {pg_host}:{pg_port}/{pg_db}')
    async with pool.acquire() as conn:
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS processed_events (
                message_id UUID PRIMARY KEY,
                processed_at TIMESTAMPTZ DEFAULT now()
            )
        ''')
        await conn.execute('''
            CREATE TABLE IF NOT EXISTS telemetry (
                id SERIAL PRIMARY KEY,
                sensor_id TEXT NOT NULL,
                temperature DOUBLE PRECISION,
                battery_level INTEGER,
                created_at TIMESTAMPTZ DEFAULT now()
            )
        ''')
    print('Tables ready: processed_events, telemetry')
    return pool


async def process_message(msg, pool):
    async with msg.process(requeue=False, ignore_processed=True):
        msg_id = msg.message_id
        try:
            payload = json.loads(msg.body.decode())
            sensor = payload.get('sensor_id')
            battery = payload.get('battery_level', 100)
            print(f'Processing {msg_id}: sensor={sensor} battery={battery}')
            if battery < 10:
                raise ValueError(f'Battery too low: {battery}')
            async with pool.acquire() as conn:
                async with conn.transaction():
                    res = await conn.execute(
                        'INSERT INTO processed_events (message_id) VALUES (CAST($1 AS UUID)) ON CONFLICT DO NOTHING',
                        msg_id
                    )
                    if res == 'INSERT 0 1':
                        await conn.execute(
                            'INSERT INTO telemetry (sensor_id, temperature, battery_level) VALUES ($1, $2, $3)',
                            sensor,
                            payload.get('temperature'),
                            battery
                        )
                        print(f'  saved {msg_id}')
                    else:
                        print(f'  duplicate {msg_id}, skip')
            await msg.ack()
        except Exception as e:
            print(f'  error {msg_id}: {e}')
            await msg.reject(requeue=False)


async def main():
    rmq_user = os.getenv('RABBITMQ_DEFAULT_USER', 'mikhail')
    rmq_pass = os.getenv('RABBITMQ_DEFAULT_PASS', '134')
    rmq_host = os.getenv('RABBITMQ_HOST', 'rabbitmq')
    rmq_port = os.getenv('RABBITMQ_PORT', '5672')
    url = f'amqp://{rmq_user}:{rmq_pass}@{rmq_host}:{rmq_port}/'
    print(f'Connecting to RabbitMQ: {rmq_host}:{rmq_port}')
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()
    main_queue, main_exchange = await setup_rabbitmq_topology(channel)
    pool = await init_db_pool()
    print('Consumer started. Waiting for messages...')
    async with main_queue.iterator() as queue_iter:
        async for msg in queue_iter:
            await process_message(msg, pool)


if __name__ == '__main__':
    asyncio.run(main())
