import asyncio
import json
import os
import uuid

import grpc
from grpc import aio as grpc_aio
import aio_pika

from telemetry_pb2 import MeterReading, Ack
from telemetry_pb2_grpc import MeterServiceServicer, add_MeterServiceServicer_to_server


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


class MeterService(MeterServiceServicer):
    def __init__(self, exchange):
        self.exchange = exchange

    async def SendReading(self, request_iterator, context):
        records_saved = 0
        async for reading in request_iterator:
            message_id = str(uuid.uuid4())
            payload = {
                'sensor_id': reading.sensor_id,
                'temperature': reading.temperature,
                'battery_level': reading.battery_level,
                'timestamp': reading.timestamp,
            }
            message = aio_pika.Message(
                body=json.dumps(payload).encode('utf-8'),
                message_id=message_id,
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            )
            await self.exchange.publish(message, routing_key='meter.reading')
            records_saved += 1
            print(f'Published #{records_saved}: {reading.sensor_id} id={message_id}')
        print(f'Total published: {records_saved}')
        return Ack(records_saved=records_saved)


async def serve():
    rmq_user = os.getenv('RABBITMQ_DEFAULT_USER', 'mikhail')
    rmq_pass = os.getenv('RABBITMQ_DEFAULT_PASS', '134')
    rmq_host = os.getenv('RABBITMQ_HOST', 'rabbitmq')
    rmq_port = os.getenv('RABBITMQ_PORT', '5672')
    url = f'amqp://{rmq_user}:{rmq_pass}@{rmq_host}:{rmq_port}/'
    print(f'Connecting to RabbitMQ: {rmq_host}:{rmq_port}')
    connection = await aio_pika.connect_robust(url)
    channel = await connection.channel()
    exchange = await channel.declare_exchange('telemetry_exchange', aio_pika.ExchangeType.DIRECT, durable=True)

    server = grpc_aio.server()
    add_MeterServiceServicer_to_server(MeterService(exchange), server)
    server.add_insecure_port('[::]:50051')
    await server.start()
    print('gRPC Publisher started on port 50051 (Fire-and-Forget)')
    await server.wait_for_termination()


if __name__ == '__main__':
    asyncio.run(serve())
