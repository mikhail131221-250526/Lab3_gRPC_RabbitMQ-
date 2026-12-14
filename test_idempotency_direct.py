import asyncio
import aio_pika


async def main():
    conn = await aio_pika.connect_robust('amqp://mikhail:134@localhost:5672/')
    channel = await conn.channel()
    exchange = await channel.declare_exchange('telemetry_exchange', aio_pika.ExchangeType.DIRECT, durable=True)

    msg_id = '00000000-0000-0000-0000-000000000001'

    for i in range(2):
        msg = aio_pika.Message(
            body=b'{"sensor_id":"sensor-idem","temperature":20.0,"battery_level":50}',
            message_id=msg_id,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        )
        await exchange.publish(msg, routing_key='meter.reading')
        print(f'Published #{i+1} with message_id={msg_id}')

    await conn.close()


if __name__ == '__main__':
    asyncio.run(main())
