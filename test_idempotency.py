import asyncio
import grpc
import time

from telemetry_pb2 import MeterReading
from telemetry_pb2_grpc import MeterServiceStub


async def send_duplicate():
    channel = grpc.aio.insecure_channel('localhost:50051')
    stub = MeterServiceStub(channel)

    async def generate_readings():
        # Два одинаковых показания
        for i in range(2):
            reading = MeterReading(
                sensor_id='sensor-test',
                temperature=25.0,
                battery_level=50,
                timestamp=int(time.time())
            )
            print(f'Sending #{i+1}: sensor-test temp=25.0 battery=50')
            yield reading
            await asyncio.sleep(0.1)

    print('=== Idempotency Test: 2 identical messages ===')
    response = await stub.SendReading(generate_readings())
    print(f'Response: {response.records_saved} records accepted')
    await channel.close()


if __name__ == '__main__':
    asyncio.run(send_duplicate())
