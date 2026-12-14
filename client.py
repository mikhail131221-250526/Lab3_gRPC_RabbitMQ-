import asyncio
import grpc
import random
import time

from telemetry_pb2 import MeterReading
from telemetry_pb2_grpc import MeterServiceStub


async def send_readings(count=100, bad_battery=False):
    channel = grpc.aio.insecure_channel('localhost:50051')
    stub = MeterServiceStub(channel)

    async def generate_readings():
        for i in range(count):
            sensor_id = f'sensor-{random.randint(1, 10):03d}'
            temperature = round(random.uniform(15.0, 35.0), 2)
            if bad_battery and i == count - 1:
                battery_level = 5  # Последнее показание — плохое
            else:
                battery_level = random.randint(10, 100)
            timestamp = int(time.time())
            reading = MeterReading(
                sensor_id=sensor_id,
                temperature=temperature,
                battery_level=battery_level,
                timestamp=timestamp
            )
            print(f'  Sending #{i+1}: {sensor_id} temp={temperature} battery={battery_level}')
            yield reading
            await asyncio.sleep(0.01)

    print(f'Sending {count} readings (Fire-and-Forget)...')
    start = time.time()
    response = await stub.SendReading(generate_readings())
    elapsed = time.time() - start
    print(f'Response: {response.records_saved} records accepted')
    print(f'Time: {elapsed:.3f} sec ({count/elapsed:.0f} msg/sec)')
    await channel.close()


async def main():
    print('=== Test 1: Normal flow (100 readings) ===')
    await send_readings(count=100, bad_battery=False)
    print()
    print('=== Test 2: Chaos engineering (battery < 10) ===')
    await send_readings(count=10, bad_battery=True)


if __name__ == '__main__':
    asyncio.run(main())
