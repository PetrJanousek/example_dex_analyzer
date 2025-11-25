import asyncio
import aio_pika
import json
import random


async def fetch_market_data():
    return {
        "merchant_id": f"merchant_{random.randint(1, 5)}",
        "price": round(random.uniform(10, 100), 2),
        "currency": "USD",
    }


async def main():
    connection = await aio_pika.connect_robust("amqp://guest:guest@127.0.0.1/")
    channel = await connection.channel()

    exchange = await channel.declare_exchange("etl", aio_pika.ExchangeType.TOPIC)

    queue = await channel.declare_queue("raw_market_data", durable=True)
    await queue.bind(exchange, routing_key="raw.market")

    while True:
        data = await fetch_market_data()

        await exchange.publish(
            aio_pika.Message(
                body=json.dumps(data).encode(),
                content_type="application/json",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key="raw.market",
        )

        print("[producer] sent", data)
        await asyncio.sleep(1)


if __name__ == "__main__":
    asyncio.run(main())
