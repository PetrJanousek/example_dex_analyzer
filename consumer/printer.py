import asyncio
import aio_pika


async def main():
    connection = await aio_pika.connect_robust("amqp://guest:guest@localhost/")
    channel = await connection.channel()

    # Declare the exchange
    exchange = await channel.declare_exchange(
        # "raw_data", aio_pika.ExchangeType.TOPIC, durable=True
        "etl",
        aio_pika.ExchangeType.TOPIC,
    )

    # Declare queue
    # queue = await channel.declare_queue("raw_market_data", durable=True)
    queue = await channel.declare_queue("normalized_market_data", durable=True)

    # Bind queue to exchange
    # await queue.bind(exchange, routing_key="raw.market")
    await queue.bind(exchange, routing_key="normalized.market")

    # Consume messages
    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process():
                print("Received:", message.body.decode())


if __name__ == "__main__":
    asyncio.run(main())
