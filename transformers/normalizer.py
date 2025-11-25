import asyncio
import aio_pika
import asyncpg
import json

# POSTGRES_DSN = "postgres://app:app@postgres:5432/etl_db"
POSTGRES_DSN = "postgresql://app:app@localhost:5432/etl_db"


async def normalize(data: dict):
    return {
        "merchant_id": data["merchant_id"],
        "price_cents": int(float(data["price"]) * 100),
        "currency": data["currency"],
    }


async def main():
    # DB connection
    db = await asyncpg.connect(POSTGRES_DSN)

    await db.execute("""
        CREATE TABLE IF NOT EXISTS normalized_data (
            id SERIAL PRIMARY KEY,
            merchant_id TEXT,
            price_cents INTEGER,
            currency TEXT,
            created_at TIMESTAMPTZ DEFAULT NOW()
        );
    """)

    # RabbitMQ connection
    connection = await aio_pika.connect_robust("amqp://guest:guest@localhost/")
    channel = await connection.channel()

    exchange = await channel.declare_exchange("etl", aio_pika.ExchangeType.TOPIC)
    queue = await channel.declare_queue("raw_market_data", durable=True)

    async with queue.iterator() as q:
        async for message in q:
            async with message.process():
                raw = json.loads(message.body)
                normalized = await normalize(raw)

                # Store to Postgres
                await db.execute(
                    """
                    INSERT INTO normalized_data (merchant_id, price_cents, currency)
                    VALUES ($1, $2, $3)
                    """,
                    normalized["merchant_id"],
                    normalized["price_cents"],
                    normalized["currency"],
                )

                # Publish normalized event
                await exchange.publish(
                    aio_pika.Message(
                        body=json.dumps(normalized).encode(),
                        content_type="application/json",
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    ),
                    routing_key="normalized.market",
                )

                print("[normalizer] stored + published:", normalized)


if __name__ == "__main__":
    asyncio.run(main())
