from database import get_connection


def process_order(order):
    print(
        f"Processing order {order['order_id']} "
        f"for user {order['user_id']}"
    )

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO orders (
                    order_id,
                    user_id,
                    product,
                    amount
                )
                VALUES (%s, %s, %s, %s)
                """,
                (
                    order["order_id"],
                    order["user_id"],
                    order["product"],
                    order["amount"],
                ),
            )

    print(f"Order {order['order_id']} stored in PostgreSQL")

    return True