from rabbit import bind_queue, connect, declare_exchange, exchange_name


if __name__ == "__main__":
    with connect() as connection:
        channel = connection.channel()
        exchange = exchange_name()
        declare_exchange(channel, exchange)
        for service in ("email", "hoc-phi", "thoi-khoa-bieu"):
            queue = bind_queue(channel, exchange, service)
            print(f"Đã tạo và bind queue {queue}")
