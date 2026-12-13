import argparse
import json
import os
from dataclasses import asdict, dataclass

import pika


@dataclass(frozen=True)
class Enrollment:
    student_id: str
    course_id: str
    credits: int
    message_id: str

    def encode(self):
        return json.dumps(asdict(self), ensure_ascii=False).encode("utf-8")

    @classmethod
    def decode(cls, body):
        return cls(**json.loads(body))


def connect():
    url = os.getenv("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/%2F")
    parameters = pika.URLParameters(url)
    parameters.socket_timeout = 5
    parameters.blocked_connection_timeout = 10
    return pika.BlockingConnection(parameters)


def exchange_name():
    return os.getenv("PUBSUB_EXCHANGE", "dang-ky")


def declare_exchange(channel, exchange):
    channel.exchange_declare(exchange=exchange, exchange_type="fanout", durable=True)


def bind_queue(channel, exchange, subscriber):
    queue = f"{exchange}.{subscriber}"
    channel.queue_declare(queue=queue, durable=True)
    channel.queue_bind(queue=queue, exchange=exchange)
    return queue


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("Giá trị phải là số nguyên dương.")
    return number


def consumer_parser(description, default_queue):
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--queue", default=default_queue, help="Tên queue trong exchange hiện tại")
    parser.add_argument("--limit", type=positive_int, help="Dừng sau khi xử lý đủ số thông báo")
    parser.add_argument("--idle-timeout", type=positive_int, help="Dừng khi chờ quá số giây này")
    return parser


def consume(label, args, handle):
    processed = 0
    with connect() as connection:
        channel = connection.channel()
        exchange = exchange_name()
        declare_exchange(channel, exchange)
        queue = bind_queue(channel, exchange, args.queue)
        channel.basic_qos(prefetch_count=1)
        print(f"[{label}] Đang đọc queue {queue}", flush=True)

        try:
            for delivery, _, body in channel.consume(
                queue, auto_ack=False, inactivity_timeout=args.idle_timeout
            ):
                if delivery is None:
                    break
                event = Enrollment.decode(body)
                result = handle(event)
                channel.basic_ack(delivery.delivery_tag)
                processed += 1
                print(f"[{label}] {event.message_id} | {result}", flush=True)
                if processed == args.limit:
                    break
        except KeyboardInterrupt:
            pass
        finally:
            if channel.is_open:
                channel.cancel()

    print(f"[{label}] Đã ACK {processed} thông báo.", flush=True)
