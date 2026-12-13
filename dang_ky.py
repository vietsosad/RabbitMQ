import argparse
from pathlib import Path
from uuid import uuid4

import pika

from rabbit import Enrollment, connect, declare_exchange, exchange_name, positive_int


def main():
    parser = argparse.ArgumentParser(description="Phát sự kiện đăng ký môn qua RabbitMQ")
    actions = parser.add_subparsers(dest="action", required=True)
    enroll = actions.add_parser("enroll", help="Tạo một thông báo mới")
    enroll.add_argument("student_id")
    enroll.add_argument("course_id")
    enroll.add_argument("credits", type=positive_int)
    enroll.add_argument("--save", type=Path, help="Lưu thông báo thành JSON để gửi lại")
    replay = actions.add_parser("replay", help="Gửi lại JSON đã lưu với cùng mã thông báo")
    replay.add_argument("file", type=Path)
    args = parser.parse_args()

    if args.action == "replay":
        body = args.file.read_bytes()
        event = Enrollment.decode(body)
        action = "Gửi lại"
    else:
        event = Enrollment(args.student_id, args.course_id, args.credits, str(uuid4()))
        body = event.encode()
        if args.save:
            with args.save.open("xb") as file:
                file.write(body)
        action = "Phát"

    with connect() as connection:
        channel = connection.channel()
        exchange = exchange_name()
        declare_exchange(channel, exchange)
        channel.confirm_delivery()
        try:
            channel.basic_publish(
                exchange=exchange,
                routing_key="",
                body=body,
                properties=pika.BasicProperties(
                    content_type="application/json", delivery_mode=2, message_id=event.message_id
                ),
                mandatory=True,
            )
        except pika.exceptions.UnroutableError:
            parser.exit(1, "Chưa có queue nào được bind. Hãy chạy tao_queue.py trước khi gửi.\n")

    print(f"[Đăng ký] {action} {event.message_id} | {event.student_id} / {event.course_id} / {event.credits} TC")


if __name__ == "__main__":
    main()
