from rabbit import consume, consumer_parser


def send_confirmation(event):
    return f"Đã gửi email cho sinh viên {event.student_id} về môn {event.course_id}."


if __name__ == "__main__":
    parser = consumer_parser("Thông báo xác nhận đăng ký qua Email", "email")
    consume("Email", parser.parse_args(), send_confirmation)
