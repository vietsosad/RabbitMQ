from collections import defaultdict

from rabbit import consume, consumer_parser


def main():
    parser = consumer_parser("Thống kê số sinh viên đăng ký theo môn", "thong-ke")
    students = defaultdict(set)

    def update_count(event):
        course_students = students[event.course_id]
        course_students.add(event.student_id)
        return f"Môn {event.course_id} có {len(course_students)} SV."

    consume("Thống kê", parser.parse_args(), update_count)


if __name__ == "__main__":
    main()
