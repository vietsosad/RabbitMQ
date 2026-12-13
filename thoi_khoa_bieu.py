from collections import defaultdict

from rabbit import consume, consumer_parser


def main():
    parser = consumer_parser("Cập nhật danh sách môn trong thời khóa biểu", "thoi-khoa-bieu")
    courses = defaultdict(set)

    def update_schedule(event):
        student_courses = courses[event.student_id]
        student_courses.add(event.course_id)
        return f"Sinh viên {event.student_id} có các môn: {', '.join(sorted(student_courses))}."

    consume("TKB", parser.parse_args(), update_schedule)


if __name__ == "__main__":
    main()
