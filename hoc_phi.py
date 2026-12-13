import sqlite3
from contextlib import closing
from pathlib import Path

from rabbit import consume, consumer_parser


DONG_PER_CREDIT = 500_000


def money(amount):
    return f"{amount:,}".replace(",", ".") + " đ"


def main():
    parser = consumer_parser("Tính tổng học phí theo sinh viên", "hoc-phi")
    parser.add_argument("--db", type=Path, default=Path("hoc-phi.sqlite3"))
    parser.add_argument("--naive", action="store_true", help="Cộng mỗi lần nhận để đối chiếu ở câu 5")
    args = parser.parse_args()

    with closing(sqlite3.connect(args.db, timeout=10)) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS charges (
                message_id TEXT UNIQUE,
                student_id TEXT NOT NULL,
                amount INTEGER NOT NULL
            )
        """)

        def add_charge(event):
            amount = event.credits * DONG_PER_CREDIT
            # Chế độ đối chiếu dùng NULL để mỗi lần nhận tạo một khoản mới.
            message_id = None if args.naive else event.message_id
            with db:
                inserted = db.execute(
                    """
                    INSERT INTO charges (message_id, student_id, amount) VALUES (?, ?, ?)
                    ON CONFLICT (message_id) DO NOTHING
                    """,
                    (message_id, event.student_id, amount),
                ).rowcount
                total = db.execute(
                    "SELECT SUM(amount) FROM charges WHERE student_id = ?", (event.student_id,)
                ).fetchone()[0]
            change = f"+{money(amount)}" if inserted else "Bỏ qua thông báo trùng"
            return f"{event.student_id} / {event.course_id} | {change} | tổng {money(total)}"

        label = "Học phí cộng mỗi lần" if args.naive else "Học phí"
        consume(label, args, add_charge)


if __name__ == "__main__":
    main()
