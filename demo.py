import argparse
import io
import os
import subprocess
import sys
from contextlib import ExitStack, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4

from rabbit import Enrollment, bind_queue, connect, declare_exchange


ROOT = Path(__file__).resolve().parent
SERVICES = {"email": "email_sv.py", "hoc-phi": "hoc_phi.py", "thoi-khoa-bieu": "thoi_khoa_bieu.py"}


def check(condition, description):
    if not condition:
        raise RuntimeError(description)


def stop(process):
    if process.poll() is None:
        process.kill()
    process.communicate()


class Lab:
    def __init__(self, channel, directory, cleanup):
        self.channel = channel
        self.directory = Path(directory)
        self.cleanup = cleanup
        self.prefix = f"lab-{uuid4().hex[:6]}"

    def exchange(self, case, *subscribers):
        exchange = f"{self.prefix}.{case}"
        declare_exchange(self.channel, exchange)
        self.cleanup.callback(self.channel.exchange_delete, exchange=exchange)
        for subscriber in subscribers:
            self.bind(exchange, subscriber)
        return exchange

    def bind(self, exchange, subscriber):
        queue = bind_queue(self.channel, exchange, subscriber)
        self.cleanup.callback(self.channel.queue_delete, queue=queue)

    def queue_state(self, exchange, subscriber):
        return self.channel.queue_declare(queue=f"{exchange}.{subscriber}", passive=True).method

    def wait_for_consumers(self, exchange, subscriber, expected):
        deadline = monotonic() + 8
        while monotonic() < deadline:
            if self.queue_state(exchange, subscriber).consumer_count == expected:
                return
            sleep(0.05)
        raise TimeoutError(f"Queue {exchange}.{subscriber} chưa có đủ {expected} consumer.")

    def command(self, exchange, script, *args):
        environment = {**os.environ, "PUBSUB_EXCHANGE": exchange, "PYTHONIOENCODING": "utf-8"}
        return subprocess.Popen(
            [sys.executable, "-u", str(ROOT / script), *map(str, args)],
            cwd=ROOT, env=environment, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            encoding="utf-8",
        )

    def publisher(self, exchange, *args):
        with self.command(exchange, "dang_ky.py", *args) as process:
            return self.collect(process)

    def consumer(self, exchange, script, *args):
        process = self.command(exchange, script, *args)
        self.cleanup.callback(stop, process)
        return process

    @staticmethod
    def collect(process):
        try:
            output, _ = process.communicate(timeout=15)
        except subprocess.TimeoutExpired:
            process.kill()
            output, _ = process.communicate()
        print(output, end="")
        check(process.returncode == 0, f"Chương trình dừng với mã {process.returncode}.")
        return output


def private_queues(lab):
    exchange = lab.exchange("c1", *SERVICES)
    saved = lab.directory / "c1.json"
    db = lab.directory / "c1.sqlite3"
    processes = {}
    for service, script in SERVICES.items():
        args = ("--db", db) if service == "hoc-phi" else ()
        processes[service] = lab.consumer(exchange, script, "--limit", 1, *args)
    for service in processes:
        lab.wait_for_consumers(exchange, service, 1)
    print("RabbitMQ báo cả ba consumer sẵn sàng trên ba queue riêng.")
    lab.publisher(exchange, "enroll", "SV001", "CT101", 3, "--save", saved)
    message_id = Enrollment.decode(saved.read_bytes()).message_id
    for service, process in processes.items():
        output = lab.collect(process)
        check(message_id in output and "Đã ACK 1" in output, f"{service} chưa xác nhận sự kiện.")
    print("Đối chiếu: 3/3 chương trình xử lý cùng một mã thông báo.")


def shared_queue(lab):
    exchange = lab.exchange("c2", "chung")
    db = lab.directory / "c2.sqlite3"
    processes = []
    for service, script in SERVICES.items():
        args = ("--db", db) if service == "hoc-phi" else ()
        process = lab.consumer(exchange, script, "--queue", "chung", "--idle-timeout", 4, *args)
        processes.append(process)
    lab.wait_for_consumers(exchange, "chung", 3)
    print("RabbitMQ báo 3 consumer đang cùng đọc queue chung.")
    lab.publisher(exchange, "enroll", "SV001", "CT101", 3)
    outputs = [lab.collect(process) for process in processes]
    check(sum("Đã ACK 1" in output for output in outputs) == 1, "Phải có đúng một consumer ACK.")
    check(sum("Đã ACK 0" in output for output in outputs) == 2, "Hai consumer còn lại phải nhận 0.")
    print("Đối chiếu: chỉ 1/3 chương trình xử lý thông báo đó.")


def offline_tuition(lab):
    exchange = lab.exchange("c3", "hoc-phi")
    db = lab.directory / "c3.sqlite3"
    print("Thử A — bật Học phí, rồi để chương trình dừng khi queue rỗng.")
    process = lab.consumer(exchange, "hoc_phi.py", "--idle-timeout", 2, "--db", db)
    lab.wait_for_consumers(exchange, "hoc-phi", 1)
    lab.collect(process)
    lab.wait_for_consumers(exchange, "hoc-phi", 0)
    initial = lab.queue_state(exchange, "hoc-phi")
    print(f"Queue Học phí vẫn được bind. Consumer đang chạy: {initial.consumer_count}.")
    for index in range(1, 6):
        lab.publisher(exchange, "enroll", "SV001", f"CT10{index}", 2)
    waiting = lab.queue_state(exchange, "hoc-phi").message_count
    print(f"RabbitMQ báo {waiting} thông báo đang chờ trước khi bật lại Học phí.")
    check(waiting == 5, "Queue Học phí phải giữ đủ 5 thông báo.")
    output = lab.collect(lab.consumer(exchange, "hoc_phi.py", "--limit", 5, "--db", db))
    check("Đã ACK 5" in output and "tổng 5.000.000 đ" in output, "Kết quả học phí phải đủ 5 môn.")

    exchange = lab.exchange("c3-muon", "email")
    print("\nThử B — chỉ queue Email đã bind khi phát. Queue Học phí được bind sau.")
    lab.publisher(exchange, "enroll", "SV001", "CT106", 2)
    lab.bind(exchange, "hoc-phi")
    pending = lab.queue_state(exchange, "hoc-phi").message_count
    check(pending == 0, "Queue bind sau phải có 0 thông báo cũ.")
    print(f"RabbitMQ báo {pending} thông báo trong queue Học phí vừa bind.")


def new_subscriber(lab):
    exchange = lab.exchange("c4", *SERVICES)
    email = lab.consumer(exchange, "email_sv.py", "--limit", 2)
    lab.wait_for_consumers(exchange, "email", 1)
    lab.bind(exchange, "thong-ke")
    stats = lab.consumer(exchange, "thong_ke.py", "--limit", 2)
    lab.wait_for_consumers(exchange, "thong-ke", 1)
    print("Thêm queue Thống kê và bind vào exchange hiện có.")
    print("Cùng chạy dang_ky.py enroll như trước.")
    lab.publisher(exchange, "enroll", "SV001", "CT101", 3)
    lab.publisher(exchange, "enroll", "SV002", "CT101", 3)
    check("Đã ACK 2" in lab.collect(email), "Email vẫn phải xử lý cả hai đăng ký.")
    output = lab.collect(stats)
    check("Đã ACK 2" in output and "CT101 có 2 SV" in output, "Sĩ số CT101 phải là 2.")


def duplicate_tuition(lab):
    exchange = lab.exchange("c5", "hoc-phi", "cong-moi-lan")
    saved = lab.directory / "c5.json"
    db = lab.directory / "c5.sqlite3"
    naive_db = lab.directory / "c5-naive.sqlite3"
    print("Cùng gửi một đăng ký 3 tín chỉ đến hai cách tính.")
    lab.publisher(exchange, "enroll", "SV001", "CT101", 3, "--save", saved)
    message_id = Enrollment.decode(saved.read_bytes()).message_id
    original = lab.collect(lab.consumer(exchange, "hoc_phi.py", "--limit", 1, "--db", db))
    check(message_id in original and "tổng 1.500.000 đ" in original, "Lần đầu phải cộng học phí.")
    print("Phát lại JSON đã lưu, rồi bật Học phí với cùng tệp SQLite.")
    lab.publisher(exchange, "replay", saved)
    replay = lab.collect(lab.consumer(exchange, "hoc_phi.py", "--limit", 1, "--db", db))
    check(message_id in replay and "Bỏ qua thông báo trùng | tổng 1.500.000 đ" in replay,
          "Học phí phải giữ nguyên khi nhận lại cùng mã.")
    print("\nĐối chiếu với chế độ luôn cộng mỗi lần nhận.")
    naive = lab.collect(lab.consumer(
        exchange, "hoc_phi.py", "--queue", "cong-moi-lan", "--limit", 2, "--db", naive_db, "--naive"
    ))
    check(naive.count(message_id) == 2 and "tổng 3.000.000 đ" in naive, "Chế độ đối chiếu phải cộng hai lần.")


def main():
    cases = [
        ("Ba hàng đợi riêng", private_queues),
        ("Ba consumer dùng một hàng đợi", shared_queue),
        ("Học phí tạm dừng", offline_tuition),
        ("Thêm Thống kê sĩ số", new_subscriber),
        ("Gửi lại cùng thông báo", duplicate_tuition),
    ]
    parser = argparse.ArgumentParser(description="Chạy năm câu hỏi trên RabbitMQ thật")
    parser.add_argument("--case", type=int, choices=range(1, len(cases) + 1), help="Chạy riêng một câu")
    parser.add_argument("--output", type=Path, help="Thư mục lưu nhật ký UTF-8 cho từng câu")
    args = parser.parse_args()
    if args.output:
        args.output.mkdir(parents=True, exist_ok=True)

    selected = [(args.case, cases[args.case - 1])] if args.case else enumerate(cases, 1)
    with TemporaryDirectory(prefix="rabbitmq-pubsub-") as directory, connect() as broker:
        for number, (title, scenario) in selected:
            output = io.StringIO()
            try:
                with redirect_stdout(output), ExitStack() as cleanup:
                    print(f"CÂU {number} · {title.upper()}")
                    scenario(Lab(broker.channel(), directory, cleanup))
            finally:
                transcript = output.getvalue()
                print(transcript)
                if args.output:
                    (args.output / f"cau-{number}.txt").write_text(transcript, encoding="utf-8")
    print(f"Hoàn tất câu {args.case} trên RabbitMQ." if args.case else "Hoàn tất 5/5 tình huống trên RabbitMQ.")


if __name__ == "__main__":
    main()
