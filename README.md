# Một lượt đăng ký môn đi qua RabbitMQ

Sinh viên **SV001** đăng ký môn **CT101**, 3 tín chỉ. Email cần gửi xác nhận, Học phí cần cộng **1.500.000 đ**, và Thời khóa biểu cần thêm CT101. Trong bài thực hành này, chương trình Đăng ký chỉ phát một sự kiện. RabbitMQ chuyển sự kiện đó đến từng bên quan tâm qua exchange `fanout`.

[Bài nộp PDF](ket-qua-thuc-nghiem.pdf) trả lời đủ năm câu và kèm ảnh chụp cửa sổ console lúc chạy. [Thư mục `results`](results) có ảnh và nhật ký UTF-8 của từng lần thử.

```mermaid
flowchart LR
    P[Đăng ký] --> X{Exchange fanout}
    X --> E[Queue Email] --> ES[Email]
    X --> H[Queue Học phí] --> HS[Học phí]
    X --> T[Queue Thời khóa biểu] --> TS[Thời khóa biểu]
```

## Theo dấu thông báo qua năm tình huống

### 1. Ba chương trình cùng biết SV001 đã đăng ký

Đăng ký phát CT101 một lần. RabbitMQ đưa một bản sao vào mỗi queue đã bind. Trong ảnh, Email, Học phí và Thời khóa biểu đều in cùng `message_id` và mỗi bên ACK một lần. [Ảnh console](results/cau-1.png) · [Nhật ký gốc](results/cau-1.txt)

### 2. Chuyện gì xảy ra nếu gộp ba queue thành một?

Vẫn là đăng ký CT101, nhưng lần này ba chương trình cùng đọc queue `chung`. Chúng trở thành các consumer cạnh tranh. RabbitMQ phân bản sao trong queue cho một consumer. Lần thử ghi nhận một chương trình ACK 1 và hai chương trình ACK 0. [Ảnh console](results/cau-2.png) · [Nhật ký gốc](results/cau-2.txt)

### 3. Học phí tắt đúng lúc có năm lượt đăng ký

RabbitMQ ghi nhận **0 consumer và 5 tin đang chờ** trong queue Học phí. Khi bật lại, Học phí ACK đủ 5 tin. Ở lần thử kế tiếp, queue Học phí được bind sau khi phát và nhận **0 tin cũ**. Cần tạo và bind queue từ trước, dùng queue durable và message persistent để giữ tin qua lần khởi động lại broker, rồi ACK thủ công sau khi xử lý. [Nhật ký gốc](results/cau-3.txt) · [RabbitMQ về độ bền của queue](https://www.rabbitmq.com/docs/queues#durability)

![Cửa sổ console chạy câu 3, gồm phép thử có 5 tin đang chờ và phép thử bind muộn có 0 tin](results/cau-3.png)

### 4. Nhà trường muốn đếm sĩ số CT101

Chương trình Thống kê tham gia bằng cách bind queue riêng vào exchange hiện có. Hai sinh viên đăng ký CT101 qua cùng chương trình Đăng ký. Email vẫn xác nhận cả hai lượt và Thống kê in sĩ số tăng từ **1 lên 2**. [Ảnh console](results/cau-4.png) · [Nhật ký gốc](results/cau-4.txt)

### 5. Đăng ký phát lại đúng thông báo cũ

Cùng `message_id` của lần đăng ký 3 tín chỉ xuất hiện hai lần. Chế độ cộng mỗi lần nhận cho tổng **3.000.000 đ**. Chế độ mặc định lưu khoản thu với `message_id` duy nhất trong SQLite và ACK sau khi commit. Học phí được bật lại với cùng tệp SQLite, nhận ra mã đã xử lý, và tổng vẫn là **1.500.000 đ**. [Ảnh console](results/cau-5.png) · [Nhật ký gốc](results/cau-5.txt)

## Chạy lại bài thực hành

Cần Python 3.10 trở lên và Docker Desktop đang chạy. Các lệnh bên dưới dùng PowerShell trong thư mục repo.

```powershell
docker run -d --name pubsub-lab-rabbit -p 127.0.0.1:5672:5672 -p 127.0.0.1:15672:15672 rabbitmq:4-management
docker exec pubsub-lab-rabbit rabbitmq-diagnostics -q check_running
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe demo.py
```

Nếu container đã có sẵn, dùng `docker start pubsub-lab-rabbit` khi nó đang dừng. Nếu kiểm tra báo broker đang khởi động, chạy lại lệnh `check_running` trước khi chạy demo. Giao diện quản lý tại <http://localhost:15672> dùng tài khoản `guest` và mật khẩu `guest`. Có thể đặt `RABBITMQ_URL` để trỏ tới broker khác.

Mỗi tình huống dùng exchange và queue riêng. Script dọn các tài nguyên này khi kết thúc. Có thể chạy riêng một câu và lưu nhật ký vào thư mục khác để đối chiếu với bài nộp.

```powershell
.\.venv\Scripts\python.exe demo.py --case 3 --output results-local
```

### Chạy từng chương trình

Tạo exchange `dang-ky` và bind ba queue trước khi phát.

```powershell
.\.venv\Scripts\python.exe tao_queue.py
```

Chạy từng subscriber trong một cửa sổ PowerShell riêng. Có thể bật Thống kê sau để xem cách thêm subscriber ở câu 4.

```powershell
.\.venv\Scripts\python.exe email_sv.py
.\.venv\Scripts\python.exe hoc_phi.py
.\.venv\Scripts\python.exe thoi_khoa_bieu.py
.\.venv\Scripts\python.exe thong_ke.py
```

Trong một cửa sổ khác, đăng ký CT101 rồi gửi lại sự kiện đã lưu.

```powershell
$eventFile = Join-Path ([System.IO.Path]::GetTempPath()) "ct101-$(New-Guid).json"
.\.venv\Scripts\python.exe dang_ky.py enroll SV001 CT101 3 --save $eventFile
.\.venv\Scripts\python.exe dang_ky.py replay $eventFile
```

Đơn giá minh họa là 500.000 đồng mỗi tín chỉ. Email mô phỏng gửi thư bằng một dòng log. Thời khóa biểu và Thống kê giữ dữ liệu trong bộ nhớ, còn Học phí lưu các khoản đã tính trong SQLite. Dùng `Ctrl+C` để dừng subscriber.
