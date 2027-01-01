# Lab 7 — Client-Centric Session Proxy

## Thông tin bài nộp

- Sinh viên: **Lê Hồng Thái**
- Mã sinh viên: **N23DCCN054**
- Email trường: **n23dccn054@student.ptithcm.edu.vn**
- Đơn vị: Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện TP. Hồ Chí Minh
- Môn học: **INT1405 – Hệ thống Phân tán**

Đề: `Lect07_consistency_models.pdf, slide 37–38 (trang PDF 42–43)` trong Htpt.zip.

## Chạy

Từ thư mục chứa file chạy, dùng Python 3.10 trở lên. Trên Windows dùng `py -m venv .venv` và thay `.venv/bin/python` bằng `.venv\Scripts\python.exe`.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python app.py
```

Mở http://127.0.0.1:5107. Ctrl+C để dừng.

## Cách hoạt động và ví dụ

Một proxy trong backend Flask đứng trước ba TCP replica S1,S2,S3. Proxy giữ `V_read`, `V_write`; mỗi replica giữ vector, write set và dữ liệu riêng. Vector ba thành phần đếm số write gốc của từng replica, không phải thời gian vật lý.

- **Read-your-writes**: ghi Alice tại S1 làm V_write=[1,0,0]. Đọc trực tiếp ở S2 còn trả ∅. Đọc qua proxy yêu cầu S2 bao phủ V_write; proxy stall, lấy write set từ S1, áp dụng ở S2, rồi mới trả Alice.
- **Monotonic reads**: sau khi đọc Alice từ S1, V_read=[1,0,0]. Chuyển sang S3 không được trả trạng thái cũ hơn. Demo cho thấy đọc bỏ bảo đảm và đọc được bảo đảm cạnh nhau.
- **Đồng bộ replica** lấy write set còn thiếu qua TCP; nút Bật/tắt nhân bản cho phép quan sát replica chậm. Tham số trễ áp dụng cho các đợt nhân bản tự động.

Có thể tự ghi ở nhiều replica qua cùng proxy rồi đổi đích đọc. Nếu không lấy đủ các write đã biết thì proxy báo chặn đọc, không trả dữ liệu cũ. Write set có dependency vector; chỉ áp dụng khi đủ dependency và counter liên tiếp. Một proxy duy nhất đánh sequence cho write để giải quyết thứ tự cập nhật key trong phạm vi demo. Không tuyên bố triển khai multi-client consensus. Reset xóa phiên và RAM.

## Cấu trúc

`app.py` phục vụ web và API Flask, `engine.py` chứa thuật toán của bài, `core.py` cung cấp tiện ích nền. Giao diện nằm trong `templates/` và `static/`. Có thể tải trace JSON trực tiếp từ trang web.

Trong kịch bản Monotonic Reads, một client khác ghi vào S1. Phiên đang kiểm tra đọc S1 trước, tăng V_read và giữ V_write bằng 0. Sau đó nó đọc S3 đang cũ. Kết quả đối chứng cho thấy chỉ Monotonic Reads bị vi phạm, rồi proxy lấy write set để S3 bắt kịp.

## Minh chứng

- [Ảnh chụp thực nghiệm](evidence/demo.png)
- [Trace RYW, MR và phục hồi write set](evidence/write-set-trace.json)
- [Ảnh Read Your Writes](evidence/demo-ryw.png)
