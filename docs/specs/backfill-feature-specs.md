# Bổ sung đặc tả hồi cứu cho các chức năng đã triển khai

## 1. Bối cảnh và vấn đề

Trước khi áp dụng spec-first, yêu cầu nằm rải rác trong issue, PR và kiểm thử. Người bảo trì khó xác định hành vi nào đã có bằng chứng và phần nào còn là kế hoạch.

## 2. Mục tiêu và giải pháp

Viết một đặc tả tiếng Việt cho mỗi issue từ #1 đến #23 và hai chức năng đã có mã của #66, #67. Liên kết từng tài liệu với nguồn yêu cầu và cách kiểm chứng.

## 3. User Stories

1. Là người bảo trì, tôi muốn đi từ mã issue tới hợp đồng và kiểm thử liên quan để đánh giá thay đổi mà không phải đọc lại toàn bộ lịch sử.

## 4. Hành vi mong đợi

Mục lục phân nhóm theo luồng xử lý. Tên tệp có số issue dùng tiền tố bốn chữ số như 0001, 0002 và 0010 để sắp xếp đúng thứ tự. Giữ nguyên tên của các đặc tả không gắn issue. Mỗi bản hồi cứu chỉ rõ phiên bản đối chiếu. Người đọc nhận biết được thay đổi tên dự án, phạm vi hiện hành và các issue còn mở.

## 5. Quyết định thiết kế và kiến trúc

Dùng mẫu chín mục và quy tắc lint hiện có. Đối chiếu nội dung với bản main sau PR #89, giữ hướng dẫn sử dụng làm nguồn tham chiếu cho hành vi hiện tại.

## 6. Phạm vi loại trừ

Không viết lại lịch sử commit, thay đổi mã chạy, đóng issue hay tạo lại đặc tả đã có của #24. Không lập đặc tả cho tính năng chưa triển khai.

## 7. Tiêu chí nghiệm thu

- [x] Có đủ 25 bản hồi cứu riêng, không trùng mã issue và có liên kết tra cứu.
- [x] Tất cả đặc tả qua kiểm tra cấu trúc và liên kết. Phạm vi kiểm thử được mô tả đúng với bằng chứng.
- [x] Danh sách tệp theo tên giữ đúng thứ tự số issue, bao gồm #24. Lint từ chối tiền tố thiếu chữ số.

## 8. Chiến lược kiểm thử

Đối chiếu danh sách tệp với issue, kiểm tra mục lục và liên kết ngược. Chạy make spec-check, make docs-check, make check và các bộ kiểm thử tích hợp được viện dẫn.

## 9. Rủi ro và khả năng tương thích

Đặc tả hồi cứu có thể phản ánh cải tiến sau PR ban đầu. Ghi rõ mốc đối chiếu và tách việc đã kiểm chứng khỏi tình trạng đóng mở trên GitHub.
