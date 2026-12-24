# Khắc phục tám vấn đề trong cấu hình, luồng sự kiện và lint

## 1. Bối cảnh và vấn đề

Khi đọc YAML, event_version 1.8 và revision 2.9 có thể bị cắt thành 1 và 2. Kafka cho phép gom lô một phút trong khi thời hạn giao chỉ ba mươi giây. Giải mã Unicode lỗi có thể âm thầm đổi dữ liệu. Một số quy tắc còn lặp lại giữa các lớp hoặc chỉ kiểm tra hình thức.

## 2. Mục tiêu và giải pháp

Từ chối đầu vào có nguy cơ mất dữ liệu, thống nhất xử lý giữa hai định dạng và giảm số vị trí cần sửa khi thay đổi hợp đồng. Cải thiện khả năng phát hiện tên hàm mơ hồ và đặc tả chưa hoàn thành.

## 3. User Stories

1. Là người vận hành, tôi muốn cấu hình sai bị phát hiện trước khi chọn writer và muốn thời gian gom lô không tiêu hết ngân sách giao hàng.
2. Là người nhận sự kiện, tôi muốn nội dung Unicode và lựa chọn nén được giữ đúng khi chuyển qua Kafka.
3. Là người bảo trì, tôi muốn lint và kiểm thử bảo vệ hành vi cụ thể mà vẫn cho phép thuật ngữ nghiệp vụ rõ nghĩa.

## 4. Hành vi mong đợi

Trường số nguyên từ YAML hoặc biến môi trường không được tự làm tròn. Từ chối mã surrogate đơn lẻ, giữ nguyên cặp hợp lệ, ký tự thay thế hợp lệ và chuỗi có dấu gạch chéo đã escape. Cả JSON và Avro kiểm tra hủy trước khi xử lý. Khi cấu hình linger một phút, producer vẫn còn ngân sách giao sau thời gian gom lô.

## 5. Quyết định thiết kế và kiến trúc

Giữ kiểm tra cấu hình ngoại tuyến. Dùng chung bước kiểm tra sự kiện, gắn phép tính byte với trường ánh xạ và yêu cầu codec rõ ràng. Đối chiếu đặc tả với chính nội dung mẫu. Giữ quy tắc động từ và danh từ, ưu tiên thuật ngữ có thật trong dự án.

## 6. Phạm vi loại trừ

Không thay đổi định dạng dây của sự kiện hợp lệ, không triển khai điều phối ACK hoặc thay đổi vị trí slot. Không tự động đánh giá ý nghĩa toàn bộ văn bản.

## 7. Tiêu chí nghiệm thu

- [x] Cấu hình số thập phân không thể chọn nhầm phiên bản sự kiện hoặc revision.
- [x] Ngân sách giao bao gồm thời gian gom lô và mọi codec được chấp nhận có ánh xạ cụ thể.
- [x] Hai encoder cùng xử lý hủy và UTC. Payload và header không thay thế âm thầm Unicode lỗi.
- [x] Đảo thứ tự cột, bỏ headers và cột thừa không làm sai giới hạn byte giao dịch.
- [x] Lint chấp nhận AdvanceCheckpoint và BuildReport, từ chối ProcessData và phần còn nguyên câu hỏi của mẫu dù đã gỡ nhãn.

## 8. Chiến lược kiểm thử

Viết kiểm thử hồi quy cho từng nhóm, kiểm tra cả cấu hình từ biến môi trường và hành vi ở ranh giới. Chạy make check, make race, make docs-check, kiểm thử PostgreSQL, capture, Kafka và E2E cho hai định dạng.

Đã chạy các bộ kiểm thử trên. Kiểm tra bổ sung bằng Kafka thật với linger 31 giây, chờ ACK trước khi đóng producer và đọc lại đủ bản ghi bằng consumer độc lập. Tại mức linger một phút, kiểm thử cấu hình xác nhận hạn giao 90 giây.

## 9. Rủi ro và khả năng tương thích

Dữ liệu từng được chuyển đổi ngầm có thể bị từ chối. Thời gian chờ giao tối đa tăng theo linger. Tài liệu phải mô tả thay đổi và cách sửa dữ liệu nguồn trước khi thử lại.
