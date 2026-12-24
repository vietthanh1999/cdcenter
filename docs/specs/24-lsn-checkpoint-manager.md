# [#24] Quản lý checkpoint LSN riêng cho từng connector

## 1. Bối cảnh và vấn đề

Vị trí đọc WAL có thể vượt xa giao dịch cuối cùng đã được Kafka xác nhận. Dùng vị trí đọc để báo tiến độ có thể khiến connector bỏ qua sự kiện khi khởi động lại. [Issue #24](https://github.com/vietthanh1999/cdconnector/issues/24) yêu cầu tách các mốc này theo [ADR 0003](../adr/0003-delivery.md).

## 2. Mục tiêu và giải pháp

Mỗi phiên connector giữ riêng ba mốc trong bộ nhớ, khởi tạo từ vị trí đã xác nhận của slot. Người gọi có thể quan sát nhất quán cả ba mà không làm thay đổi trạng thái.

## 3. User Stories

1. Là người vận hành, tôi muốn phân biệt tiến độ đọc, mốc an toàn và mốc đã báo để biết khi nào connector còn tồn đọng.
2. Là người bảo trì, tôi muốn loại bỏ cập nhật lùi hoặc nhầm phiên để việc báo tiến độ không làm mất dữ liệu.

## 4. Hành vi mong đợi

Từ mốc 100, đọc tới 150 vẫn giữ mốc an toàn và mốc đã báo ở 100. Khi bên điều phối xác nhận chuỗi giao dịch đến cuối giao dịch 120, mốc an toàn lên 120. Nếu trong lúc gửi 120 mốc an toàn lên 140, lần gửi thành công chỉ ghi nhận 120. Gửi lỗi thì giữ nguyên mốc đã báo.

## 5. Quyết định thiết kế và kiến trúc

Mỗi phiên sở hữu một bộ quản lý độc lập. Bên điều phối cung cấp LSN kết thúc giao dịch đã an toàn. Bộ quản lý bảo vệ quan hệ đã báo ≤ an toàn ≤ đã đọc và giữ lại giá trị cụ thể của lần gửi qua một bản chụp gắn với phiên. Mọi cập nhật đồng thời phải giữ nguyên quan hệ này.

## 6. Phạm vi loại trừ

Việc tính chuỗi ACK liên tục thuộc [#25](https://github.com/vietthanh1999/cdconnector/issues/25). Gửi phản hồi qua mạng thuộc [#26](https://github.com/vietthanh1999/cdconnector/issues/26). Không thay đổi CLI, định dạng sự kiện hay lưu thêm checkpoint trên đĩa.

## 7. Tiêu chí nghiệm thu

- [ ] Đọc xa hơn không tự tăng mốc an toàn. Mốc an toàn không vượt vị trí đã đọc.
- [ ] Cập nhật trùng không gây lỗi. Cập nhật lùi bị từ chối và không đổi trạng thái.
- [ ] Ghi nhận đúng mốc đã gửi kể cả khi mốc an toàn thay đổi. Không nhận bản chụp thuộc phiên khác.
- [ ] Hai connector độc lập, kể cả khi có cập nhật đồng thời.

## 8. Chiến lược kiểm thử

Kiểm tra qua API công khai với chuỗi 100, 150, 120, 140. So sánh cả ba mốc trước và sau lỗi. Thử bản chụp cũ, bản chụp khác phiên và thao tác song song bằng make race. Chạy make check và make docs-check để xác minh mã cùng tài liệu.

## 9. Rủi ro và khả năng tương thích

Bộ quản lý không tự chứng minh rằng mọi sự kiện đã được giao. Chỉ dùng mốc do bên điều phối xác nhận. Sau khi kết nối lại, tạo phiên mới từ vị trí của slot. Chấp nhận khả năng giao lại theo hợp đồng hiện hành.
