# [#11] Đọc luồng logical replication và xử lý keepalive

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #11](https://github.com/vietthanh1999/cdconnector/issues/11) · [PR #71](https://github.com/vietthanh1999/cdconnector/pull/71) · [Hướng dẫn](../architecture.md#logical-replication-stream)

## 1. Bối cảnh và vấn đề

Khi luồng nhàn rỗi, máy chủ có thể yêu cầu phản hồi dù chưa có thêm giao dịch được giao thành công.

## 2. Mục tiêu và giải pháp

Đọc WAL từ vị trí đã xác nhận và phản hồi yêu cầu giữ kết nối mà không đẩy checkpoint.

## 3. User Stories

1. Là người vận hành, tôi muốn dừng một luồng đang chờ dữ liệu mà không làm mất khả năng đọc lại.

## 4. Hành vi mong đợi

Khởi động với slot hiện có và publication đã kiểm tra. Chuyển từng khung WAL theo thứ tự. Khi có yêu cầu keepalive, dùng vị trí ban đầu cho write, flush và apply.

## 5. Quyết định thiết kế và kiến trúc

Dùng pgoutput phiên bản 1 và callback đồng bộ. Sao chép payload để người nhận sở hữu dữ liệu. Hủy context ngắt thao tác mạng và kết thúc phiên replication đang chạy.

## 6. Phạm vi loại trừ

Không dùng WAL end máy chủ quảng bá làm mốc an toàn. Phản hồi theo ACK thuộc issue #26.

## 7. Tiêu chí nghiệm thu

- [x] Thay đổi đã commit tạo khung dữ liệu đại diện cho thay đổi đó.
- [x] Luồng nhàn rỗi đáp ứng keepalive và thoát khi bị hủy, không xác nhận tiến độ mới.

## 8. Chiến lược kiểm thử

Chạy `make postgres-check` với `TestStreamCommittedOutbox`, `TestStreamIdleKeepaliveAndCancellation` và `TestInvalidStreamFrames`.

## 9. Rủi ro và khả năng tương thích

Handler chậm trì hoãn phản hồi keepalive. Khi thoát cần mở cặp kết nối mới và theo dõi lượng WAL còn giữ.
