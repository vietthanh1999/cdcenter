# [#6] Dựng PostgreSQL và Kafka cho thử nghiệm thanh toán

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #6](https://github.com/vietthanh1999/cdconnector/issues/6) · [PR #61](https://github.com/vietthanh1999/cdconnector/pull/61) · [Hướng dẫn](../development.md#local-postgresql-and-kafka)

## 1. Bối cảnh và vấn đề

Thử CDC trên máy cá nhân cần dữ liệu có thể tạo lại và một giao dịch ghi cả đơn hàng lẫn sự kiện.

## 2. Mục tiêu và giải pháp

Khởi tạo hai dịch vụ bằng Compose, bật logical replication và chuẩn bị bảng orders cùng outbox_events.

## 3. User Stories

1. Là người phát triển, tôi muốn thử thanh toán thành công và rollback để kiểm chứng tính nguyên tử của outbox.

## 4. Hành vi mong đợi

Sau khi các dịch vụ sẵn sàng, giao dịch thanh toán cập nhật đơn hàng và thêm sự kiện cùng lúc. Rollback giữ trạng thái đơn cũ và không để lại sự kiện.

## 5. Quyết định thiết kế và kiến trúc

Health check xác định thời điểm bắt đầu. Dữ liệu SQL mẫu và thao tác nghiệp vụ dùng chung một giao dịch PostgreSQL.

## 6. Phạm vi loại trừ

Không cấu hình cụm production hoặc chứng minh sự kiện đã được chuyển qua Kafka.

## 7. Tiêu chí nghiệm thu

- [x] Compose khởi động được hai dịch vụ với volume mới và Kafka có thể truy cập.
- [x] Kiểm tra thanh toán, thử lại và rollback bảo toàn số sự kiện mong đợi.

## 8. Chiến lược kiểm thử

Chạy `make dev-check` trong dự án Compose tách biệt với volume mới. Kiểm tra trạng thái dịch vụ và kết quả kiểm tra SQL sau từng giao dịch.

## 9. Rủi ro và khả năng tương thích

Volume cũ có thể giữ cấu trúc ban đầu. Chọn tên dự án và cổng riêng để không tác động dữ liệu đang sử dụng.
