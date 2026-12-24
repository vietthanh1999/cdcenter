# [#8] Quản lý hai kết nối PostgreSQL

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #8](https://github.com/vietthanh1999/cdconnector/issues/8) · [PR #64](https://github.com/vietthanh1999/cdconnector/pull/64) · [Hướng dẫn](../architecture.md#postgresql-sessions)

## 1. Bối cảnh và vấn đề

Luồng replication chiếm một phiên riêng trong khi việc kiểm tra catalog vẫn cần SQL thông thường.

## 2. Mục tiêu và giải pháp

Mở và đóng cặp kết nối như một đơn vị tài nguyên có chủ sở hữu rõ ràng.

## 3. User Stories

1. Là người vận hành, tôi muốn khởi động lại sau lỗi kết nối mà không để lại phiên SQL treo hoặc lộ mật khẩu.

## 4. Hành vi mong đợi

Khi mở phiên replication thất bại, phiên SQL đã mở được đóng ngay cả khi context khởi động đã bị hủy. Khi mở thành công, người gọi chịu trách nhiệm đóng cả hai.

## 5. Quyết định thiết kế và kiến trúc

Dùng pgx cho SQL và một phiên hỗ trợ replication. Giới hạn dọn dẹp sau lỗi khởi tạo trong năm giây với context độc lập.

## 6. Phạm vi loại trừ

Mở kết nối không tạo publication hoặc slot và không bắt đầu đọc dữ liệu.

## 7. Tiêu chí nghiệm thu

- [x] Hai phiên mở được trên PostgreSQL thử nghiệm và thao tác đóng có thể lặp lại.
- [x] DSN sai, thao tác bị hủy hoặc lỗi ở phiên thứ hai không làm lộ thông tin đăng nhập hay bỏ quên phiên đầu.

## 8. Chiến lược kiểm thử

Chạy `make postgres-check`. Đối chiếu `TestIntegrationSessions`, `TestIntegrationPartialFailure`, `TestOpenInvalidDSN` và `TestConnectErrorRedactsDriverDetails`.

## 9. Rủi ro và khả năng tương thích

Việc hủy context khởi động sau khi đã kết nối không thay thế thao tác đóng. Cần ngừng sử dụng cả hai phiên trước khi dọn dẹp.
