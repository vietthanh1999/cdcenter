# [#23] Kiểm chứng đường đi từ outbox đến Kafka cho JSON và Avro

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #23](https://github.com/vietthanh1999/cdconnector/issues/23) · [PR #86](https://github.com/vietthanh1999/cdconnector/pull/86) · [Hướng dẫn](../development.md#outbox-delivery-check)

## 1. Bối cảnh và vấn đề

Từng adapter có thể vượt qua kiểm thử riêng nhưng vẫn làm sai định danh, headers hoặc payload khi ghép thành luồng.

## 2. Mục tiêu và giải pháp

Đọc cùng các giao dịch PostgreSQL và đối chiếu bản ghi Kafka qua consumer độc lập trên hai topic mới.

## 3. User Stories

1. Là người tích hợp, tôi muốn chứng minh thanh toán đã commit chỉ xuất hiện một lần trong kịch bản thử và có dữ liệu tương đương ở hai định dạng.

## 4. Hành vi mong đợi

Rollback một lần thanh toán, commit OrderPaid, sửa bảng nghiệp vụ, xóa dòng outbox rồi commit CaptureMarker. Đọc JSON trên commerce.order.events.v1 trước khi bật registry. Đọc Avro trên commerce.order.events.v2 sau khi đăng ký hai writer.

## 5. Quyết định thiết kế và kiến trúc

Dùng PostgreSQL và Kafka tạm, Apicurio Registry và goavro ở phía đọc. Topic một partition và marker cuối giúp phát hiện bản ghi dư mà không dựa vào thời gian chờ im lặng.

## 6. Phạm vi loại trừ

Không chứng minh exactly-once, phục hồi sau sự cố hoặc khả năng chạy liên tục của CLI.

## 7. Tiêu chí nghiệm thu

- [x] Mỗi topic có OrderPaid ở offset 0 và CaptureMarker ở offset 1 với ID gốc. Rollback, thao tác nghiệp vụ riêng và dọn dẹp không thêm bản ghi.
- [x] Hai định dạng khớp khóa, headers, phiên bản, thời điểm UTC và payload. Avro sai không tạo bản ghi JSON thay thế.

## 8. Chiến lược kiểm thử

Chạy `make e2e-check` với Docker. `TestOutboxDelivery` đọc đến marker, giải mã theo schema ID thực và kiểm tra cả nhánh lỗi trước khi dọn dịch vụ.

## 9. Rủi ro và khả năng tương thích

Điều kiện offset chỉ đúng với topic mới một partition. Dùng tài nguyên tách biệt để dữ liệu cũ không ảnh hưởng phép thử.
