# [#67] Mã hóa sự kiện Avro theo writer đã đăng ký

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #67](https://github.com/vietthanh1999/cdconnector/issues/67) · [PR #86](https://github.com/vietthanh1999/cdconnector/pull/86) · [Hướng dẫn](../configuration.md#avro-writers)
>
> Issue còn mở ở thời điểm đối chiếu. PR #86 đã đưa [phần triển khai cf3d5b2](https://github.com/vietthanh1999/cdconnector/commit/cf3d5b2ff9090d03e414861d6133cbd80966d2a7) vào main.

## 1. Bối cảnh và vấn đề

Một topic Avro có thể nhận nhiều loại sự kiện. Consumer cần xác định chính xác writer dùng cho từng giá trị mà không làm mất độ chính xác của payload.

## 2. Mục tiêu và giải pháp

Giữ JSON trong outbox và chuyển toàn bộ envelope sang Avro khi connector chọn định dạng này.

## 3. User Stories

1. Là nhóm tiêu thụ Avro, tôi muốn giải mã bằng schema ID trên bản ghi để đọc đúng dữ liệu theo từng phiên bản.

## 4. Hành vi mong đợi

Cấu hình yêu cầu URL registry và ánh xạ writer tường minh. Một byte 0 và bốn byte schema ID theo thứ tự big-endian đứng trước dữ liệu Avro. Khóa và headers có cùng quy tắc với JSON.

## 5. Quyết định thiết kế và kiến trúc

Chọn writer theo topic, event_type và event_version. Kiểm tra kiểu và tập trường trước khi mã hóa. Từ chối tên trường JSON trùng sau khi giải mã ký tự thoát, kể cả trong đối tượng lồng nhau.

## 6. Phạm vi loại trừ

Không trộn JSON và Avro trên cùng tuyến đã cấu hình, không dùng JSON dự phòng và không đăng ký schema trong quá trình gửi.

## 7. Tiêu chí nghiệm thu

- [x] Bộ giải mã độc lập đọc đúng hai loại sự kiện trên cùng topic Avro cùng phiên bản, thời gian UTC, khóa, headers và payload có kiểu.
- [x] Cấu hình thiếu ánh xạ, payload không tương thích hoặc registry lỗi không tạo bản ghi thành công.
- [x] Số nguyên 64 bit lớn trong payload lồng nhau được giữ chính xác. Giá trị vượt phạm vi hoặc cần làm tròn bị từ chối.
- [x] Cấu hình trộn JSON và Avro trên cùng topic, URL không hợp lệ hoặc bật tự đăng ký bị từ chối. Bỏ trống định dạng vẫn chọn JSON.
- [x] Tài liệu có cách đăng ký trước và schema OrderPaid mẫu được dùng trực tiếp trong kiểm thử.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/config ./internal/encoding ./internal/sink/kafka` với `TestAvroConfig`, `TestAvroEvent` và `TestSchemaLookupFailureStopsSubmissionBeforeEnqueue`. Dùng `make e2e-check` để đối chiếu kết quả qua goavro.

`TestAvroEvent` dùng schema mẫu và giải mã độc lập. `TestAvroConfig` cùng `TestSerializationConfig` kiểm tra các tổ hợp cấu hình. Đối chiếu [hướng dẫn cấu hình Avro](../configuration.md#avro-writers).

## 9. Rủi ro và khả năng tương thích

Khi chuyển từ JSON, cấp topic mới và phối hợp chuyển consumer. PostgreSQL jsonb có thể đã gộp khóa trùng trước khi mã hóa nên ứng dụng cần kiểm soát dữ liệu đầu vào.
