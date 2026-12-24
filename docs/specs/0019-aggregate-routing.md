# [#19] Định tuyến topic theo loại aggregate

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #19](https://github.com/vietthanh1999/cdconnector/issues/19) · [PR #80](https://github.com/vietthanh1999/cdconnector/pull/80) · [Hướng dẫn](../configuration.md#topic-naming)

## 1. Bối cảnh và vấn đề

Nếu lấy tên bảng làm topic, các aggregate dùng chung một outbox sẽ bị buộc vào cùng luồng vật lý.

## 2. Mục tiêu và giải pháp

Cho phép cấu hình topic bằng một vị trí thay thế dành cho aggregate_type.

## 3. User Stories

1. Là nhóm tiêu thụ đơn hàng, tôi muốn nhận OrderPaid và OrderShipped trên cùng topic dù tên bảng nguồn thay đổi.

## 4. Hành vi mong đợi

Mẫu `commerce.{{aggregate_type}}.events.v1` với order tạo `commerce.order.events.v1`. Mẫu tùy chỉnh hợp lệ vẫn dùng được. Giá trị order/item bị từ chối.

## 5. Quyết định thiết kế và kiến trúc

Kiểm tra mẫu khi cấu hình và tên hoàn chỉnh trước khi mã hóa. Tên có 1–249 ký tự ASCII hợp lệ, không được chỉ là một hoặc hai dấu chấm.

## 6. Phạm vi loại trừ

Không thay thế schema, table hoặc tự sửa chữ hoa, chữ thường của aggregate.

## 7. Tiêu chí nghiệm thu

- [x] Các sự kiện cùng aggregate_type sử dụng cùng tuyến, độc lập với bảng nguồn.
- [x] Thiếu, lặp hoặc dùng sai biến thay thế và tên kết quả không hợp lệ đều bị chặn trước khi gửi.

## 8. Chiến lược kiểm thử

Chạy `go test ./internal/routing ./internal/sink/kafka`. Đối chiếu `TestResolveTopic` với `TestInvalidTopicTemplate`, `TestInvalidTopicName` và `TestProducerTopicTemplate`.

## 9. Rủi ro và khả năng tương thích

Đổi tên topic làm thay đổi luồng mà consumer theo dõi. Giữ phiên bản topic ổn định cho thay đổi tương thích và chuẩn bị tuyến mới khi phá vỡ hợp đồng.
