# [#18] Gửi sự kiện tới Kafka qua franz-go

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #18](https://github.com/vietthanh1999/cdconnector/issues/18) · [PR #79](https://github.com/vietthanh1999/cdconnector/pull/79) · [Hướng dẫn](../architecture.md#kafka-producer)

## 1. Bối cảnh và vấn đề

Việc tạo client thành công chưa chứng minh broker có thể nhận bản ghi. Lỗi khi dừng cũng có thể bị bỏ qua.

## 2. Mục tiêu và giải pháp

Cung cấp producer có kiểm tra kết nối ban đầu, cấu hình xác nhận và hành vi dừng xác định.

## 3. User Stories

1. Là người vận hành, tôi muốn phát hiện broker không truy cập được và giải phóng client sau lỗi.

## 4. Hành vi mong đợi

Khởi tạo kiểm tra cấu hình và ping tối đa năm giây hoặc theo hạn ngắn hơn của caller. Khi đóng, cố gắng flush rồi giải phóng client kể cả khi flush lỗi.

## 5. Quyết định thiết kế và kiến trúc

Dùng franz-go với acks=all và ghi idempotent trong phiên. Hạn yêu cầu là 10 giây, hạn giao 30 giây mang tính xấp xỉ khi có retry.

## 6. Phạm vi loại trừ

Không bảo đảm loại bỏ trùng lặp qua lần khởi động lại hoặc cam kết exactly-once.

## 7. Tiêu chí nghiệm thu

- [x] Consumer thử nghiệm đọc được bản ghi với khóa mong đợi từ broker cục bộ.
- [x] Broker không khả dụng gây lỗi có giới hạn chờ. Lỗi flush được trả về khi đóng.
- [x] Producer yêu cầu xác nhận từ mọi bản sao đồng bộ, bật ghi idempotent và giới hạn thời gian của từng yêu cầu cùng thời gian giao bản ghi.

## 8. Chiến lược kiểm thử

Chạy `make kafka-check` để kiểm tra `TestProducerDelivery`. Chạy `go test ./internal/sink/kafka` với `TestUnavailableBrokerFailsStartupAndDelivery` và `TestProducerCloseFailure`.

`TestProducerConfig` đọc lại các tùy chọn này từ client.

## 9. Rủi ro và khả năng tương thích

Yêu cầu đang xử lý có thể phải hoàn thành để giữ thứ tự. Dùng deadline khi chờ flush và giữ callback ngắn để tránh chặn quá trình dừng.
