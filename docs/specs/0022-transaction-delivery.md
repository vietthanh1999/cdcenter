# [#22] Đối chiếu phản hồi Kafka với từng lần giao dịch

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #22](https://github.com/vietthanh1999/cdconnector/issues/22) · [PR #85](https://github.com/vietthanh1999/cdconnector/pull/85) · [Hướng dẫn](../architecture.md#transaction-delivery)

## 1. Bối cảnh và vấn đề

Producer có thể nhận đủ bản ghi nhưng broker từ chối một dòng sau đó. Callback còn có thể tới muộn hoặc sai thứ tự.

## 2. Mục tiêu và giải pháp

Theo dõi từng lần gửi độc lập và chỉ kết luận thành công khi tất cả dòng đều được nhận và giao thành công.

## 3. User Stories

1. Là người điều phối, tôi muốn biết chính xác lần gửi nào thất bại để không ghi nhận thành công cho giao dịch còn thiếu ACK.

## 4. Hành vi mong đợi

SubmitTransaction trả đối tượng theo dõi kể cả khi bị từ chối giữa lô. WaitForDelivery chờ các dòng đã nhận, sắp kết quả theo thứ tự nguồn và tổng hợp lỗi gửi cùng lỗi giao.

## 5. Quyết định thiết kế và kiến trúc

Gắn callback vào chỉ số dòng của từng lần gửi. Kết quả đầu tiên của dòng được giữ lại. Callback lặp không thay thế dòng còn thiếu.

## 6. Phạm vi loại trừ

Không tính chuỗi giao dịch liên tục hoặc cập nhật slot. Hủy lần chờ không có nghĩa là các bản ghi đã bị hủy.

## 7. Tiêu chí nghiệm thu

- [x] Callback đến muộn, trùng hoặc đảo thứ tự không làm hoàn tất nhầm giao dịch.
- [x] Lỗi định tuyến, mã hóa hoặc tra schema không đưa dòng lỗi vào hàng đợi. Các dòng đã nhận vẫn được đối chiếu.
- [x] Khi broker xác nhận, mỗi dòng đã nhận có đúng một kết quả khớp giao dịch, chỉ số dòng và mã sự kiện.

## 8. Chiến lược kiểm thử

Chạy `go test -race ./internal/relay ./internal/sink/kafka`. Kiểm tra `TestDelayedFailureStaysWithOriginalTransaction`, `TestPartialSubmissionFailsTransaction` và `TestSchemaLookupFailureStopsSubmissionBeforeEnqueue`. Dùng `make kafka-check` để kiểm tra ACK thật.

`TestProducerDelivery` đối chiếu từng kết quả từ broker thật.

## 9. Rủi ro và khả năng tương thích

Khi hết hạn chờ, dùng context mới để chờ lại trước khi retry. Gửi lại cả lô có thể lặp những dòng đã thành công.
