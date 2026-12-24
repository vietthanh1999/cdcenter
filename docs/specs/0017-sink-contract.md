# [#17] Định nghĩa hợp đồng giao sự kiện cho sink

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #17](https://github.com/vietthanh1999/cdconnector/issues/17) · [PR #78](https://github.com/vietthanh1999/cdconnector/pull/78) · [Hướng dẫn](../architecture.md#sink-contract)

## 1. Bối cảnh và vấn đề

Nếu relay phụ thuộc trực tiếp vào client Kafka, việc thử hủy thao tác và lỗi giao từng dòng sẽ cần broker thật.

## 2. Mục tiêu và giải pháp

Cung cấp giao diện gửi, chờ xử lý hàng đợi và đóng tài nguyên có hỗ trợ context.

## 3. User Stories

1. Là người phát triển relay, tôi muốn thay producer bằng sink thử nghiệm để kiểm tra từng kết quả với dòng nguồn.

## 4. Hành vi mong đợi

Bản ghi được nhận có đúng một callback hoàn tất. Bản ghi bị từ chối ngay không có callback. Nếu dòng thứ ba bị từ chối, dừng gửi và vẫn chờ kết quả hai dòng đầu.

## 5. Quyết định thiết kế và kiến trúc

Relay sở hữu giao diện. Mỗi kết quả đi kèm tên connector, XID, end LSN và chỉ số dòng từ 0 để phân biệt các lần có cùng event ID.

## 6. Phạm vi loại trừ

Không quyết định cách mã hóa hoặc khả năng nâng checkpoint từ kết quả flush.

## 7. Tiêu chí nghiệm thu

- [x] Sink thử nghiệm nhận sự kiện theo thứ tự và trả kết quả đúng dòng nguồn dù callback đổi thứ tự.
- [x] Khi hủy, từ chối hoặc đóng sink, các bản ghi đã nhận được xử lý theo hợp đồng và lỗi được trả về.

## 8. Chiến lược kiểm thử

Chạy `go test -race ./internal/relay` với `TestPublishBatchCorrelatesResults`, `TestSinkCancellation` và `TestSinkRejectionAndGracefulClose`. Dùng `make capture-check` để thử trên lô đã commit.

## 9. Rủi ro và khả năng tương thích

Callback có thể chạy ngay khi gửi. Cần chuẩn bị trạng thái nhận kết quả trước khi gọi sink và giữ dữ liệu ổn định tới khi hoàn tất.
