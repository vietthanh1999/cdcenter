# [#25] Điều phối ACK theo chuỗi giao dịch liên tục

## 1. Bối cảnh và vấn đề

Kafka có thể xác nhận giao dịch sau trước giao dịch trước. Nếu lấy LSN của giao dịch vừa xong làm checkpoint, connector sẽ bỏ qua các sự kiện chưa giao khi khởi động lại. [Bộ quản lý checkpoint](0024-lsn-checkpoint-manager.md) không tự phát hiện được khoảng trống này. [Issue #25](https://github.com/vietthanh1999/cdconnector/issues/25) yêu cầu chỉ tăng tiến độ qua chuỗi giao dịch đã được xác nhận trọn vẹn.

## 2. Mục tiêu và giải pháp

Mỗi phiên connector có một bộ điều phối. Người gọi đăng ký giao dịch theo thứ tự commit rồi chuyển từng kết quả giao từ Kafka vào. Mốc an toàn tự tăng đến cuối chuỗi đã hoàn tất và dừng trước giao dịch đầu tiên còn thiếu.

## 3. User Stories

1. Là người vận hành, tôi muốn mốc an toàn dừng trước sự kiện chưa giao để khởi động lại không làm mất dữ liệu.
2. Là người bảo trì, tôi muốn chuyển kết quả đến trễ, trùng hoặc sai thứ tự vào cùng một chỗ mà không phải tự tính khoảng trống.

## 4. Hành vi mong đợi

Từ mốc 102, đăng ký 103 có hai dòng và 104 có một dòng. Khi 104 xong trước, mốc an toàn vẫn là 102. Khi dòng cuối của 103 được xác nhận, mốc tăng thẳng lên 104.

- Kết quả trùng của một dòng không thay thế được dòng khác còn thiếu. Kết quả có LSN không vượt mốc an toàn được xem là trùng đến trễ và bị bỏ qua, vì trạng thái theo dòng đã được giải phóng.
- Kết quả lỗi giữ dòng ở trạng thái chưa giao. Lần gửi lại thành công của đúng dòng đó mới gỡ chặn. Lỗi đến sau một lần thành công không đảo ngược kết quả.
- Giao dịch không có dòng nào cần gửi được xem là hoàn tất khi đăng ký, nhưng vẫn phải chờ các giao dịch đứng trước.
- Đăng ký sai thứ tự, trùng LSN, vượt vị trí đã đọc hoặc thuộc connector khác bị từ chối. Kết quả phía trên mốc an toàn mà giao dịch chưa đăng ký hoặc có chỉ số dòng không hợp lệ trả về lỗi. Các trường hợp này không đổi tiến độ.

## 5. Quyết định thiết kế và kiến trúc

Bộ điều phối nằm trong `internal/relay` vì dùng trực tiếp `TransactionRef` và `DeliveryResult`. Nó là nơi duy nhất cập nhật mốc an toàn của `checkpoint.Manager`, nên gói `checkpoint` không cần biết về việc giao sự kiện. Giao dịch được đối chiếu bằng toàn bộ `TransactionRef`, còn dòng được đối chiếu bằng chỉ số vì mã sự kiện có thể lặp lại. Trạng thái theo dòng được giải phóng khi chuỗi đi qua giao dịch. Các callback đồng thời được tuần tự hóa. Cách làm tuân theo [ADR 0003](../adr/0003-delivery.md).

## 6. Phạm vi loại trừ

Gửi phản hồi cho PostgreSQL thuộc [#26](https://github.com/vietthanh1999/cdconnector/issues/26). Tự động gửi lại thuộc [#27](https://github.com/vietthanh1999/cdconnector/issues/27). Giới hạn số giao dịch đang chờ thuộc nhóm backpressure của v0.5.0. Bộ đọc PostgreSQL vẫn không chuyển giao dịch rỗng cho handler. Không thay đổi CLI hay `SubmitTransaction`.

## 7. Tiêu chí nghiệm thu

- [x] Khi 104 hoàn tất trước 103, mốc an toàn giữ ở 102.
- [x] Khi dòng cuối còn thiếu của 103 được xác nhận, mốc tăng lên 104. Dòng lỗi chặn mốc cho đến khi được giao thành công.
- [x] Kết quả trùng không làm giao dịch hoàn tất sớm và không gây lỗi sau khi giao dịch đã xong.
- [x] Giao dịch rỗng tăng mốc khi đứng đầu chuỗi và chờ khi phía trước còn giao dịch dở dang.
- [x] Đăng ký hoặc kết quả không hợp lệ trả về lỗi và giữ nguyên tiến độ.
- [x] Callback đồng thời cho nhiều giao dịch kết thúc ở đúng LSN cuối và không gây data race.
- [x] Với PostgreSQL và Kafka thật, mốc an toàn đạt đúng LSN kết thúc của từng giao dịch sau khi giao xong, ở cả JSON và Avro.

## 8. Chiến lược kiểm thử

Sáu tiêu chí đầu được kiểm tra qua API công khai trong `internal/relay/coordinator_test.go`, quan sát bằng `ReadProgress`. Trong đó tiêu chí đồng thời chạy với `make race`. Tiêu chí cuối mở rộng `TestOutboxDelivery` và chạy bằng `make e2e-check`. Chạy thêm `make check`, `make docs-check` và `SPEC_BASE=origin/main make spec-check`.

## 9. Rủi ro và khả năng tương thích

Một dòng lỗi vĩnh viễn sẽ chặn mốc an toàn và khiến PostgreSQL giữ WAL. Đây là chủ ý để không mất dữ liệu. Danh sách giao dịch chờ có thể dài thêm cho đến khi có backpressure. Sau khi kết nối lại, tạo bộ quản lý và bộ điều phối mới từ vị trí của slot. Thay đổi chỉ bổ sung API nội bộ nên có thể quay lui bằng cách gỡ mã mới.
