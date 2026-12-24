# Làm rõ lỗi và tên gọi của bộ điều phối ACK sau review PR #92

## 1. Bối cảnh và vấn đề

Review [PR #92](https://github.com/vietthanh1999/cdconnector/pull/92) cho thấy người gọi bộ điều phối có thể nhận thông báo lỗi sai ngữ cảnh. Khi đăng ký giao dịch của connector khác, lỗi lại nói giao dịch chưa được đăng ký. Khi số dòng âm, lỗi lại nói dòng nằm ngoài giao dịch đã đăng ký. Tên `CollectDeliveryResult` cũng gần trùng `collectDeliveryResult` trong cùng gói dù quy tắc khác nhau. Test hiện có chưa cho mốc an toàn tăng trong lúc các callback đang chạy và chưa thử đăng ký tiếp sau một lần bị từ chối.

## 2. Mục tiêu và giải pháp

Người gọi phân biệt được từng nguyên nhân từ chối bằng `errors.Is` và đọc tên hàm là hiểu kết quả giao có thể làm tăng mốc an toàn. Tài liệu kiến trúc mô tả đúng việc LSN kết thúc đã được dùng để theo dõi giao hàng.

## 3. User Stories

1. Là người bảo trì, tôi muốn mỗi lỗi của bộ điều phối nêu đúng nguyên nhân để sửa đúng chỗ gọi sai.
2. Là người bảo trì, tôi muốn test bắt được lỗi ở các tình huống đồng thời và sau khi từ chối để việc sửa đổi về sau không làm sai checkpoint.

## 4. Hành vi mong đợi

- Đăng ký hoặc gửi kết quả thuộc connector khác trả về `ErrForeignConnector`.
- Đăng ký với số dòng âm trả về `ErrInvalidRowCount`.
- Giao dịch chưa đăng ký vẫn trả về `ErrUnknownTransaction`. Chỉ số dòng ngoài phạm vi vẫn trả về `ErrInvalidRow`.
- Mọi trường hợp bị từ chối đều giữ nguyên tiến độ như trước. Sau khi 106 bị từ chối vì chưa đọc tới, đăng ký 105 vẫn thành công.
- Khi đăng ký xen kẽ với callback đồng thời và trùng lặp, mốc an toàn vẫn kết thúc ở LSN cuối.

## 5. Quyết định thiết kế và kiến trúc

Đổi `CollectDeliveryResult` của bộ điều phối thành `ApplyDeliveryResult`, vì hàm áp dụng kết quả vào tiến độ thay vì chỉ thu thập. Hai kiểu theo dõi dòng trong `internal/relay` vẫn tách riêng. Lần gửi xem kết quả đầu tiên là cuối cùng, còn bộ điều phối chỉ tính lần thành công đầu tiên. Quy tắc tăng mốc trong [đặc tả #25](0025-transaction-ack.md) không đổi.

## 6. Phạm vi loại trừ

Không gửi phản hồi về PostgreSQL, không thêm cơ chế gửi lại và không đổi `SubmitTransaction`.

## 7. Tiêu chí nghiệm thu

- [x] Connector khác, số dòng âm, giao dịch chưa đăng ký và dòng ngoài phạm vi trả về bốn lỗi khác nhau mà không đổi tiến độ.
- [x] Mã, test và tài liệu dùng thống nhất tên `ApplyDeliveryResult`.
- [x] Tài liệu kiến trúc không còn xem việc theo dõi giao hàng bằng LSN kết thúc là việc tương lai.
- [x] Test phát hiện được lỗi ghi nhận LSN của lần đăng ký bị từ chối và lỗi khi mốc tăng đồng thời với việc đăng ký.

## 8. Chiến lược kiểm thử

Mở rộng `TestCoordinatorRejectsInvalidInput` cho tiêu chí đầu. Tìm tên cũ trong toàn bộ kho mã cho tiêu chí thứ hai và đọc lại các đoạn liên quan cho tiêu chí thứ ba. Với tiêu chí cuối, thêm test đăng ký xen kẽ callback và cố ý làm hỏng mã trên bản sao để xác nhận test thất bại. Chạy `make check`, `make race`, `make docs-check` và `make e2e-check`.

## 9. Rủi ro và khả năng tương thích

Đổi tên hàm và lỗi chỉ ảnh hưởng gói nội bộ. Hiện chỉ có test gọi các API này nên không cần bước chuyển đổi.
