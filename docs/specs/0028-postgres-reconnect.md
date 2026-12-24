# [#28] Tự kết nối lại PostgreSQL

## 1. Bối cảnh và vấn đề

Khi PostgreSQL khởi động lại hoặc mạng gián đoạn, bộ đọc dừng và người gọi phải tự mở lại từng bước. Làm sai thứ tự có thể dùng nhầm phiên checkpoint cũ, tạo lại slot đã mất hoặc bỏ sót sự kiện. [Issue #28](https://github.com/vietthanh1999/cdconnector/issues/28) yêu cầu tự phục hồi an toàn sau khi mất kết nối.

## 2. Mục tiêu và giải pháp

`postgres.RunEventStream` giữ luồng sự kiện chạy qua các lần mất kết nối. Mỗi lần kết nối, hàm kiểm tra lại publication và slot rồi đọc tiếp từ vị trí đã xác nhận. Vấn đề cần người vận hành xử lý làm hàm dừng với lỗi rõ ràng.

## 3. User Stories

1. Là người vận hành, tôi muốn connector tự đọc tiếp sau khi PostgreSQL khởi động lại để không phải can thiệp và không mất sự kiện.
2. Là người vận hành, tôi muốn connector dừng khi slot mất hoặc không hợp lệ để đối soát lịch sử thay vì âm thầm bỏ qua khoảng trống.
3. Là người bảo trì, tôi muốn callback từ phiên cũ không ảnh hưởng phiên mới để checkpoint luôn đúng.

## 4. Hành vi mong đợi

Slot đã xác nhận sự kiện 1, sự kiện 2 đang chờ Kafka thì kết nối bị ngắt. Sự kiện 3 được ghi trong lúc gián đoạn. Sau khi kết nối lại, phiên mới nhận sự kiện 2 rồi 3. Xác nhận muộn cho sự kiện 2 ở phiên cũ không làm phiên mới tiến lên.

- Thời gian chờ giữa các lần kết nối dùng chính sách của [#27](0027-delivery-retry.md). Phiên chạy lâu hơn mức chờ tối đa đưa thời gian chờ về mức ban đầu. Mỗi lần thử lại được báo qua `OnRetry`.
- Mất mạng, máy chủ đang tắt hoặc khởi động, hết kết nối và slot còn bị phiên cũ giữ là lỗi tạm thời.
- Slot thiếu hoặc không hợp lệ, publication thiếu hoặc sai phạm vi, sai mật khẩu, dữ liệu sai và lỗi của handler làm hàm dừng.
- Nếu máy chủ im lặng 60 giây dù đã được yêu cầu trả lời, kết nối được xem là đã mất.
- Nếu slot đã vượt quá tiến độ an toàn của phiên trước, có consumer khác đã dùng slot. Hàm dừng vì có thể đã có khoảng trống.
- Hủy context dừng hàm kể cả khi đang chờ hoặc đang kết nối.

## 5. Quyết định thiết kế và kiến trúc

Người gọi truyền một hàm khởi tạo nhận `checkpoint.Manager` mới của từng phiên và trả về handler. Bộ điều phối vì thế được tạo mới cho từng kết nối, còn callback cũ chỉ giữ tham chiếu tới phiên cũ. Context của handler bị hủy khi phiên kết thúc. Bộ đệm giao dịch thuộc về từng luồng nên phần dang dở tự mất đi khi ngắt.

Khi phục hồi chỉ đọc và kiểm tra. `ValidatePublication` không tạo publication, `ReadSlotPosition` không tạo slot. `postgres.ErrTransient` đánh dấu lỗi kết nối để không nhầm với lỗi của handler. Phần tính thời gian chờ được tách thành `relay.Backoff` để dùng chung. Mỗi lần thiết lập kết nối bị giới hạn 30 giây. Thiết kế tuân theo [ADR 0002](../adr/0002-logical-replication.md) và [ADR 0003](../adr/0003-delivery.md).

## 6. Phạm vi loại trừ

Tắt êm và phản hồi lần cuối thuộc [#30](https://github.com/vietthanh1999/cdconnector/issues/30). Bộ kiểm thử khôi phục toàn tuyến thuộc [#31](https://github.com/vietthanh1999/cdconnector/issues/31). Không tự tạo lại slot, không chuyển sang máy chủ dự phòng, không thêm cấu hình YAML và chưa nối vào CLI.

## 7. Tiêu chí nghiệm thu

- [x] Sau khi bị máy chủ ngắt, luồng đọc tiếp từ vị trí đã xác nhận, nhận lại sự kiện chưa xác nhận và sự kiện ghi trong lúc gián đoạn.
- [x] Xác nhận muộn của phiên cũ không đổi tiến độ của phiên mới.
- [x] Slot bị xóa trong lúc gián đoạn làm hàm dừng với `ErrSlotMissing` và không tạo slot mới. Publication thiếu làm hàm dừng với `ErrPublicationMissing` và không tạo publication mới.
- [x] Slot đang bị consumer khác giữ được thử lại cho đến khi được nhả. Slot bị đẩy vượt tiến độ an toàn làm hàm dừng.
- [x] Sai mật khẩu, lỗi handler và dữ liệu sai không được thử lại.
- [x] Máy chủ không truy cập được gây thử lại với thời gian chờ tăng dần cho đến khi bị hủy. Lỗi không lộ DSN.
- [x] Kết nối im lặng quá hạn được xem là đã mất. Handler chậm không bị tính là im lặng.

## 8. Chiến lược kiểm thử

Năm tiêu chí đầu chạy trên PostgreSQL thật qua `make postgres-check`, dùng `pg_terminate_backend` để ngắt kết nối. Tiêu chí về máy chủ không truy cập được dùng cổng đóng trên máy cục bộ. Tiêu chí cuối dùng máy chủ giả qua `net.Pipe`. Bảng phân loại lỗi được kiểm tra riêng theo SQLSTATE. Đường đi trực tiếp trong `make e2e-check` chuyển sang `RunEventStream`. Chạy thêm `make check`, `make race` và `make docs-check`.

## 9. Rủi ro và khả năng tương thích

Sự kiện đã giao nhưng chưa kịp báo sẽ đến lại sau khi kết nối, đúng với hợp đồng ít nhất một lần. Slot bị consumer khác giữ lâu dài sẽ được thử lại mãi, nên người vận hành cần theo dõi `OnRetry`. Giới hạn 60 giây có thể ngắt nhầm một máy chủ quá tải, khi đó luồng chỉ đọc lại từ vị trí an toàn. Các hàm đọc hiện có giữ nguyên chữ ký.

Khi tắt bình thường, PostgreSQL chờ bên đọc xác nhận hết WAL đã gửi. Thử với `docker compose restart -t 20` cho thấy máy chủ mất hơn 20 giây và bị buộc dừng khi còn sự kiện chưa giao, hoặc khi slot nhàn rỗi mà bảng khác có ghi. Nếu slot đã theo kịp, việc này mất dưới một giây. Sau cả ba lần thử, luồng đều đọc tiếp đúng vị trí. Trường hợp slot nhàn rỗi thuộc [#95](https://github.com/vietthanh1999/cdconnector/issues/95). Tài liệu khuyên dừng connector trước khi bảo trì PostgreSQL.
