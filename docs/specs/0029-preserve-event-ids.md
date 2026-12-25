# [#29] Giữ nguyên event ID khi gửi lại

## 1. Bối cảnh và vấn đề

Kafka có thể nhận cùng một sự kiện nhiều lần khi gửi lại hoặc khi đọc lại WAL. Consumer chỉ loại được bản trùng nếu event ID không đổi. [Issue #29](https://github.com/vietthanh1999/cdconnector/issues/29) yêu cầu giữ ID gốc của ứng dụng qua mọi lần giao.

## 2. Mục tiêu và giải pháp

Dùng nguyên ID từ cột outbox đã ánh xạ cho cả JSON và Avro. Đường xử lý hiện tại đã làm đúng nên thay đổi này bổ sung kiểm thử để khóa hợp đồng và ghi rõ hợp đồng trong tài liệu.

## 3. User Stories

1. Là người viết consumer, tôi muốn các bản giao lặp có cùng event ID để loại trùng chính xác.
2. Là người phát triển ứng dụng, tôi muốn hai sự kiện của cùng đơn hàng giữ ID riêng để không sự kiện nào bị loại nhầm.

## 4. Hành vi mong đợi

Đơn hàng `001001` có sự kiện `event-0001` phiên bản 1 và `event-0002` phiên bản 2. Lần gửi đầu lỗi tạm thời nên cả hai được gửi lại. Sau đó `event-0002` được giao lại trong một giao dịch khác, có LSN khác và nằm ở dòng đầu. Mọi bản ghi giải mã được vẫn mang đúng ID và phiên bản ban đầu.

ID thiếu hoặc chỉ có khoảng trắng bị từ chối trước khi mã hóa. Hệ thống không tự sinh ID thay thế.

## 5. Quyết định thiết kế và kiến trúc

ID chỉ lấy từ `outbox.Event.ID`. XID, LSN và chỉ số dòng nằm trong `relay.TransactionRef` và `relay.DeliveryResult`, tách khỏi giá trị được mã hóa. Kiểm thử đi từ dòng outbox qua bộ mã hóa thật và `relay.DeliverTransaction`. Không cần đổi mã chạy chính. Thiết kế tuân theo [ADR 0003](../adr/0003-delivery.md).

## 6. Phạm vi loại trừ

Lệnh replay thuộc [#46](https://github.com/vietthanh1999/cdconnector/issues/46) và [#47](https://github.com/vietthanh1999/cdconnector/issues/47). Connector không loại trùng thay consumer và không kiểm tra ID có duy nhất trong bảng outbox hay không.

## 7. Tiêu chí nghiệm thu

- [x] Một dòng outbox được giao lặp giữ nguyên event_id, kể cả khi LSN và vị trí dòng khác nhau.
- [x] Hai sự kiện của cùng aggregate giữ hai ID khác nhau.
- [x] Bản ghi JSON và Avro sau khi giải mã đều giữ ID và phiên bản gốc của ứng dụng.
- [x] ID thiếu hoặc trống bị cả hai bộ mã hóa từ chối và không tạo ra giá trị nào.

## 8. Chiến lược kiểm thử

Kiểm thử dùng sink giả báo lỗi tạm thời ở lần gửi đầu và lưu lại các byte đã mã hóa. JSON được đọc bằng thư viện chuẩn. Avro được đọc bằng goavro, độc lập với bộ mã hóa. Schema Registry là máy chủ HTTP cục bộ. Chạy `make check` và `go test -race` cho gói bị ảnh hưởng.

## 9. Rủi ro và khả năng tương thích

Định dạng bản ghi và API không đổi. Kiểm thử mô phỏng LSN khác nhau, không đọc lại WAL từ PostgreSQL thật. Nếu ứng dụng dùng lại một ID cho hai sự kiện, consumer có thể loại nhầm, nên ứng dụng phải bảo đảm ID là duy nhất.
