# [#35] Cấu hình gom lô và nén cho Kafka

## 1. Bối cảnh và vấn đề

Producer từ [#18](0018-kafka-producer.md) đã nhận `batch_size`, `linger` và `compression`. Chưa có kiểm thử nào chứng minh consumer đọc đúng các lô nén trên Kafka thật. Tài liệu cũng chưa nói rõ trường nào bắt buộc, đơn vị và giá trị khi bỏ trống. [Issue #35](https://github.com/vietthanh1999/cdconnector/issues/35) yêu cầu hoàn thiện phần này.

## 2. Mục tiêu và giải pháp

Người vận hành điều chỉnh độ trễ và thông lượng bằng ba trường YAML hiện có. Giữ nguyên tên trường và giá trị mặc định, bổ sung kiểm thử cho giới hạn, từng kiểu nén và cách chia lô, rồi làm rõ tài liệu.

## 3. User Stories

1. Là người vận hành, tôi muốn biết đơn vị và mặc định của từng trường để chọn cấu hình phù hợp.
2. Là người vận hành, tôi muốn giá trị sai bị từ chối trước khi kết nối Kafka để phát hiện lỗi sớm.
3. Là người viết consumer, tôi muốn đọc đủ và đúng thứ tự các sự kiện trong lô nén.

## 4. Hành vi mong đợi

Cấu hình mẫu dùng lô tối đa 131072 byte (128 KiB), chờ gom `10ms` và nén `zstd`.

- `batch_size` là bắt buộc, từ 512 đến 104857600 byte, tính trước khi nén cho mỗi partition.
- `linger` từ 0 đến `1m`. Bỏ trống nghĩa là không chờ thêm.
- `compression` nhận `none`, `gzip`, `snappy`, `lz4` hoặc `zstd`. Bỏ trống nghĩa là không nén.
- Giá trị ngoài các giới hạn trên gây lỗi có tên trường khi kiểm tra ngoại tuyến và khi mở producer, trước mọi kết nối mạng.

## 5. Quyết định thiết kế và kiến trúc

Giữ cách ánh xạ sang `ProducerBatchMaxBytes`, `ProducerLinger` và `ProducerBatchCompression` của franz-go. Kiểm tra cấu hình và producer tiếp tục dùng chung `ValidateProducer`. Producer giữ `acks=all` và ghi idempotent mặc định, nên việc gom lô không đổi thứ tự trong partition. Thiết kế tuân theo [ADR 0003](../adr/0003-delivery.md).

## 6. Phạm vi loại trừ

Không thêm trường YAML, mức nén, giới hạn bộ đệm hay cấu hình riêng theo topic. Không đổi giá trị mặc định và không đo hiệu năng.

## 7. Tiêu chí nghiệm thu

- [ ] README có ví dụ cấu hình 128 KiB, 10 ms và Zstd.
- [x] Giá trị sai bị từ chối trước khi kết nối. Giá trị ở hai đầu giới hạn được chấp nhận.
- [x] Consumer độc lập đọc đủ, đúng thứ tự và đúng kiểu nén với mọi giá trị `compression`, kể cả khi bỏ trống.
- [x] Nhiều sự kiện được gom chung và không lô nào vượt `batch_size` trước khi nén.
- [x] Tài liệu cấu hình nêu đơn vị, giới hạn và mặc định.

## 8. Chiến lược kiểm thử

Kiểm thử đơn vị mở producer với giá trị sai và tạo client ở các giá trị biên. `make kafka-check` gửi nhiều sự kiện cho từng kiểu nén, rồi consumer đọc lại và kiểm tra thông tin lô nhận từ broker. Chạy thêm `make check`.

## 9. Rủi ro và khả năng tương thích

Tệp cấu hình hiện có vẫn chạy như cũ. Lô lớn hơn giới hạn của broker hoặc topic vẫn có thể bị Kafka từ chối, và kiểm tra ngoại tuyến không biết các giới hạn đó. `linger` cao làm tăng độ trễ và hạn giao của producer.
