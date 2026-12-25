# Task specifications

The [spec-first workflow](spec-first.md) governs new work. These Vietnamese specifications record intent and verification for individual tasks. Use the [current guides](README.md) for supported behavior.

## Retrospective specifications

The following 25 entries describe the implementation at [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5), after PR #89. They include subsequent fixes to the original work. Checked criteria record evidence from this review. Issues #66 and #67 were still open at the time of review, with code included in PR #86.

### Project setup and configuration

| Issue | Vietnamese specification | Implementation |
| --- | --- | --- |
| [#1](https://github.com/vietthanh1999/cdconnector/issues/1) | [Khởi tạo mô-đun Go và điểm vào CLI](specs/0001-go-module.md) | [PR #56](https://github.com/vietthanh1999/cdconnector/pull/56) |
| [#2](https://github.com/vietthanh1999/cdconnector/issues/2) | [Kiểm tra cấu hình từ dòng lệnh](specs/0002-cobra-cli.md) | [PR #57](https://github.com/vietthanh1999/cdconnector/pull/57) |
| [#3](https://github.com/vietthanh1999/cdconnector/issues/3) | [Đọc cấu hình YAML và biến môi trường](specs/0003-yaml-loader.md) | [PR #58](https://github.com/vietthanh1999/cdconnector/pull/58) |
| [#4](https://github.com/vietthanh1999/cdconnector/issues/4) | [Kiểm tra ràng buộc cấu hình outbox](specs/0004-outbox-validation.md) | [PR #59](https://github.com/vietthanh1999/cdconnector/pull/59) |
| [#5](https://github.com/vietthanh1999/cdconnector/issues/5) | [Ghi nhật ký có cấu trúc và bảo vệ thông tin kết nối](specs/0005-structured-logging.md) | [PR #60](https://github.com/vietthanh1999/cdconnector/pull/60) |
| [#6](https://github.com/vietthanh1999/cdconnector/issues/6) | [Dựng PostgreSQL và Kafka cho thử nghiệm thanh toán](specs/0006-local-outbox-fixture.md) | [PR #61](https://github.com/vietthanh1999/cdconnector/pull/61) |
| [#7](https://github.com/vietthanh1999/cdconnector/issues/7) | [Kiểm tra thay đổi bằng GitHub Actions](specs/0007-ci-lint.md) | [PR #63](https://github.com/vietthanh1999/cdconnector/pull/63) |

### PostgreSQL capture and event mapping

| Issue | Vietnamese specification | Implementation |
| --- | --- | --- |
| [#8](https://github.com/vietthanh1999/cdconnector/issues/8) | [Quản lý hai kết nối PostgreSQL](specs/0008-postgres-sessions.md) | [PR #64](https://github.com/vietthanh1999/cdconnector/pull/64) |
| [#9](https://github.com/vietthanh1999/cdconnector/issues/9) | [Giới hạn publication vào thao tác thêm mới trên một outbox](specs/0009-outbox-publication.md) | [PR #65](https://github.com/vietthanh1999/cdconnector/pull/65) |
| [#10](https://github.com/vietthanh1999/cdconnector/issues/10) | [Cấp phát và mở lại logical replication slot](specs/0010-logical-slot.md) | [PR #69](https://github.com/vietthanh1999/cdconnector/pull/69) |
| [#11](https://github.com/vietthanh1999/cdconnector/issues/11) | [Đọc luồng logical replication và xử lý keepalive](specs/0011-replication-stream.md) | [PR #71](https://github.com/vietthanh1999/cdconnector/pull/71) |
| [#12](https://github.com/vietthanh1999/cdconnector/issues/12) | [Giải mã bản tin pgoutput cho outbox](specs/0012-pgoutput-decoder.md) | [PR #72](https://github.com/vietthanh1999/cdconnector/pull/72) |
| [#13](https://github.com/vietthanh1999/cdconnector/issues/13) | [Ánh xạ cột outbox từ metadata của relation](specs/0013-outbox-column-mapping.md) | [PR #73](https://github.com/vietthanh1999/cdconnector/pull/73) |
| [#14](https://github.com/vietthanh1999/cdconnector/issues/14) | [Giữ các dòng outbox đến khi giao dịch commit](specs/0014-transaction-buffer.md) | [PR #74](https://github.com/vietthanh1999/cdconnector/pull/74) |
| [#15](https://github.com/vietthanh1999/cdconnector/issues/15) | [Chuyển dòng outbox đã commit thành sự kiện ứng dụng](specs/0015-domain-events.md) | [PR #75](https://github.com/vietthanh1999/cdconnector/pull/75) |
| [#16](https://github.com/vietthanh1999/cdconnector/issues/16) | [Kiểm chứng thu nhận outbox trên PostgreSQL thật](specs/0016-postgres-capture.md) | [PR #76](https://github.com/vietthanh1999/cdconnector/pull/76) |

### Kafka routing and delivery

| Issue | Vietnamese specification | Implementation |
| --- | --- | --- |
| [#17](https://github.com/vietthanh1999/cdconnector/issues/17) | [Định nghĩa hợp đồng giao sự kiện cho sink](specs/0017-sink-contract.md) | [PR #78](https://github.com/vietthanh1999/cdconnector/pull/78) |
| [#18](https://github.com/vietthanh1999/cdconnector/issues/18) | [Gửi sự kiện tới Kafka qua franz-go](specs/0018-kafka-producer.md) | [PR #79](https://github.com/vietthanh1999/cdconnector/pull/79) |
| [#19](https://github.com/vietthanh1999/cdconnector/issues/19) | [Định tuyến topic theo loại aggregate](specs/0019-aggregate-routing.md) | [PR #80](https://github.com/vietthanh1999/cdconnector/pull/80) |
| [#20](https://github.com/vietthanh1999/cdconnector/issues/20) | [Dùng định danh aggregate làm khóa Kafka](specs/0020-aggregate-key.md) | [PR #82](https://github.com/vietthanh1999/cdconnector/pull/82) |
| [#21](https://github.com/vietthanh1999/cdconnector/issues/21) | [Mã hóa JSON mặc định và chuyển headers riêng](specs/0021-json-encoder.md) | [PR #83](https://github.com/vietthanh1999/cdconnector/pull/83) |
| [#22](https://github.com/vietthanh1999/cdconnector/issues/22) | [Đối chiếu phản hồi Kafka với từng lần giao dịch](specs/0022-transaction-delivery.md) | [PR #85](https://github.com/vietthanh1999/cdconnector/pull/85) |
| [#23](https://github.com/vietthanh1999/cdconnector/issues/23) | [Kiểm chứng đường đi từ outbox đến Kafka cho JSON và Avro](specs/0023-outbox-kafka-e2e.md) | [PR #86](https://github.com/vietthanh1999/cdconnector/pull/86) |

### Schema Registry and Avro

| Issue | Vietnamese specification | Implementation |
| --- | --- | --- |
| [#66](https://github.com/vietthanh1999/cdconnector/issues/66) | [Tra cứu và lưu tạm writer từ Schema Registry](specs/0066-schema-registry.md) | [PR #86](https://github.com/vietthanh1999/cdconnector/pull/86) |
| [#67](https://github.com/vietthanh1999/cdconnector/issues/67) | [Mã hóa sự kiện Avro theo writer đã đăng ký](specs/0067-avro-encoding.md) | [PR #86](https://github.com/vietthanh1999/cdconnector/pull/86) |

## Spec-first work

- [#95 · Đẩy slot nhàn rỗi khi outbox không có sự kiện](specs/0095-idle-slot-advance.md)
- [#52 · Đóng gói CDConnector thành Docker image](specs/0052-docker-image.md)
- [#28 · Tự kết nối lại PostgreSQL](specs/0028-postgres-reconnect.md)
- [#27 · Gửi lại sự kiện với thời gian chờ tăng dần](specs/0027-delivery-retry.md)
- [#26 · Gửi tiến độ an toàn về PostgreSQL](specs/0026-replication-feedback.md)
- [Làm rõ lỗi và tên gọi của bộ điều phối ACK sau review PR #92](specs/ack-coordinator-review.md)
- [#25 · Điều phối ACK theo chuỗi giao dịch liên tục](specs/0025-transaction-ack.md)
- [Khắc phục tám vấn đề trong cấu hình, luồng sự kiện và lint](specs/review-findings.md)
- [#24 · Quản lý checkpoint LSN riêng cho từng connector](specs/0024-lsn-checkpoint-manager.md)
- [Kiểm soát chất lượng mã và quy trình viết đặc tả](specs/project-guardrails.md)
- [Chuẩn hóa đặc tả tiếng Việt và tích hợp ba skill của Matt Pocock](specs/spec-first-workflow.md)
- [Bổ sung đặc tả hồi cứu cho các chức năng đã triển khai](specs/backfill-feature-specs.md)
- [Bổ sung tiêu chí còn thiếu trong các đặc tả hồi cứu](specs/complete-feature-specs.md)
