# [#1] Khởi tạo mô-đun Go và điểm vào CLI

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #1](https://github.com/vietthanh1999/cdconnector/issues/1) · [PR #56](https://github.com/vietthanh1999/cdconnector/pull/56) · [Hướng dẫn](../architecture.md#project-structure)

## 1. Bối cảnh và vấn đề

Khi điểm vào và xử lý nghiệp vụ nằm chung, việc thử một thay đổi buộc người phát triển phải khởi động toàn bộ ứng dụng.

## 2. Mục tiêu và giải pháp

Tách chương trình cdc khỏi các gói nội bộ để có thể biên dịch và kiểm thử từng phần từ gốc repo.

## 3. User Stories

1. Là người đóng góp, tôi muốn kiểm tra một bản checkout mới bằng bộ công cụ Go để phát hiện lỗi phụ thuộc trước khi chạy dịch vụ.

## 4. Hành vi mong đợi

Lệnh build tạo được chương trình từ cmd/cdc. Mã nội bộ được nhập qua đường dẫn mô-đun hiện hành.

## 5. Quyết định thiết kế và kiến trúc

Điểm vào chịu trách nhiệm về luồng chuẩn và mã thoát. Phân tích lệnh và chạy tác vụ thuộc các gói riêng trong internal.

## 6. Phạm vi loại trừ

Không đóng gói bản phát hành hoặc khởi động hạ tầng trong bước build.

## 7. Tiêu chí nghiệm thu

- [x] Biên dịch được cmd/cdc với phiên bản Go của dự án.
- [x] Bộ kiểm thử mặc định chạy được mà không cần khởi động PostgreSQL hay Kafka.

## 8. Chiến lược kiểm thử

Chạy `go build ./cmd/cdc` và `go test ./...` từ thư mục gốc. Đối chiếu đường dẫn trả về từ `go list -m` với go.mod.

## 9. Rủi ro và khả năng tương thích

Issue gốc dùng tên cdcenter. Sau [PR #81](https://github.com/vietthanh1999/cdconnector/pull/81), đường dẫn hiện hành là `github.com/vietthanh1999/cdconnector`. Dùng tên cũ có thể kéo nhầm phụ thuộc.
