# [#9] Giới hạn publication vào thao tác thêm mới trên một outbox

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #9](https://github.com/vietthanh1999/cdconnector/issues/9) · [PR #65](https://github.com/vietthanh1999/cdconnector/pull/65) · [Hướng dẫn](../architecture.md#outbox-publication)

## 1. Bối cảnh và vấn đề

Một publication quá rộng có thể phát cả thay đổi nghiệp vụ hoặc thao tác dọn dẹp mà connector không được phép chuyển tiếp.

## 2. Mục tiêu và giải pháp

Thiết lập hoặc tái sử dụng publication chỉ công bố INSERT trên đúng bảng đã cấu hình.

## 3. User Stories

1. Là quản trị viên cơ sở dữ liệu, tôi muốn phát hiện cấu hình không tương thích mà vẫn giữ nguyên tài nguyên đang có.

## 4. Hành vi mong đợi

Nếu chưa có, tạo publication trong giao dịch và kiểm tra catalog trước khi commit. Nếu đã phù hợp, giữ nguyên chủ sở hữu và định danh. Nếu sai phạm vi, dừng khởi tạo.

## 5. Quyết định thiết kế và kiến trúc

Kiểm tra cả danh sách bảng, phép ghi, bộ lọc dòng và danh sách cột. Loại bảng cha phân vùng vì phạm vi có thể mở rộng theo phân vùng mới.

## 6. Phạm vi loại trừ

Không tự sửa hoặc xóa publication. Không cấp quyền thay cho quản trị viên.

## 7. Tiêu chí nghiệm thu

- [x] Gọi khởi tạo hai lần vẫn sử dụng cùng publication phù hợp.
- [x] Thêm bảng, lọc dòng, giới hạn cột, bật UPDATE hoặc thiếu quyền khi tạo đều gây lỗi an toàn.

## 8. Chiến lược kiểm thử

Chạy `make postgres-check` với `TestPublicationCreateAndReuse`, `TestPublicationRejectsIncompatibleScope`, `TestPublicationCreateErrors` và `TestPublicationRollsBackImplicitPartitions`.

## 9. Rủi ro và khả năng tương thích

Kiểm tra catalog dùng metadata từ PostgreSQL 15 trở lên. Nếu vai trò thiếu quyền tạo, chủ sở hữu có thể chuẩn bị trước publication phù hợp.
