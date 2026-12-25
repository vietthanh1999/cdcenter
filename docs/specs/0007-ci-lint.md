# [#7] Kiểm tra thay đổi bằng GitHub Actions

> Đặc tả hồi cứu tại [ab78dc3](https://github.com/vietthanh1999/cdconnector/commit/ab78dc369a3e4fc2b1c911f7895c54d36880a7f5) · [Issue #7](https://github.com/vietthanh1999/cdconnector/issues/7) · [PR #63](https://github.com/vietthanh1999/cdconnector/pull/63) · [Hướng dẫn](../development.md#continuous-integration)

## 1. Bối cảnh và vấn đề

Sai khác công cụ giữa máy cá nhân và runner khiến lỗi định dạng hoặc lỗi kiểm thử chỉ lộ ra sau khi tích hợp.

## 2. Mục tiêu và giải pháp

Chạy kiểm tra tự động khi push và mở PR, đồng thời cung cấp các lệnh chạy lại tại máy cá nhân.

## 3. User Stories

1. Là người review, tôi muốn nhận biết bước thất bại để tái hiện đúng lỗi trước khi merge.

## 4. Hành vi mong đợi

CI kiểm tra định dạng, phụ thuộc, vet, lint, kiểm thử và build. Lỗi của một bước làm job tương ứng thất bại.

## 5. Quyết định thiết kế và kiến trúc

Ghim phiên bản Go và Staticcheck. Makefile cung cấp lệnh cho runner và máy phát triển. Tách job PostgreSQL, Kafka và tài liệu để dễ truy vết.

## 6. Phạm vi loại trừ

Không tự động phát hành hoặc triển khai khi kiểm tra thành công.

## 7. Tiêu chí nghiệm thu

- [x] Chuỗi kiểm tra Go chạy thành công trên runner và có lệnh cục bộ tương ứng.
- [x] Bước kiểm tra định dạng và kiểm thử trả mã lỗi khi phát hiện vi phạm.
- [x] Phiên bản Go và Staticcheck được ghim. Mỗi bước CI của job Go có lệnh cục bộ tương ứng trong tài liệu.

## 8. Chiến lược kiểm thử

Chạy `make check` và `make docs-check`. Đối chiếu `TestDocumentedCI` với workflow. Trong bản sao tạm, thêm lỗi định dạng rồi thử một test thất bại để kiểm tra mã thoát.

`TestDocumentedCI` báo lỗi khi workflow, Makefile và hướng dẫn lệch nhau.

## 9. Rủi ro và khả năng tương thích

Phạm vi CI đã mở rộng sau PR ban đầu. Khi nâng phiên bản công cụ phải cập nhật hướng dẫn và lệnh chạy cùng lúc.
