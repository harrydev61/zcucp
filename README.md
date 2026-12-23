# ZC-UCP v1.0 (Zero-Copy Universal Chunking Protocol)

**ZC-UCP** là thư viện lõi (Rust + C-ABI) hiện thực hóa giao thức truyền tải dữ liệu lớn đa mục đích. Dự án giải quyết bài toán chia nhỏ dữ liệu để truyền song song và chịu lỗi (*chunking*), nhưng vẫn đảm bảo tính toàn vẹn và nhất quán nguyên tử (*end-to-end atomicity*) ở điểm đích như thể dữ liệu chưa từng bị cắt.

Phù hợp cho: truyền file/object lớn, migrate/ETL database, luồng log/event, và nạp dữ liệu AI/RAG.

> Xem đặc tả kỹ thuật đầy đủ tại: [Tài liệu Thiết kế Chi tiết ZC-UCP v1.0](docs/ta%CC%80i-lie%CC%A3%CC%82u-thie%CC%82%CC%81t-ke%CC%82%CC%81-zc-ucp-v1-0-chi-tie%CC%82%CC%81t.md)

---

## Cách hoạt động

1. **Tách Control Plane và Data Plane (Schema-Agnostic):**
   Giao thức không quan tâm cấu trúc bên trong dữ liệu (`opaque raw bytes`). Mọi thông tin điều phối (phiên, cursor, checksum, retry, commit) nằm ở phần header nhị phân 24-byte, còn phần payload được truyền thẳng không copy (*zero-copy*).
2. **Chọn luồng truyền thích ứng:**
   * **Fast-path (`SINGLE_SHOT`):** Dữ liệu nhỏ hơn ngưỡng (`single_shot_threshold`, mặc định `16 MiB`) đi thẳng trong 1 frame duy nhất, bỏ qua bước bắt tay mở phiên.
   * **Bulk-path (`CHUNKED_PARALLEL`):** Dữ liệu lớn được cắt thành nhiều chunk theo ranh giới hợp lệ (dòng, bản ghi, byte offset) thông qua `SourceAdapter`, gửi song song có kiểm soát luồng (`CreditWindow`).
3. **Chịu lỗi không mất dữ liệu & không trùng lặp:**
   * Nếu chunk gặp lỗi tạm thời → `RETRY` (ghi idempotent nên đích tự khử trùng bằng `DUPLICATE`).
   * Nếu chunk quá lớn hoặc lỗi xử lý → `SPLIT_REQUIRED`: tách đôi bằng *zero-copy memory slicing* (không cấp phát hay copy lại byte), chạm ngưỡng tối thiểu mà vẫn lỗi sẽ đẩy vào `QUARANTINE` (DLQ).
   * Lưu `committed_cursor` qua `CheckpointStore` để có thể resume khi gián đoạn.
4. **Cam kết nguyên tử ở đích (Atomic Staging & Commit):**
   Mọi chunk được `SinkAdapter` ghi vào vùng staging tạm. Khi kết thúc phiên, đích tự tính lại số lượng và `root_hash` để đối soát với `SESSION_COMMIT`; chỉ khi khớp 100% và không có chunk lỗi mới hoán đổi nguyên tử sang dữ liệu chính.
5. **Một lõi Rust, dùng chung đa ngôn ngữ:**
   Toàn bộ logic nằm trong crate `zcucp` (`core/`) và xuất qua biên C-ABI (`libzcucp`) chỉ truyền con trỏ + độ dài (`UcpByteView`) cho Go, Python, Java.

---

## Cách sử dụng

### Yêu cầu
* [Rust toolchain](https://rustup.rs/) (`cargo`, `rustc`)

### 1. Build & chạy kiểm thử

```bash
# Kiểm tra biên dịch toàn bộ workspace
cargo check

# Chạy unit tests
cargo test

# Build thư viện C-ABI (libzcucp.dylib / .so / .a)
cargo build --release -p zcucp
```

### 2. Chạy các ví dụ có sẵn

```bash
# Ví dụ đóng gói frame truyền file với XXH3-64 checksum
cargo run -p file_transfer

# Ví dụ quản lý trạng thái phiên và credit window cho migrate DB
cargo run -p db_batch_migrate
```

### 3. Tích hợp vào dự án của bạn

* **Rust:** Implement 3 trait trong [core/src/traits.rs](core/src/traits.rs) cho nguồn và đích dữ liệu của bạn:
  * `SourceAdapter` — khóa snapshot, đọc chunk theo cursor và tách đôi chunk khi cần.
  * `SinkAdapter` — mở staging, ghi chunk idempotent và commit nguyên tử.
  * `CheckpointStore` — lưu/đọc cursor để phục hồi phiên.
* **Go / Python / Java / C:** Liên kết với thư viện động `libzcucp` (từ `core/src/ffi.rs`) và gọi qua các hàm `ucp_sender_open`, `ucp_send_chunk`, `ucp_session_commit`, `ucp_session_close` (xem khung binding mẫu trong `bindings/`).
