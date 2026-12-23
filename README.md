# ZC-UCP v1.0 — Zero-Copy Universal Chunking Protocol

> **Giao thức truyền tải dữ liệu lớn đa mục đích**: chia nhỏ để thực thi song song và chịu lỗi (*chunking*), nhưng vẫn đảm bảo tính toàn vẹn và nhất quán nguyên tử (*end-to-end atomicity*) ở điểm đích như thể dữ liệu chưa từng bị cắt.

* **Tài liệu thiết kế đầy đủ:** [Tài liệu Thiết kế Chi tiết ZC-UCP v1.0](docs/ta%CC%80i-lie%CC%A3%CC%82u-thie%CC%82%CC%81t-ke%CC%82%CC%81-zc-ucp-v1-0-chi-tie%CC%82%CC%81t.md)
* **Phạm vi áp dụng:** File/Object Transfer · Database ETL/Migration · Log/Event Stream · AI/RAG Ingestion
* **Kiến trúc triển khai:** Single Core Library (**Rust**) + **C-ABI** (`libzcucp`) cho Go, Python, Java, C/C++

---

## 1. Triết lý & Mục tiêu Thiết kế

1. **Mù cấu trúc dữ liệu (Schema-Agnostic):** Tách hoàn toàn *Control Plane* (điều phối phiên, cursor, checksum, retry, commit) khỏi *Data Plane* (`opaque raw bytes`). Cùng một lõi giao thức có thể truyền tải file nhị phân, bảng cơ sở dữ liệu, JSON log, hay văn bản UTF-8 cho pipeline RAG.
2. **Zero-Copy Data Plane:** Không sao chép payload giữa User-space và Kernel-space, không serialize/deserialize payload, dùng Scatter-Gather I/O (`writev`), `sendfile`/`mmap`, `pwrite`/`splice` và **Memory Slicing** (`&payload[..mid]`, `&payload[mid..]`) khi tách đôi chunk lỗi.
3. **Chế độ truyền thích ứng (Adaptive Transfer Mode):**
   * **Fast-path (`SINGLE_SHOT`):** Dữ liệu `< single_shot_threshold` (mặc định `16 MiB`) đi thẳng trong 1 `CHUNK_FRAME` duy nhất (bật cờ `IS_SINGLE_SHOT`), bỏ qua handshake mở phiên và đối soát nhiều bước.
   * **Bulk-path (`CHUNKED_PARALLEL`):** Dữ liệu `>= single_shot_threshold` được chia chunk, mở nhiều luồng song song, bật checkpoint WAL và adaptive split.
4. **Nhất quán đầu-cuối (End-to-End Atomicity):** Không bao giờ ghi trực tiếp chunk dở dang vào dữ liệu đích. Dữ liệu luôn đi vào vùng staging và chỉ hiển thị khi 100% chunk lá vượt qua đối soát hàm băm (`root_hash`) và commit nguyên tử.
5. **Một lõi duy nhất dùng chung đa ngôn ngữ:** Toàn bộ logic lõi viết bằng **Rust** (không GC pause, kiểm soát bộ nhớ chặt chẽ) và xuất qua biên **C-ABI** chỉ truyền con trỏ + độ dài (`UcpByteView`).

---

## 2. Bốn Nguyên tắc Nền tảng của Chunking

| Nguyên tắc | Cơ chế trong ZC-UCP | Rủi ro được loại bỏ |
| :--- | :--- | :--- |
| **1. Giới hạn kích thước (Bounded Size)** | Ràng buộc mỗi chunk bởi `max_chunk_bytes` (mặc định `16–64 MiB`) và `credit_window` do đích cấp. | Tràn RAM (OOM), timeout transaction, phình buffer mạng. |
| **2. Tôn trọng ranh giới (Boundary Respect)** | `SourceAdapter` cắt tại ranh giới hợp lệ (dòng, bản ghi, khóa chính, đoạn văn); dùng `cursor_start`/`cursor_end` thay cho `LIMIT/OFFSET`. | Xé rách bản ghi/UTF-8 tại điểm cắt, lệch dữ liệu hoặc chậm dần theo độ sâu trang. |
| **3. Chồng lấn (Overlap Window)** | Hỗ trợ `overlap_bytes` và cờ `HAS_OVERLAP` để chunk $n+1$ lặp lại phần cuối của chunk $n$. | Mất ngữ cảnh tại biên chunk trong pipeline NLP/RAG hoặc chuỗi thời gian. |
| **4. Định danh & Tái tạo (Idempotency & Checkpointing)** | Mỗi chunk có `chunk_id` duy nhất, ghi idempotent và lưu `committed_cursor` vào WAL (`CheckpointStore`). | Nhân đôi dữ liệu khi retry mạng hoặc phải chạy lại từ đầu khi crash. |

---

## 3. Đặc tả Khung truyền Nhị phân (Wire Format)

Mọi bản tin qua TCP, QUIC hoặc Unix Domain Socket đều dùng chung **1 khung nhị phân Little-Endian** với tiền tố cố định **24 byte** (`core/src/wire.rs`):

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|     Magic (0x5543) 'UC'       |   Version(1)  |  FrameType    |  4B
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                             Flags                             |  4B
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         HeaderLength                          |  4B
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                         PayloadLength                         |  4B
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    PayloadChecksum (64-bit)                   |  8B
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|            Control Header (HeaderLength bytes)                |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|            Opaque Payload (PayloadLength bytes)               |
|            (Zero-Copy Raw Bytes — KHÔNG parse/copy)           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 3.1. Các loại bản tin (`FrameType`)

| Mã Hex | Tên | Hướng truyền | Có Payload? | Mô tả |
| :--- | :--- | :--- | :---: | :--- |
| `0x01` | `MANIFEST_OPEN` | Sender → Sink | Không | Khởi tạo phiên, khóa `snapshot_ref`, thống nhất `max_chunk_bytes`, `min_chunk_bytes`, `hash_algo`. |
| `0x02` | `MANIFEST_ACK` | Sink → Sender | Không | Chấp nhận/từ chối phiên; trả về `resume_cursor` và `initial_credit`. |
| `0x03` | `CHUNK_FRAME` | Sender → Sink | **Có** | Truyền tải dữ liệu kèm `chunk_id`, `parent_chunk_id`, `byte_offset`, `unit_count`, `cursor_start`/`cursor_end`. |
| `0x04` | `CHUNK_ACK` | Sink → Sender | Không | Phản hồi `ACCEPTED` / `DUPLICATE` / `RETRY` / `SPLIT_REQUIRED` / `QUARANTINE` + `credit_window` + `committed_cursor`. |
| `0x05` | `SESSION_COMMIT` | Sender → Sink | Không | Yêu cầu đối soát `total_chunks`, `total_bytes`, `total_units`, `root_hash`, `dlq_count` trước khi swap nguyên tử. |
| `0x06` | `COMMIT_ACK` | Sink → Sender | Không | Xác nhận `COMMITTED` hoặc trả về `RECONCILE_FAILED`. |
| `0x07` | `SESSION_ABORT` | Hai chiều | Không | Hủy bỏ phiên và giải phóng tài nguyên vùng staging. |

### 3.2. Cờ điều khiển (`FrameFlags`)

| Bit | Tên cờ | Ý nghĩa |
| :--- | :--- | :--- |
| `0x01` | `IS_SINGLE_SHOT` | Fast-path: toàn bộ dữ liệu nằm trong 1 `CHUNK_FRAME`, bỏ qua `MANIFEST_OPEN`/`SESSION_COMMIT`. |
| `0x02` | `IS_COMPRESSED` | `Opaque Payload` đã được nén (`zstd`/`lz4`) trước khi tính checksum. |
| `0x04` | `IS_LAST_CHUNK` | Chunk cuối cùng của stream. |
| `0x08` | `HAS_OVERLAP` | Đầu payload chứa `overlap_bytes` trùng với cuối chunk liền trước. |
| `0x10` | `IS_RETRY` | Chunk đang được gửi lại sau lỗi tạm thời. |

---

## 4. Năm Cơ chế Đảm bảo Nhất quán & Máy trạng thái

1. **Snapshot Isolation:** Khóa `snapshot_ref` (`cutoff_time`, `ETag`, `LSN`, `git_sha`) trước khi đọc chunk đầu tiên; hủy phiên nếu nguồn thay đổi giữa chừng.
2. **Idempotent & Khử trùng:** Chunk gửi lại do timeout được đích nhận diện và trả `DUPLICATE` (coi như `ACCEPTED`), không ghi trùng.
3. **Cryptographic Reconciliation:** Đích tự tính lại tổng chunk/byte/unit và `root_hash` trên vùng staging để so khớp với `SESSION_COMMIT`.
4. **Atomic Staging & Swap:** Mọi chunk ghi vào vùng tạm; chỉ `rename` / `CompleteMultipartUpload` / `EXCHANGE PARTITION` khi đối soát khớp 100% và `dlq_count == 0`.
5. **No Silent Drop:** Chunk lỗi nhận `SPLIT_REQUIRED` sẽ được tách đôi bằng zero-copy memory slicing cho tới khi chạm `min_chunk_bytes` hoặc `unit_count == 1`; nếu vẫn lỗi thì đẩy vào `QUARANTINE` (DLQ) và khóa commit.

### Sơ đồ trạng thái (`core/src/state.rs`)

```text
SessionState:
  INIT ──► STREAMING ──► RECONCILING ──► COMMITTED
               │               │
               └───────────────┴──► PAUSED / ABORTED

ChunkState:
  PENDING ──► IN_FLIGHT ──► ACCEPTED / DUPLICATE
                 │
                 ├──► RETRY ──► IN_FLIGHT
                 ├──► SPLIT_REQUIRED ──► (sinh 2 chunk con PENDING)
                 └──► QUARANTINE (ghi DLQ, khóa SESSION_COMMIT)
```

---

## 5. Cấu trúc Workspace & Thành phần Mã nguồn

```text
ZC-UCP-v1/
├── Cargo.toml                  # Rust workspace root (members: core, examples/*)
├── README.md
├── core/                       # Lõi giao thức ZC-UCP (rlib, cdylib, staticlib)
│   ├── Cargo.toml              # Phụ thuộc: xxhash-rust (xxh3), crc32c, thiserror
│   ├── cbindgen.toml           # Cấu hình tự sinh C header (zcucp.h)
│   └── src/
│       ├── lib.rs              # Public Rust API & re-exports
│       ├── wire.rs             # FramePrefix (24B LE), FrameType, FrameFlags + unit tests
│       ├── chunker.rs          # compute_checksum (XXH3-64/CRC32C), split_slice_zero_copy
│       ├── state.rs            # SessionState, ChunkState
│       ├── transport.rs        # CreditWindow (credit-based backpressure)
│       ├── traits.rs           # SourceAdapter, SinkAdapter, CheckpointStore, UcpError
│       └── ffi.rs              # C-ABI: UcpByteView, ucp_sender_open/send_chunk/commit/close
├── bindings/
│   ├── go/                     # Thin Go wrapper (cgo)
│   ├── python/                 # Thin Python wrapper (ctypes UcpByteView / memoryview)
│   └── java/                   # Placeholder cho Java FFM / JNI wrapper
├── conformance/                # Bộ vector nhị phân mẫu & kịch bản giả lập lỗi mạng
├── docs/                       # Tài liệu đặc tả thiết kế giao thức
└── examples/
    ├── file_transfer/          # Ví dụ đóng gói 24B prefix + XXH3-64 cho truyền file
    └── db_batch_migrate/       # Ví dụ SessionState + CreditWindow cho migrate DB
```

### Giao diện Rust Traits (`core/src/traits.rs`) & C-ABI (`core/src/ffi.rs`)

* **`SourceAdapter`**: `snapshot_ref()`, `next_chunk(cursor, max_bytes)`, `split_chunk(payload, cursor_start, cursor_end)`
* **`SinkAdapter`**: `open_staging(session_id, expected_bytes)`, `write_chunk(meta, payload)`, `commit(session_id, expected)`
* **`CheckpointStore`**: `save_cursor(session_id, cursor)`, `load_cursor(session_id)`
* **C-ABI (`libzcucp`)**:
  * `ucp_sender_open(cfg, err_out) -> *mut UcpSession`
  * `ucp_send_chunk(sess, meta, payload: UcpByteView) -> i32`
  * `ucp_session_commit(sess, totals) -> i32`
  * `ucp_session_close(sess)`

---

## 6. Build & Kiểm thử

> **Yêu cầu:** Cài đặt Rust toolchain (`rustup` / `cargo`), và tùy chọn `cbindgen` nếu cần sinh lại header C.

```bash
# Kiểm tra biên dịch toàn bộ workspace (core + examples)
cargo check

# Chạy unit tests (wire roundtrip, zero-copy split)
cargo test

# Build thư viện dùng chung cho C-ABI (libzcucp.dylib / .so / .a)
cargo build --release -p zcucp

# Chạy các ví dụ mẫu
cargo run -p file_transfer
cargo run -p db_batch_migrate
```

---

## 7. Lộ trình Triển khai (MVP Roadmap)

* **Giai đoạn 1 — Wire Format & Single-Lane MVP (Rust):**
  * [x] Khung sườn `wire.rs` (24B prefix Little-Endian, `FrameType`, `FrameFlags`) và `XXH3-64`/`CRC32C`
  * [ ] Hoàn thiện encode/decode Control Header cho 4 frame lõi (`MANIFEST_OPEN`, `CHUNK_FRAME`, `CHUNK_ACK`, `SESSION_COMMIT`)
  * [ ] Truyền 1 file lớn qua TCP với `writev` / `pwrite` và đối soát `root_hash` 100%
* **Giai đoạn 2 — Chịu lỗi & Resume:**
  * [ ] Hiện thực `FileWalStore` cho `CheckpointStore` (`committed_cursor`)
  * [ ] Tích hợp luồng `SPLIT_REQUIRED` (zero-copy slicing), `DUPLICATE`, `QUARANTINE` và `credit_window`
  * [ ] Bộ test giả lập ngắt kết nối giữa chừng trong `conformance/`
* **Giai đoạn 3 — C-ABI & Language Bindings:**
  * [ ] Sinh `zcucp.h` bằng `cbindgen` từ `core/src/ffi.rs`
  * [ ] Hoàn thiện thin wrapper cho Go / Python / Java và chạy chung bộ `conformance/`
