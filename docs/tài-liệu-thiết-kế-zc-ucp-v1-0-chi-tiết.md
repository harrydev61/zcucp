# Tài liệu Thiết kế Chi tiết — Giao thức ZC-UCP v1.0

**(Zero-Copy Universal Chunking Protocol)**

| Thuộc tính | Giá trị |
| :--- | :--- |
| **Phiên bản** | `1.0` (Draft Specification) |
| **Ngày ban hành** | 19/12/2026 |
| **Phạm vi áp dụng** | File/Object Transfer, Database ETL/Migration, Log/Event Stream, AI/RAG Ingestion |
| **Triết lý cốt lõi** | Schema-agnostic · Zero-Copy Data Plane · End-to-End Atomicity |
| **Kiến trúc triển khai** | Single Core Library (**Rust**) + **C-ABI** (`libzcucp.so` / `.dll` / `.a` + `zcucp.h`) |
| **Ngôn ngữ tiêu thụ** | Rust, Go (`cgo`), Python (`PyO3`/`ctypes`), Java (`FFM`/`JNI`), C/C++ |

---

## 1. Tổng quan & Mục tiêu Thiết kế

**ZC-UCP** là một giao thức truyền tải dữ liệu lớn dùng chung, giải quyết bài toán cốt lõi của kỹ thuật dữ liệu: **chia nhỏ để thực thi song song và chịu lỗi (chunking), nhưng giữ nguyên tính toàn vẹn và nhất quán tuyệt đối ở điểm đích như thể dữ liệu chưa từng bị cắt**.

### 1.1. Mục tiêu thiết kế

1. **Mù cấu trúc dữ liệu (Schema-Agnostic):** Tách hoàn toàn *Control Plane* (điều phối, cursor, checksum, retry, commit) khỏi *Data Plane* (`opaque raw bytes`). Cùng một lõi giao thức có thể dùng cho file nhị phân, bảng cơ sở dữ liệu, JSON log, hay văn bản UTF-8 cho RAG.
2. **Hiệu năng cao (Zero-Copy Data Plane):** Loại bỏ việc sao chép payload giữa các vùng nhớ User-space và Kernel-space, không serialize/deserialize payload, và dùng kỹ thuật memory slicing khi tách đôi chunk lỗi.
3. **Chế độ truyền thích ứng (Adaptive Transfer Mode):**
   * **Fast-path (`SINGLE_SHOT`):** Dữ liệu `< single_shot_threshold` (mặc định `16 MiB`) đi thẳng trong 1 frame duy nhất, bỏ qua handshake mở phiên và overhead đối soát nhiều bước.
   * **Bulk-path (`CHUNKED_PARALLEL`):** Dữ liệu `>= single_shot_threshold` được chia chunk, mở nhiều luồng song song, bật checkpoint và adaptive split.
4. **Nhất quán đầu-cuối (End-to-End Atomicity):** Không bao giờ ghi trực tiếp chunk dở dang vào dữ liệu chính ở đích. Mọi phiên chỉ hiển thị kết quả khi 100% chunk lá đã vượt qua đối soát hàm băm và commit nguyên tử.
5. **Một lõi duy nhất dùng chung đa ngôn ngữ:** Hiện thực hóa toàn bộ logic bằng **Rust** (không GC, kiểm soát vùng nhớ chặt chẽ) và xuất qua biên **C-ABI** để mọi ngôn ngữ khác chỉ cần viết wrapper mỏng (50–100 dòng).

---

## 2. Bốn Nguyên tắc Logic Nền tảng của Chunking

| Nguyên tắc | Cơ chế thực thi trong ZC-UCP | Rủi ro được loại bỏ |
| :--- | :--- | :--- |
| **1. Giới hạn kích thước (Bounded Size)** | Ràng buộc mỗi chunk bởi `max_chunk_bytes` (mặc định `16–64 MiB`) và `credit_window` do đích cấp. | Tràn RAM (OOM), timeout transaction, phình buffer mạng hoặc quá tải metadata. |
| **2. Tôn trọng ranh giới (Boundary Respect)** | Tầng `SourceAdapter` chịu trách nhiệm cắt tại ranh giới hợp lệ (dòng, bản ghi, khóa chính, đoạn văn); dùng `cursor_start`/`cursor_end` thay cho `LIMIT/OFFSET`. | Xé rách bản ghi/UTF-8 tại điểm cắt, lệch dữ liệu hoặc chậm dần theo độ sâu trang. |
| **3. Chồng lấn (Overlap Window)** | Hỗ trợ trường `overlap_bytes` và cờ `HAS_OVERLAP` cho phép chunk $n+1$ lặp lại một phần cuối của chunk $n$. | Mất ngữ cảnh tại biên chunk trong các pipeline NLP/RAG hoặc chuỗi thời gian. |
| **4. Định danh & Tái tạo (Idempotency & Checkpointing)** | Mỗi chunk có `chunk_id` duy nhất, hỗ trợ ghi lặp an toàn và lưu `committed_cursor` bền vững vào WAL. | Nhân đôi dữ liệu khi retry mạng, hoặc phải chạy lại từ đầu khi worker crash. |

---

## 3. Đặc tả Khung truyền Nhị phân (Wire Format)

ZC-UCP loại bỏ hoàn toàn các định dạng văn bản (JSON/Base64) trên đường truyền dữ liệu. Mọi bản tin đi qua TCP, QUIC hoặc Unix Domain Socket đều dùng chung **1 khung nhị phân duy nhất** với thứ tự byte **Little-Endian** (khớp trực tiếp với CPU x86_64/ARM64 hiện đại).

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
|                                                               |
|            Control Header (HeaderLength bytes)                |
|            (Fixed Struct hoặc FlatBuffers)                    |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                                                               |
|            Opaque Payload (PayloadLength bytes)               |
|            (Zero-Copy Raw Bytes — KHÔNG parse/copy)           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 3.1. Chi tiết 24-Byte Fixed Prefix

* **`Magic` (2 bytes):** Luôn là `0x5543` (`'U'`, `'C'`). Dùng để phát hiện nhanh frame sai lệch/lỗi đồng bộ stream.
* **`Version` (1 byte):** Phiên bản giao thức (`0x01`).
* **`FrameType` (1 byte):** Định danh loại bản tin (xem Bảng 3.2).
* **`Flags` (4 bytes):** Bitmask cấu hình cấp frame (xem Bảng 3.3).
* **`HeaderLength` (4 bytes):** Độ dài phần `Control Header` tính bằng byte.
* **`PayloadLength` (4 bytes):** Độ dài phần `Opaque Payload` tính bằng byte (`0` với các bản tin điều khiển như `MANIFEST_OPEN`, `CHUNK_ACK`).
* **`PayloadChecksum` (8 bytes):** Giá trị băm 64-bit (mặc định `XXH3-64` hoặc `CRC32C` mở rộng) tính trên đúng `PayloadLength` byte của `Opaque Payload`.

> **Lưu ý kiến trúc:** Nhờ tiền tố cố định 24 byte, mọi proxy, router hoặc queue trung gian chỉ cần đọc `HeaderLength` và `PayloadLength` là có thể gọi `splice()` / `sendfile()` đẩy thẳng frame đi tiếp mà **không cần cấp phát bộ nhớ** hay parse payload.

### 3.2. Mã loại bản tin (`FrameType`)

| Mã Hex | Tên | Hướng truyền | Có Payload? | Mô tả |
| :--- | :--- | :--- | :--- | :--- |
| `0x01` | `MANIFEST_OPEN` | Sender → Sink | Không | Khởi tạo phiên, khóa biên tĩnh (`snapshot_ref`), thống nhất cấu hình đối soát. |
| `0x02` | `MANIFEST_ACK` | Sink → Sender | Không | Chấp nhận/từ chối phiên; trả về `resume_cursor` nếu tiếp tục phiên cũ và `initial_credit`. |
| `0x03` | `CHUNK_FRAME` | Sender → Sink | Có | Truyền tải dữ liệu kèm metadata định vị và checksum. |
| `0x04` | `CHUNK_ACK` | Sink → Sender | Không | Phản hồi trạng thái chunk (`ACCEPTED`, `DUPLICATE`, `RETRY`, `SPLIT_REQUIRED`, `QUARANTINE`) + `credit_window`. |
| `0x05` | `SESSION_COMMIT` | Sender → Sink | Không | Yêu cầu đích đối soát tổng số lượng và `root_hash` trước khi swap nguyên tử. |
| `0x06` | `COMMIT_ACK` | Sink → Sender | Không | Xác nhận `COMMITTED` hoặc trả về danh sách chunk/cursor bị lệch (`RECONCILE_FAILED`). |
| `0x07` | `SESSION_ABORT` | Hai chiều | Không | Hủy bỏ phiên và yêu cầu giải phóng tài nguyên vùng staging. |

### 3.3. Cờ điều khiển (`Flags` Bitmask)

| Bit | Tên cờ | Ý nghĩa |
| :--- | :--- | :--- |
| `Bit 0` (`0x01`) | `IS_SINGLE_SHOT` | Chế độ fast-path: toàn bộ dữ liệu nằm gọn trong 1 `CHUNK_FRAME`, bỏ qua `MANIFEST_OPEN`/`SESSION_COMMIT`. |
| `Bit 1` (`0x02`) | `IS_COMPRESSED` | Đánh dấu `Opaque Payload` đã được nén (`zstd`/`lz4`) ở tầng Adapter trước khi tính checksum. |
| `Bit 2` (`0x04`) | `IS_LAST_CHUNK` | Đánh dấu đây là chunk cuối cùng của stream. |
| `Bit 3` (`0x08`) | `HAS_OVERLAP` | Đầu payload chứa `overlap_bytes` trùng với cuối chunk liền trước. |
| `Bit 4` (`0x10`) | `IS_RETRY` | Chunk đang được gửi lại sau một lỗi tạm thời. |

---

## 4. Đặc tả Control Header

Control Header sử dụng định dạng đọc trực tiếp không deserialization (**Fixed Struct** hoặc **FlatBuffers**).

### 4.1. `MANIFEST_OPEN`

| Trường | Kiểu | Mô tả |
| :--- | :--- | :--- |
| `session_id` | `[u8; 16]` | Định danh phiên duy nhất (khuyến nghị UUIDv7 có thứ tự thời gian). |
| `snapshot_ref` | `bytes` | Mốc bất biến của nguồn (`cutoff_time`, `ETag`, `LSN`, hoặc `git_sha`). |
| `ordering_mode` | `u8` | `0=SEQUENTIAL`, `1=KEY_RANGE`, `2=UNORDERED`. |
| `commit_mode` | `u8` | `0=ATOMIC_STAGING`, `1=APPEND_IDEMPOTENT`. |
| `hash_algo` | `u8` | `0=XXH3_64` (mặc định), `1=CRC32C`, `2=SHA256`. |
| `max_chunk_bytes` | `u32` | Ngưỡng kích thước tối đa cho 1 chunk (vd: `16_777_216` = 16 MiB). |
| `min_chunk_bytes` | `u32` | Ngưỡng nhỏ nhất khi chia đôi chunk lỗi (chạm ngưỡng này sẽ chuyển `QUARANTINE`). |
| `expected_bytes` | `i64` | Tổng số byte dự kiến (`-1` nếu là streaming chưa rõ tổng kích thước). |
| `expected_units` | `i64` | Tổng số đơn vị logic/bản ghi (`-1` nếu không xác định). |

### 4.2. `CHUNK_FRAME`

| Trường | Kiểu | Mô tả |
| :--- | :--- | :--- |
| `session_id` | `[u8; 16]` | ID phiên làm việc. |
| `chunk_id` | `u64` | ID chunk duy nhất trong phiên (tăng đơn điệu hoặc hash định danh). |
| `parent_chunk_id` | `u64` | `0` nếu là chunk gốc; khác `0` nếu sinh ra từ **Adaptive Split**. |
| `attempt` | `u16` | Số lần gửi thử (bắt đầu từ `1`). |
| `byte_offset` | `i64` | Vị trí byte trên đích (`-1` nếu không dùng file offset). |
| `unit_count` | `u32` | Số đơn vị logic (dòng/bản ghi) nằm trong chunk. |
| `overlap_bytes` | `u32` | Số byte chồng lấn ở đầu payload (mặc định `0`). |
| `cursor_start` | `bytes` | Token opaque đánh dấu đầu dải dữ liệu. |
| `cursor_end` | `bytes` | Token opaque đánh dấu cuối dải dữ liệu (dùng cho checkpoint). |

### 4.3. `CHUNK_ACK`

| Trường | Kiểu | Mô tả |
| :--- | :--- | :--- |
| `session_id` | `[u8; 16]` | ID phiên làm việc. |
| `chunk_id` | `u64` | ID chunk được phản hồi. |
| `status` | `u8` | `0=ACCEPTED`, `1=DUPLICATE`, `2=RETRY`, `3=SPLIT_REQUIRED`, `4=QUARANTINE`. |
| `reason_code` | `u16` | Mã nguyên nhân chi tiết (vd: `checksum_mismatch`, `timeout`, `oom`, `poison_record`). |
| `credit_window` | `u32` | Số chunk tối đa sender được phép gửi thêm trong luồng (Flow Control / Backpressure). |
| `committed_cursor` | `bytes` | Mốc cursor an toàn mới nhất đã ghi bền vững (`fsync`/committed). |

### 4.4. `SESSION_COMMIT`

| Trường | Kiểu | Mô tả |
| :--- | :--- | :--- |
| `session_id` | `[u8; 16]` | ID phiên làm việc. |
| `total_chunks` | `u64` | Tổng số chunk lá (leaf chunks) đã nhận `ACCEPTED` / `DUPLICATE`. |
| `total_bytes` | `u64` | Tổng số byte payload thực tế đã gửi. |
| `total_units` | `u64` | Tổng số đơn vị logic thực tế đã gửi. |
| `root_hash` | `[u8; 32]` | Hàm băm tổng hợp (Merkle Root hoặc XOR của toàn bộ checksum chunk lá). |
| `dlq_count` | `u32` | Số chunk bị `QUARANTINE` (bắt buộc `== 0` nếu bật strict commit). |

---

## 5. Năm Cơ chế Đảm bảo Nhất quán Đầu-Cuối

1. **Chốt biên tĩnh (Snapshot Isolation):** Nguồn bắt buộc khóa `snapshot_ref` trước khi gửi chunk đầu tiên. Nếu nguồn thay đổi phiên bản giữa chừng (khác `ETag` hoặc vượt `cutoff_time`), phiên bị hủy để tránh trộn lẫn dữ liệu cũ–mới (phantom read / drift).
2. **Ghi Idempotent & Khử trùng:** Nếu sender retry một chunk do timeout mạng mà receiver đã ghi thành công chunk đó trước đó, receiver trả ngay `DUPLICATE` (sender coi tương đương `ACCEPTED`) và không chèn lặp.
3. **Đối soát bằng hàm băm (Cryptographic Reconciliation):** Đích tự tính lại `total_chunks`, `total_bytes`, `total_units` và `root_hash` từ dữ liệu thực tế ở vùng staging để so khớp với `SESSION_COMMIT`. Chỉ cần lệch 1 bit, commit bị từ chối và trả `RECONCILE_FAILED` kèm dải `cursor` bị lệch.
4. **Cam kết nguyên tử (Atomic Staging & Swap):** Mọi chunk ghi vào vùng tạm (temp file, staging table, hoặc index alias tạm). Chỉ khi đối soát khớp 100% và `dlq_count == 0`, đích mới thực hiện thao tác nguyên tử (`rename`, `CompleteMultipartUpload`, hoặc `EXCHANGE PARTITION`).
5. **Không bỏ sót im lặng (No Silent Drop):** Mọi chunk lỗi không được phép bỏ qua. Khi nhận `SPLIT_REQUIRED`, sender tách đôi chunk cho tới khi chạm `min_chunk_bytes` hoặc `unit_count == 1`. Nếu vẫn lỗi, đẩy vào DLQ (`QUARANTINE`) và khóa bước commit.

---

## 6. Kiến trúc Zero-Copy Data Plane

```text
[Source Memory / Page Cache]
       │  (mmap / sendfile / Buffer Pool)
       ▼
[24B Prefix + Control Header] ──► writev() (Scatter-Gather I/O) ──► [Network Socket]
[Opaque Payload Slice       ]                                              │
                                                                           ▼
[Staging Disk / Pre-allocated File] ◄── pwrite(byte_offset) / splice() ◄───┘
```

* **Phía Gửi (Source → Socket):**
  * Với file/object storage: dùng `sendfile(2)` hoặc `mmap` đẩy thẳng từ Kernel Page Cache ra Socket Buffer.
  * Với batch dữ liệu trong RAM/DB: dùng Buffer Pool tái sử dụng vùng nhớ và gọi **Scatter-Gather I/O (`writev`)** để kernel tự nối `[Prefix + Header]` với `[Payload]` mà không copy mảng trong user-space.
* **Khi chia đôi chunk lỗi (`SPLIT_REQUIRED`):**
  * Tuyệt đối không cấp phát/copy mảng byte mới. Dùng **Memory Slicing** tạo 2 header mới trỏ trực tiếp vào 2 nửa `&payload[..mid]` và `&payload[mid..]` của buffer gốc, cùng trỏ `parent_chunk_id` về chunk cha.
* **Phía Nhận (Socket → Sink):**
  * Khi biết trước `expected_bytes`, gọi `fallocate` cấp phát sẵn file staging và dùng `pwrite` ghi thẳng từng chunk vào đúng `byte_offset`. Lúc commit không cần bước copy ghép file.
  * Với streaming thuần, dùng `splice(2)` đẩy thẳng từ Socket Buffer xuống đĩa/pipe.
* **Cân bằng Checksum & Zero-Copy:** Mặc định dùng **XXH3-64** hoặc **CRC32C** tăng tốc phần cứng (nhanh ngang băng thông RAM) và chỉ tính một lần tại nơi tạo payload.
* **Mã hóa đường truyền (`zcucp://` vs `zcucps://`):**
  * `zcucp://host:port` (hoặc `unix:///path`): Chế độ không mã hóa cho mạng nội bộ tin cậy (`SecurityMode::Plain`).
  * `zcucps://host:port`: Bắt buộc **TLS 1.3** (`rustls`, ALPN `zcucp/1`, tùy chọn mTLS). Trên Linux hỗ trợ nâng cấp **kTLS** (`SecurityMode::KTlsPreferred`) để tầng kernel đảm nhiệm mã hóa AES-GCM/ChaCha20-Poly1305 mà vẫn giữ nguyên `sendfile()`/`splice()` zero-copy.

---

## 7. Máy trạng thái (State Machine) & Xử lý Lỗi

### 7.1. Sơ đồ trạng thái

```text
Cấp Session:
  INIT ──► STREAMING ──► RECONCILING ──► COMMITTED
               │               │
               └───────────────┴──► PAUSED (chờ resume) / ABORTED

Cấp Chunk:
  PENDING ──► IN_FLIGHT ──► ACCEPTED / DUPLICATE
                 │
                 ├──► RETRY (exponential backoff) ──► IN_FLIGHT
                 ├──► SPLIT_REQUIRED ──► (sinh 2 chunk con PENDING)
                 └──► QUARANTINE (ghi DLQ, khóa SESSION_COMMIT)
```

### 7.2. Quy tắc điều khiển luồng (Credit-Based Backpressure)

* Sender duy trì một bộ đếm `credits`. Mỗi khi gửi 1 `CHUNK_FRAME`, `credits -= 1`.
* Khi `credits == 0`, sender tạm dừng gửi mà **không đóng kết nối**.
* Mỗi `CHUNK_ACK` từ đích sẽ cập nhật lại `credit_window` tùy theo tốc độ ghi đĩa/RAM thực tế ở đích.

---

## 8. Kiến trúc Thư viện Rust Core & C-ABI

ZC-UCP được phát triển theo mô hình **1 Core duy nhất bằng Rust + C-ABI** (`libzcucp`). Cách này đảm bảo 100% logic thống nhất, không GC pause, và giữ nguyên Zero-Copy qua biên gọi hàm bằng con trỏ vùng nhớ.

### 8.1. Cấu trúc Workspace gợi ý

```text
zc-ucp/
├── core/                      # Rust crate (chứa toàn bộ logic lõi)
│   ├── Cargo.toml
│   └── src/
│       ├── lib.rs             # Public Rust API
│       ├── wire.rs            # Encode/decode 24B prefix + writev/iovec
│       ├── chunker.rs         # Memory slicing, Adaptive Split, XXH3-64/CRC32C
│       ├── state.rs           # Session/Chunk State Machine + WAL checkpoint
│       ├── transport.rs       # Parallel TCP/QUIC lanes + credit backpressure
│       ├── traits.rs          # SourceAdapter, SinkAdapter, CheckpointStore
│       └── ffi.rs             # Export extern "C" (cbindgen sinh zcucp.h)
├── bindings/
│   ├── go/                    # Thin Go wrapper (cgo / purego)
│   ├── python/                # Thin Python wrapper (PyO3 / ctypes memoryview)
│   └── java/                  # Thin Java wrapper (FFM / JNI)
├── conformance/               # Bộ vector nhị phân mẫu + test giả lập lỗi mạng
└── examples/
    ├── file_transfer/
    └── db_batch_migrate/
```

### 8.2. Giao diện Adapter cốt lõi (Rust Traits)

```rust
pub trait SourceAdapter: Send + Sync {
    /// Trả về mốc bất biến của nguồn (cutoff_time, ETag, LSN...)
    fn snapshot_ref(&self) -> &[u8];

    /// Đọc chunk tiếp theo từ cursor, trả về zero-copy slice + cursor mới
    fn next_chunk(
        &mut self,
        cursor: &[u8],
        max_bytes: u32,
    ) -> Result<Option<ChunkData<'_>>, UcpError>;

    /// Tách đôi chunk khi nhận SPLIT_REQUIRED nhưng vẫn giữ ranh giới bản ghi
    fn split_chunk<'a>(
        &self,
        payload: &'a [u8],
        cursor_start: &[u8],
        cursor_end: &[u8],
    ) -> Result<(ChunkSlice<'a>, ChunkSlice<'a>), UcpError>;
}

pub trait SinkAdapter: Send + Sync {
    /// Khởi tạo vùng staging (file tạm, staging table...)
    fn open_staging(
        &mut self,
        session_id: [u8; 16],
        expected_bytes: i64,
    ) -> Result<(), UcpError>;

    /// Ghi chunk idempotent vào vùng staging
    fn write_chunk(
        &mut self,
        meta: &ChunkMeta,
        payload: &[u8],
    ) -> Result<AckStatus, UcpError>;

    /// Đối soát totals & root_hash rồi chốt nguyên tử (rename / EXCHANGE PARTITION)
    fn commit(
        &mut self,
        session_id: [u8; 16],
        expected: &Totals,
    ) -> Result<(), UcpError>;
}

pub trait CheckpointStore: Send + Sync {
    fn save_cursor(&mut self, session_id: [u8; 16], cursor: &[u8]) -> Result<(), UcpError>;
    fn load_cursor(&self, session_id: [u8; 16]) -> Result<Option<Vec<u8>>, UcpError>;
}
```

### 8.3. Giao diện C-ABI tối giản (`ffi.rs` / `zcucp.h`)

Để giữ Zero-Copy khi gọi từ Go, Python hay Java, biên C-ABI chỉ truyền con trỏ (`const uint8_t*`) và độ dài (`size_t`), tuyệt đối không copy payload:

```c
typedef struct {
    const uint8_t* ptr;
    size_t len;
} UcpByteView;

typedef struct UcpSession UcpSession;

UcpSession* ucp_sender_open(const UcpConfig* cfg, UcpError* err_out);
int32_t     ucp_send_chunk(UcpSession* sess, const UcpChunkMeta* meta, UcpByteView payload);
int32_t     ucp_session_commit(UcpSession* sess, const UcpTotals* totals);
void        ucp_session_close(UcpSession* sess);
```

---

## 9. Ánh xạ Ứng dụng Thực tế

| Bài toán / Loại dữ liệu | Ánh xạ `cursor` | Định dạng `payload` | Chiến lược Atomic Commit |
| :--- | :--- | :--- | :--- |
| **File nhị phân / Object** | Byte offset (`0..N`) | Raw bytes (`sendfile`) | `fsync` + Atomic `rename` hoặc `CompleteMultipartUpload`. |
| **Migrate Database lớn** | Khóa đơn điệu / `cutoff_time` | Parquet / Arrow / CSV batch | Ghi staging table → đối soát → `EXCHANGE PARTITION`. |
| **Văn bản cho AI / RAG** | Vị trí ký tự / đoạn | UTF-8 text + `overlap_bytes` | Nạp vào vector index tạm → hoán đổi alias index. |
| **Stream thời gian thực** | Micro-batch window | Log / JSON frame batch | Mỗi cửa sổ thời gian `[t1, t2)` là 1 phiên độc lập. |

---

## 10. Lộ trình Triển khai (MVP Checklist)

* **Giai đoạn 1 — Khóa Wire Format & Single-Lane MVP (Rust):**
  * \[ \] Cài đặt `wire.rs` (encode/decode 24-byte prefix Little-Endian + `XXH3-64`).
  * \[ \] Cài đặt 4 frame lõi: `MANIFEST_OPEN`, `CHUNK_FRAME`, `CHUNK_ACK`, `SESSION_COMMIT`.
  * \[ \] Kiểm chứng truyền 1 file lớn qua TCP với `writev` / `pwrite`, đối soát khớp hash 100%.
* **Giai đoạn 2 — Chịu lỗi & Resume:**
  * \[ \] Tích hợp `FileWalStore` lưu `committed_cursor`.
  * \[ \] Bổ sung xử lý `SPLIT_REQUIRED` (memory slicing, không copy), `DUPLICATE`, `QUARANTINE` và `credit_window`.
  * \[ \] Viết bộ test giả lập ngắt kết nối giữa chừng và resume thành công.
* **Giai đoạn 3 — C-ABI & Language Bindings:**
  * \[ \] Chạy `cbindgen` tự sinh `zcucp.h` từ `ffi.rs`.
  * \[ \] Viết binding mỏng cho ngôn ngữ đầu tiên (Go hoặc Python) và chạy chung bộ `conformance/`.