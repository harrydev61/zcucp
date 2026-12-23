# ZC-UCP v1.0 (Zero-Copy Universal Chunking Protocol)

**ZC-UCP** là thư viện lõi (Rust + C-ABI) hiện thực hóa giao thức truyền tải dữ liệu lớn đa mục đích. Dự án giải quyết bài toán chia nhỏ dữ liệu để truyền song song và chịu lỗi (*chunking*), nhưng vẫn đảm bảo tính toàn vẹn và nhất quán nguyên tử (*end-to-end atomicity*) ở điểm đích như thể dữ liệu chưa từng bị cắt.

Phù hợp cho: truyền file/object lớn, migrate/ETL database, luồng log/event, và nạp dữ liệu AI/RAG.

> Xem đặc tả kỹ thuật đầy đủ tại: [Tài liệu Thiết kế Chi tiết ZC-UCP v1.0](docs/ta%CC%80i-lie%CC%A3%CC%82u-thie%CC%82%CC%81t-ke%CC%82%CC%81-zc-ucp-v1-0-chi-tie%CC%82%CC%81t.md)

---

## Kiến trúc Tổng thể

ZC-UCP tách biệt hoàn toàn **Control Plane** (điều phối phiên, cursor, checksum, retry, commit) khỏi **Data Plane** (`opaque raw bytes` truyền *zero-copy*), dùng chung một lõi Rust duy nhất cho nhiều ngôn ngữ thông qua biên C-ABI (`libzcucp`).

```mermaid
flowchart TB
    subgraph App["Tầng Ứng dụng & Language Bindings"]
        RustApp["Rust App"]
        GoApp["Go (cgo)"]
        PyApp["Python (ctypes memoryview)"]
        JavaApp["Java (FFM / JNI)"]
    end

    subgraph ABI["Biên C-ABI (libzcucp - Zero-Copy UcpByteView)"]
        FFI["core/src/ffi.rs: ucp_sender_open / ucp_send_chunk / ucp_session_commit"]
    end

    subgraph Core["Tầng Lõi Giao thức (Rust Core)"]
        direction LR
        subgraph Control["Control Plane"]
            Traits["SourceAdapter / SinkAdapter"]
            State["SessionState & ChunkState"]
            Credit["CreditWindow (Backpressure)"]
            WAL["CheckpointStore (WAL Cursor)"]
        end
        subgraph Data["Zero-Copy Data Plane"]
            Chunker["Memory Slicing & XXH3-64 / CRC32C"]
            Wire["24B Little-Endian Prefix + writev / sendfile"]
        end
    end

    subgraph Net["Tầng Truyền tải & Đích"]
        Transport["TCP / QUIC / Unix Domain Socket"]
        Staging["Staging Area (Temp File / Staging Table)"]
        Target["Atomic Swap (rename / EXCHANGE PARTITION)"]
    end

    RustApp --> Traits
    GoApp & PyApp & JavaApp --> FFI --> Core
    Control <--> Data
    Wire --> Transport --> Staging --> Target
```

### Ánh xạ chi tiết theo Mô hình 7 Tầng OSI (Sender L7→L1 ↔ Sink L1→L7)

```mermaid
flowchart TB
    subgraph Sender["Phía Gửi (Sender)"]
        S7["L7 · Application: SourceAdapter.next_chunk() / C-ABI UcpByteView"]
        S6["L6 · Presentation: 24B Prefix (LE) + Nén zstd/lz4 (tùy chọn) + XXH3-64 / CRC32C"]
        S5["L5 · Session: SessionState + CreditWindow + CheckpointStore (WAL)"]
        S4["L4 · Transport: writev() / sendfile() / splice() + kTLS trên TCP/QUIC/UDS"]
        S3["L3 · Network: Gói tin IPv4 / IPv6"]
        S2["L2 · Data Link: Ethernet Frame / MTU + NIC DMA Zero-Copy"]
        S1["L1 · Physical: Truyền bit qua cáp quang / đồng / switch"]
        S7 --> S6 --> S5 --> S4 --> S3 --> S2 --> S1
    end

    subgraph Receiver["Phía Nhận (Sink)"]
        R7["L7 · Application: SinkAdapter.write_chunk() -> Staging -> Atomic Swap"]
        R6["L6 · Presentation: Đọc 24B Prefix, kiểm tra PayloadChecksum, giải nén (nếu IS_COMPRESSED)"]
        R5["L5 · Session: Đối soát snapshot_ref, cấp credit_window, trả CHUNK_ACK / COMMIT_ACK"]
        R4["L4 · Transport: Socket Receive Buffer -> pwrite(byte_offset) / splice()"]
        R3["L3 · Network: Nhận & tái lắp gói tin IPv4 / IPv6"]
        R2["L2 · Data Link: NIC Ring Buffer (DMA) & kiểm tra FCS Ethernet"]
        R1["L1 · Physical: Thu tín hiệu vật lý từ đường truyền"]
        R1 --> R2 --> R3 --> R4 --> R5 --> R6 --> R7
    end

    S1 -->|"Mạng vật lý / Bridge Network"| R1
```

| Tầng OSI | Phía Gửi (Sender) | Phía Nhận (Sink) | Cơ chế Zero-Copy & Toàn vẹn |
| :--- | :--- | :--- | :--- |
| **7. Application** | `SourceAdapter` cắt dữ liệu tại ranh giới hợp lệ (dòng, bản ghi, byte offset); hoặc app Go/Python/Java truyền con trỏ `UcpByteView` qua `libzcucp`. | `SinkAdapter` mở vùng staging (`open_staging`), ghi idempotent (`write_chunk`), đối soát tổng và thực hiện `commit` nguyên tử (`rename` / `EXCHANGE PARTITION`). | Truyền con trỏ + độ dài (`const uint8_t*`, `size_t`), không copy mảng qua biên FFI. |
| **6. Presentation** | Đóng gói `FramePrefix` 24 byte chuẩn **Little-Endian** (`Magic=0x5543`, `Version=0x01`), nén payload bằng `zstd`/`lz4` (bật cờ `IS_COMPRESSED`) nếu cần, tính `PayloadChecksum` 64-bit (`XXH3-64` hoặc `CRC32C`). | Đọc nhanh 24 byte đầu để xác thực `Magic`/`Version`, biết trước `HeaderLength` & `PayloadLength` mà không cần parse nội dung payload (*Schema-Agnostic*), xác minh checksum. | Không JSON/Base64; `SPLIT_REQUIRED` dùng memory slicing `&payload[..mid]` và `&payload[mid..]` trên buffer gốc. |
| **5. Session** | Khóa `snapshot_ref` (`MANIFEST_OPEN`), duy trì `SessionState` & `ChunkState`, trừ `credits` mỗi khi gửi (`CreditWindow`), lưu `committed_cursor` vào `CheckpointStore` (WAL). | Kiểm tra `snapshot_ref`, khử trùng chunk retry (`DUPLICATE`), cấp `credit_window` theo tốc độ ghi đĩa thực tế, trả `resume_cursor` khi nối lại phiên. | Không đóng socket khi hết credit (`credits == 0` chỉ tạm dừng); đảm bảo không mất hoặc lặp dữ liệu khi crash. |
| **4. Transport** | Dùng **Scatter-Gather I/O (`writev`)** để kernel tự nối `[24B Prefix + Control Header]` với `[Opaque Payload]`, hoặc dùng `sendfile(2)` / `mmap` đẩy thẳng từ Page Cache ra socket; hỗ trợ `zcucp://` (Plain TCP/UDS) và `zcucps://` (**TLS 1.3** qua `rustls` / `kTLS`). | Dùng `fallocate` cấp phát trước file staging (nếu biết `expected_bytes`) và `pwrite(byte_offset)` hoặc `splice(2)` đẩy thẳng từ Socket Buffer xuống đĩa. | Loại bỏ hoàn toàn copy giữa User-space và Kernel-space trên đường dữ liệu (`kTLS` giữ zero-copy ngay cả khi mã hóa). |
| **3. Network** | Đóng gói IPv4/IPv6 header, định tuyến qua mạng nội bộ, VPN hoặc Docker bridge (`zcucp-net`). | Nhận gói tin IP đúng địa chỉ đích và chuyển lên tầng Transport. | Hỗ trợ mở nhiều luồng song song (*parallel lanes*) tận dụng băng thông đa đường. |
| **2. Data Link** | Phân mảnh theo MTU (1500B hoặc Jumbo Frame 9000B), DMA đẩy trực tiếp từ Kernel Socket Buffer xuống card mạng (NIC). | NIC nhận frame qua Ring Buffer (DMA), kiểm tra CRC/FCS phần cứng trước khi đưa lên kernel. | Tận dụng NIC Offload (TSO/GSO, checksum offload) giảm tải CPU. |
| **1. Physical** | Biến đổi chuỗi bit thành tín hiệu điện/quang truyền trên cáp đồng, cáp quang hoặc kết nối nội bộ. | Thu và giải điều chế tín hiệu vật lý thành bit stream chuyển lên tầng 2. | Băng thông đường truyền vật lý được khai thác tối đa nhờ pipeline không nghẽn và backpressure. |

---

## Cách hoạt động theo từng tầng

1. **Tầng Ứng dụng / Bindings:**
   * Ứng dụng Rust implement trực tiếp 3 trait (`SourceAdapter`, `SinkAdapter`, `CheckpointStore`), hoặc ứng dụng Go/Python/Java gọi qua `libzcucp` bằng con trỏ vùng nhớ (`UcpByteView`) mà không copy payload.
2. **Tầng Điều phối (Control Plane):**
   * Quản lý vòng đời phiên (`SessionState`: `INIT → STREAMING → RECONCILING → COMMITTED`) và trạng thái từng chunk (`ChunkState`).
   * Điều tiết tốc độ gửi bằng `CreditWindow` (mỗi lần gửi 1 chunk trừ 1 credit, hết credit thì tạm dừng không đóng kết nối) và lưu `committed_cursor` vào `CheckpointStore` để resume khi sự cố.
3. **Tầng Dữ liệu (Zero-Copy Data Plane):**
   * Payload được cắt theo ranh giới hợp lệ (dòng, bản ghi, byte offset), băm kiểm tra một lần bằng `XXH3-64` hoặc `CRC32C`.
   * Phía gửi dùng `writev` (Scatter-Gather I/O) hoặc `sendfile`/`mmap` để ghép 24-byte prefix + Control Header với payload slice ngay tại kernel; phía nhận dùng `pwrite`/`splice` ghi thẳng vào vùng staging.
   * Khi chunk lỗi cần tách nhỏ (`SPLIT_REQUIRED`), `chunker` tạo 2 lát cắt `&payload[..mid]` và `&payload[mid..]` trỏ trực tiếp vào buffer gốc (*zero-copy memory slicing*).
4. **Tầng Staging & Commit Nguyên tử:**
   * Dữ liệu luôn đi vào vùng staging tạm. Chỉ khi đối soát tổng số chunk, tổng byte, tổng unit và `root_hash` khớp 100% (và `dlq_count == 0`), đích mới thực hiện thao tác nguyên tử để hiển thị dữ liệu.

---

## Các Flow từ lúc Khởi tạo Kết nối

### 1. Flow chuẩn — Bulk-Path (`CHUNKED_PARALLEL`)

Áp dụng khi dữ liệu `>= single_shot_threshold` (mặc định `16 MiB`):

```mermaid
sequenceDiagram
    autonumber
    participant App as SourceAdapter / App
    participant Core as Sender Core (State + Credit)
    participant Net as Transport (TCP / QUIC)
    participant Sink as SinkAdapter (Staging)

    Note over App,Sink: Giai đoạn 1: Khởi tạo phiên & Khóa Snapshot
    App->>Core: ucp_sender_open(config) + lock snapshot_ref
    Core->>Net: MANIFEST_OPEN (session_id, snapshot_ref, max_chunk_bytes, hash_algo)
    Net->>Sink: open_staging(session_id, expected_bytes)
    Sink-->>Net: MANIFEST_ACK (initial_credit, resume_cursor?)
    Net-->>Core: SessionState = STREAMING, credits = initial_credit

    Note over App,Sink: Giai đoạn 2: Truyền Chunk song song & Backpressure
    loop Khi còn dữ liệu & credits > 0
        App->>Core: next_chunk(cursor, max_chunk_bytes) -> zero-copy slice
        Core->>Core: Tính XXH3-64/CRC32C, credits -= 1
        Core->>Net: CHUNK_FRAME (24B Prefix + ChunkMeta + Opaque Payload)
        Net->>Sink: write_chunk(meta, payload) -> pwrite vào Staging
        Sink-->>Net: CHUNK_ACK (ACCEPTED / DUPLICATE, credit_window, committed_cursor)
        Net-->>Core: Cập nhật credit_window & lưu WAL CheckpointStore
    end

    Note over App,Sink: Giai đoạn 3: Đối soát & Cam kết Nguyên tử
    Core->>Net: SESSION_COMMIT (total_chunks, total_bytes, total_units, root_hash, dlq_count)
    Net->>Sink: commit(session_id, expected_totals)
    alt Đối soát khớp 100% & dlq_count == 0
        Sink->>Sink: Atomic Swap (rename / EXCHANGE PARTITION)
        Sink-->>Net: COMMIT_ACK (COMMITTED)
        Net-->>Core: SessionState = COMMITTED
    else Lệch hash / thiếu chunk
        Sink-->>Net: COMMIT_ACK (RECONCILE_FAILED + dải cursor lệch)
    end
```

### 2. Flow nhanh — Fast-Path (`SINGLE_SHOT`)

Áp dụng khi dữ liệu `< single_shot_threshold`: bỏ qua `MANIFEST_OPEN` và `SESSION_COMMIT` để giảm tối đa độ trễ.

```mermaid
sequenceDiagram
    participant Core as Sender Core
    participant Sink as SinkAdapter

    Core->>Sink: CHUNK_FRAME (Flags: IS_SINGLE_SHOT | IS_LAST_CHUNK + Payload)
    Sink->>Sink: Kiểm tra checksum + ghi nguyên tử
    Sink-->>Core: CHUNK_ACK (ACCEPTED)
```

### 3. Flow xử lý lỗi, Tách đôi Zero-Copy & Resume

```mermaid
flowchart LR
    InFlight["Chunk: IN_FLIGHT"] --> Ack{"CHUNK_ACK status"}
    Ack -->|"ACCEPTED / DUPLICATE"| Done["Đánh dấu hoàn tất + Lưu committed_cursor"]
    Ack -->|"RETRY"| Backoff["Exponential Backoff -> Gửi lại (IS_RETRY)"]
    Ack -->|"SPLIT_REQUIRED"| CheckMin{"Đạt min_chunk_bytes hoặc unit_count == 1?"}
    CheckMin -->|"Chưa"| Slice["Zero-Copy Memory Slicing (&payload[..mid], &payload[mid..])"]
    Slice --> InFlight
    CheckMin -->|"Rồi"| DLQ["QUARANTINE (Ghi DLQ, khóa SESSION_COMMIT)"]
    Backoff --> InFlight
```

* Nếu kết nối bị ngắt giữa phiên, khi khởi tạo lại `MANIFEST_OPEN`, đích trả về `resume_cursor` từ `MANIFEST_ACK` (hoặc sender đọc từ `CheckpointStore`) để truyền tiếp từ chunk chưa commit.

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
