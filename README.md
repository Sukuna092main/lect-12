# Lecture 12 – Distributed File System (NFS/HDFS) Simulator

## Thông tin chung

| Mục | Thông tin |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh (PTITHCM) |
| **Môn học phần** | `INT1405` – Hệ thống Phân tán (Distributed Systems) |
| **Sinh viên thực hiện** | Võ Nguyễn Bảo Hưng |
| **Mã sinh viên (MSSV)** | `N23DCCN092` |
| **Email sinh viên** | `n23dccn092@student.ptithcm.edu.vn` |

---

## Mô tả bài tập

- **Chương / Bài giảng:** Chương 12 (Lecture 12 – Distributed File Systems)
- **Nhóm bài tập:** Group 1 – Attendance Labs
- **Tên bài tập:** Distributed File System (NFS/HDFS) Simulator
- **Ngôn ngữ / Stack:** Python 3 (TCP Sockets, thư viện chuẩn)
- **Yêu cầu kỹ thuật cốt lõi:** Socket-based VFS/Metadata Server and 3 Clients implementing NFS file handles, Close-to-Open TTL, and HDFS 2x chunks.
- **Sản phẩm bàn giao (Deliverables):** Server & client source code, RPC interaction console trace, design report.
- **Tiêu chí đánh giá (Rubric – 10 điểm):**
  - **NFS File Handle & RPC VFS Lookup Implementation (30%):** Opaque file handle generation and VFS path lookup table.
  - **Close-to-Open Caching & TTL Attribute Validation (30%):** Client caching with `mtime` TTL expiration and cache invalidation.
  - **HDFS Chunk Slicing & Replication Recovery (25%):** 2x chunk replication across simulated DataNodes and failure recovery.
  - **Code Quality, Documentation & Design Report (15%):** Clean socket architecture, trace logs, and concise report.

---

## Hướng dẫn cài đặt và thực thi

1. **Cài đặt:** Yêu cầu **Python 3.10+** (không cần thư viện ngoài).
2. **Chạy 1 Server + 3 Client trên 4 terminal riêng:**
   ```bash
   # Terminal 1: VFS + HDFS Master Server
   python lect12/dfs_sim.py server

   # Terminal 2, 3, 4: 3 Client độc lập
   python lect12/dfs_sim.py client CLIENT_1 --ttl 3
   python lect12/dfs_sim.py client CLIENT_2 --ttl 3
   python lect12/dfs_sim.py client CLIENT_3 --ttl 3
   ```
   Các lệnh trong client: `open <path>`, `read <path>`, `write <path> <text>`, `close <path>`, `fail <DataNode_X>`, `status`, `quit`.

---

## Ảnh chụp màn hình kết quả chạy chương trình

**DFS Server (`VFS + HDFS Master` – FileHandle, 2x Chunk & DataNode_2 Re-replication):**

![DFS Server Lecture 12](screenshots/server.png)

**Client 1 (`CLIENT_1` – ghi v1, Close-to-Open flush & TTL cache invalidation tải v2):**

![Client 1 Lecture 12](screenshots/client1.png)

**Client 2 (`CLIENT_2` – ghi đệm cục bộ v2 & flush khi `close`):**

![Client 2 Lecture 12](screenshots/client2.png)

**Client 3 (`CLIENT_3` – đọc v1 trước `close`, `fail DataNode_2`, `status` xác nhận 2x & đọc lại v2):**

![Client 3 Lecture 12](screenshots/client3.png)

---

## Báo cáo kỹ thuật & Kết quả thực nghiệm chi tiết

**Môn học:** INT1405 – Distributed Systems (Lecture 12: Distributed File Systems)  
**Mã nguồn:** [dfs_sim.py](dfs_sim.py)  
**Môi trường:** Python 3, thư viện chuẩn (`socket`, `socketserver`, `threading`, `hashlib`, `zlib`, `shutil`, `json`), giao tiếp TCP/JSON trên `127.0.0.1:9201`, lưu trữ chunk thực tế tại `lect12/datanodes/DataNode_{1,2,3}`.

---

## 1. Mục tiêu

Xây dựng hệ thống mô phỏng **Distributed File System** kết hợp hai mô hình kinh điển **Sun NFS** và **HDFS** trên kiến trúc 1 tiến trình Server (`VFS + HDFS Master`) cùng 3 tiến trình Client độc lập, đáp ứng bốn yêu cầu cốt lõi của bài lab Lecture 12:

- **NFS VFS & Opaque File Handle:** Sinh File Handle dạng hex (`0x...`) từ bộ `(volume, inode, generation, path)` và quản lý bảng ánh xạ VFS (`path -> fh -> metadata`).
- **Close-to-Open Consistency & `mtime` TTL Cache:** Client đệm cục bộ thao tác `write` cho đến khi `close()` mới đẩy lên server; khi `read()`, kiểm tra thời hạn `attr_ttl`, gọi `GETATTR` đối chiếu `mtime` khi hết hạn và tự động hủy cache nếu file trên server đã thay đổi.
- **HDFS 2x Chunk Replication & Recovery:** Cắt file thành các khối (`chunk_size = 32B`), tính checksum **CRC-32**, nhân bản 2x xuống các thư mục lưu trữ `DataNode_1..3` và tự động nhân bản khôi phục khi một DataNode gặp sự cố.
- **Ghi nhận đầy đủ RPC Trace:** In rõ từng bước `LOOKUP`, `OPEN`, `WRITE`, `CLOSE`, `READ` (cache hit / TTL re-validation / invalidation) và sự kiện `HDFS_MASTER` re-replication.

---

## 2. Kiến trúc hệ thống

### 2.1. Sơ đồ tiến trình và lưu trữ

```text
   +--------------+   +--------------+   +--------------+
   |   CLIENT_1   |   |   CLIENT_2   |   |   CLIENT_3   |
   |  Local Cache |   |  Local Cache |   |  Local Cache |
   | (mtime, TTL) |   | (mtime, TTL) |   | (mtime, TTL) |
   +------+-------+   +------+-------+   +------+-------+
          |                  |                  |
          +------------------+------------------+
                             | TCP / JSON RPC (127.0.0.1:9201)
                             v
            +-----------------------------------+
            |       DFS_SERVER (Master)         |
            | - VFS Table (path -> FileHandle)  |
            | - Metadata (inode, gen, mtime)    |
            | - Chunk Map + CRC-32 + Recovery   |
            +-----+-----------+-----------+-----+
                  |           |           |
                  v           v           v
            +-----------+ +-----------+ +-----------+
            |DataNode_1 | |DataNode_2 | |DataNode_3 |
            |chunk_*.bin| |chunk_*.bin| |chunk_*.bin|
            +-----------+ +-----------+ +-----------+
                 (lect12/datanodes/DataNode_1..3)
```

Server chạy bằng `socketserver.ThreadingMixIn` + `socketserver.TCPServer`, bảo vệ toàn bộ bảng metadata (`path_to_fh`, `files`, `chunks`, `alive_nodes`) bằng `threading.Lock`. Ba DataNode được mô phỏng bằng ba thư mục thật trên đĩa lưu các tệp nhị phân `chunk_<id>.bin`.

### 2.2. Các thành phần chính trong `dfs_sim.py`

| Thành phần | Chức năng |
| --- | --- |
| `DFSServerState._make_handle(...)` | Sinh NFS File Handle mờ (`0x...`) bằng SHA-256 trên `vol1:{inode}:{gen}:{path}` (lấy 6 ký tự hex). |
| `DFSServerState._write_chunks(raw)` | Cắt dữ liệu theo `chunk_size` (32B), tính `zlib.crc32`, chọn 2 DataNode còn sống theo round-robin và ghi 2 bản sao xuống đĩa. |
| `DFSServerState._read_chunks(cids)` | Đọc từng chunk từ các replica còn sống, kiểm tra CRC-32; nếu lệch checksum tự chuyển sang replica dự phòng. |
| `DFSServerState.lookup / getattr / read / write` | Cài đặt các RPC cốt lõi của VFS/NFS; đảm bảo `mtime` tăng nghiêm ngặt (`max(now_ms, old + 1)`) và dọn chunk cũ khi ghi mới. |
| `DFSServerState.fail_datanode(dn)` | Đánh dấu DataNode ngừng hoạt động, xóa thư mục lưu trữ của node đó, tìm mọi chunk bị thiếu bản sao và sao chép từ replica còn sống (có kiểm tra CRC-32) sang DataNode khỏe mạnh khác để khôi phục 2x. |
| `DFSClient.open / read / write / close` | Cài đặt bộ nhớ đệm cục bộ phía client, ngữ nghĩa **Close-to-Open** (đệm `dirty` khi `write`, chỉ gọi `WRITE` RPC khi `close`) và kiểm tra lại `mtime` qua `GETATTR` khi hết `attr_ttl`. |
| `run_interactive_client(...)` | CLI tương tác hỗ trợ `open`, `read`, `write`, `close`, `fail`, `status`, `quit`. |
| `run_demo(port)` | Tự khởi chạy `server` trong tiến trình con, tạo 3 client (`CLIENT_1..3`) và kiểm chứng tự động toàn bộ yêu cầu bằng `assert`. |

---

## 3. Cấu trúc metadata VFS và giao thức RPC

### 3.1. Bảng RPC giữa Client và Server

| RPC `op` | Tham số chính | Phản hồi (`data`) |
| --- | --- | --- |
| `LOOKUP` | `path`, `create` | `{"fh": "0xFCFB5B", "mtime": ..., "size": ..., "chunks": [...]}` |
| `GETATTR` | `fh` | `{"fh": ..., "path": ..., "mtime": ..., "size": ..., "chunks": [...]}` |
| `READ` | `fh` | `{"fh": ..., "mtime": ..., "size": ..., "data": "..."}` |
| `WRITE` | `fh`, `data`, `client_id` | `{"fh": ..., "mtime": ..., "size": ..., "chunks": [...]}` |
| `FAIL_DATANODE` | `datanode` | `{"datanode": ..., "alive_nodes": [...], "re_replicated": [...]}` |
| `STATUS` | — | Toàn bộ trạng thái `alive_nodes`, `files`, `chunks` (gồm `replicas`, `crc32`, `size`). |

### 3.2. Cấu trúc Metadata của File và Chunk

Ví dụ trích từ lệnh `status` trong thực nghiệm sau khi `CLIENT_2` cập nhật `/docs/file.txt` (62 byte) và `DataNode_2` gặp sự cố:

```json
{
  "files": {
    "0xFCFB5B": {
      "path": "/docs/file.txt",
      "inode": 1,
      "generation": 1,
      "mtime": 1798306035519,
      "size": 62,
      "chunks": [104, 105]
    }
  },
  "chunks": {
    "104": { "replicas": ["DataNode_1", "DataNode_3"], "crc32": 2956262848, "size": 32 },
    "105": { "replicas": ["DataNode_3", "DataNode_1"], "crc32": 2924461566, "size": 30 }
  }
}
```

---

## 4. Ngữ nghĩa Close-to-Open và kiểm tra TTL `mtime`

1. **Khi `open(path)`:** Client gọi `LOOKUP` (nếu chưa biết `fh`) và `GETATTR`. Nếu chưa có bản sao cục bộ hoặc `server_mtime != local_mtime`, client gọi `READ` để tải dữ liệu mới nhất vào cache cục bộ cùng mốc `cached_at = time.monotonic()`.
2. **Khi `write(path, data)`:** Dữ liệu chỉ được ghi vào bộ đệm cục bộ (`dirty = True`), **chưa** gửi lên server. Mọi client khác đọc trong lúc này vẫn thấy phiên bản cũ nhất quán trên server.
3. **Khi `close(path)`:** Nếu `dirty == True`, client gọi `WRITE` RPC để đẩy toàn bộ dữ liệu lên server. Server cắt chunk 2x mới, xóa chunk cũ, cập nhật `mtime` mới và trả lại cho client.
4. **Khi `read(path)`:**
   - Nếu `time.monotonic() - cached_at < attr_ttl`: phục vụ ngay từ cache cục bộ (không tốn `READ` hay `GETATTR` RPC).
   - Nếu đã quá `attr_ttl`: client gửi `GETATTR(fh)` đối chiếu `mtime`.
     - Nếu `mtime` không đổi → giữ nguyên cache cục bộ và gia hạn `cached_at` (`Cache kept`).
     - Nếu `mtime` khác → hủy cache cục bộ (`Local cache invalidated!`) và gọi `READ(fh)` lấy bản mới nhất.

Cơ chế này thể hiện rõ đánh đổi của NFS so với POSIX nghiêm ngặt: trong cửa sổ `attr_ttl`, client có thể đọc dữ liệu cũ (stale read), đổi lại giảm mạnh số lần gọi mạng đối với các tác vụ đọc lặp lại.

---

## 5. Nhân bản HDFS 2x, CRC-32 và Khôi phục khi DataNode sập

- **Cắt khối (Chunk Slicing):** File 62 byte với `chunk_size = 32B` được cắt thành 2 chunk: Chunk `104` (32B) và Chunk `105` (30B). File 66–72 byte (trong `demo`) được cắt thành 3 chunk.
- **Nhân bản 2x (Replication Factor = 2):** Mỗi chunk được phân bổ theo vòng tròn (`round-robin`) lên 2 trong 3 DataNode đang sống (`DataNode_1`, `DataNode_2`, `DataNode_3`) và lưu dưới dạng tệp `chunk_<id>.bin`.
- **Kiểm tra toàn vẹn CRC-32:** Mỗi chunk lưu mã `zlib.crc32`. Khi đọc (`_read_chunks`) hoặc khi sao chép khôi phục (`fail_datanode`), server đều kiểm tra lại CRC-32 để tránh lan truyền dữ liệu hỏng.
- **Khôi phục tự động (Re-replication):** Khi `DataNode_2` sập, server xóa thư mục `DataNode_2`, quét toàn bộ bảng `chunks`: với mỗi chunk từng có bản sao trên `DataNode_2`, server lấy một replica còn sống (`survivors[0]`), kiểm tra CRC-32, ghi sang DataNode khỏe mạnh chưa giữ chunk đó (`candidates[0]`), khôi phục lại đúng hệ số nhân bản `2x`.

---

## 6. Quy trình kiểm thử

### 6.1. Kiểm thử thủ công trên 4 terminal độc lập (1 Server + 3 Client)

```powershell
# Terminal 1: VFS + HDFS Master Server
python lect12/dfs_sim.py server

# Terminal 2, 3, 4: 3 Client với attr_ttl = 3s
python lect12/dfs_sim.py client CLIENT_1 --ttl 3
python lect12/dfs_sim.py client CLIENT_2 --ttl 3
python lect12/dfs_sim.py client CLIENT_3 --ttl 3
```

Trình tự thực hiện:
1. `CLIENT_1` mở `/docs/file.txt`, ghi nội dung `v1` (61 byte → 2 chunk), `close` để đẩy lên server và `read`.
2. `CLIENT_2` mở `/docs/file.txt` và `write` nội dung `v2` (62 byte) nhưng **chưa** `close()`.
3. `CLIENT_3` mở và `read` `/docs/file.txt` → xác nhận vẫn nhận `v1` trước khi `CLIENT_2` đóng file.
4. `CLIENT_2` gọi `close /docs/file.txt` để đẩy `v2` lên server (`chunks=[104, 105]`).
5. `CLIENT_1` đợi quá 3s rồi gọi `read /docs/file.txt` → xác nhận TTL hết hạn, hủy cache cũ và tải về `v2`.
6. `CLIENT_3` gọi `fail DataNode_2`, kiểm tra `status`, thử đường dẫn sai (`open docs/file.txt`), sau đó mở và đọc lại `/docs/file.txt`.

### 6.2. Kiểm thử tự động (`demo`)

```powershell
python lect12/dfs_sim.py demo
```

`run_demo()` dùng `attr_ttl = 0.6s` để kiểm chứng thêm cả trường hợp **cache hit trong hạn TTL** (đếm `read_rpc_count` không tăng và đọc `v1` cũ trước khi hết TTL `0.6s`), sau đó ngủ `0.7s` để kiểm chứng hủy cache và tải `v2`, cuối cùng đánh sập `DataNode_2` và kiểm tra mọi chunk còn đủ 2 bản sao.

---

## 7. Kết quả thực nghiệm và phân tích

### 7.1. Kết quả kiểm thử thủ công (4 terminal độc lập)

**Terminal 1 – DFS Server (`VFS + HDFS Master`):**
```text
$ python lect12/dfs_sim.py server
[DFS_SERVER] VFS + HDFS Master listening on 127.0.0.1:9201 (DataNodes=['DataNode_1', 'DataNode_2', 'DataNode_3'], chunk_size=32B, 2x replication)
[CLIENT_1] WRITE FileHandle 0xFCFB5B -> Modified server file (mtime=1798305907034, chunks=[102, 103]).
[CLIENT_2] WRITE FileHandle 0xFCFB5B -> Modified server file (mtime=1798306035519, chunks=[104, 105]).
[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 104 to DataNode_3 (2x restored).
```

**Terminal 2 – `CLIENT_1`:**
```text
$ python lect12/dfs_sim.py client CLIENT_1 --ttl 3
[CLIENT_1] Connected to DFS server 127.0.0.1:9201 (attr_ttl=3.0s).
Commands: open <path> | read <path> | write <path> <text> | close <path> | fail <DataNode_X> | status | quit
open /docs/file.txt
[CLIENT_1] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0xFCFB5B.
[CLIENT_1] OPEN -> Fetched Attributes (mtime=1798305850432). Cached locally.
write /docs/file.txt Hello Distributed File System across multiple HDFS chunks v1!
[CLIENT_1] WRITE (buffered locally) path='/docs/file.txt' (61 bytes). Pending close().
close /docs/file.txt
[CLIENT_1] CLOSE -> Flushed dirty buffer to server (fh=0xFCFB5B, mtime=1798305907034).
read /docs/file.txt
[CLIENT_1] READ -> TTL expired. Re-validated mtime (1798305907034 unchanged). Cache kept.
[CLIENT_1] DATA: Hello Distributed File System across multiple HDFS chunks v1!
read /docs/file.txt
[CLIENT_1] READ -> TTL expired. Re-validated mtime (1798306035519 != 1798305907034). Local cache invalidated!
[CLIENT_1] DATA: Updated file content by CLIENT_2 after close-to-open flush v2!
```

**Terminal 3 – `CLIENT_2`:**
```text
$ python lect12/dfs_sim.py client CLIENT_2 --ttl 3
[CLIENT_2] Connected to DFS server 127.0.0.1:9201 (attr_ttl=3.0s).
Commands: open <path> | read <path> | write <path> <text> | close <path> | fail <DataNode_X> | status | quit
open /docs/file.txt
[CLIENT_2] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0xFCFB5B.
[CLIENT_2] OPEN -> Fetched Attributes (mtime=1798305907034). Cached locally.
write /docs/file.txt Updated file content by CLIENT_2 after close-to-open flush v2!
[CLIENT_2] WRITE (buffered locally) path='/docs/file.txt' (62 bytes). Pending close().
close /docs/file.txt
[CLIENT_2] CLOSE -> Flushed dirty buffer to server (fh=0xFCFB5B, mtime=1798306035519).
```

**Terminal 4 – `CLIENT_3`:**
```text
$ python lect12/dfs_sim.py client CLIENT_3 --ttl 3
[CLIENT_3] Connected to DFS server 127.0.0.1:9201 (attr_ttl=3.0s).
Commands: open <path> | read <path> | write <path> <text> | close <path> | fail <DataNode_X> | status | quit
open /docs/file.txt
[CLIENT_3] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0xFCFB5B.
[CLIENT_3] OPEN -> Fetched Attributes (mtime=1798305907034). Cached locally.
read /docs/file.txt
[CLIENT_3] READ -> TTL expired. Re-validated mtime (1798305907034 unchanged). Cache kept.
[CLIENT_3] DATA: Hello Distributed File System across multiple HDFS chunks v1!
fail DataNode_2
{"datanode": "DataNode_2", "alive_nodes": ["DataNode_1", "DataNode_3"], "re_replicated": [{"chunk_id": 104, "from": "DataNode_1", "to": "DataNode_3"}]}
status
{
  "alive_nodes": ["DataNode_1", "DataNode_3"],
  "files": {
    "0xFCFB5B": {
      "path": "/docs/file.txt", "inode": 1, "generation": 1,
      "mtime": 1798306035519, "size": 62, "chunks": [104, 105]
    }
  },
  "chunks": {
    "104": {"replicas": ["DataNode_1", "DataNode_3"], "crc32": 2956262848, "size": 32},
    "105": {"replicas": ["DataNode_3", "DataNode_1"], "crc32": 2924461566, "size": 30}
  }
}
open docs/file.txt
[CLIENT_3] ERROR: Path must be an absolute string starting with '/'
open /docs/file.txt
[CLIENT_3] OPEN -> Fetched Attributes (mtime=1798306035519). Cached locally.
read /docs/file.txt
[CLIENT_3] READ -> TTL expired. Re-validated mtime (1798306035519 unchanged). Cache kept.
[CLIENT_3] DATA: Updated file content by CLIENT_2 after close-to-open flush v2!
```

**Phân tích từ log thủ công:**
- Cả 3 client đều ánh xạ `/docs/file.txt` về cùng một FileHandle `0xFCFB5B`.
- Khi `CLIENT_2` mới `write` chưa `close`, `CLIENT_3` mở và đọc vẫn nhận `v1` (`mtime=1798305907034`), chứng minh đúng ngữ nghĩa **Close-to-Open**.
- Sau khi `CLIENT_2` gọi `close()`, server tăng `mtime` lên `1798306035519` và tạo cặp chunk `[104, 105]`. Khi `CLIENT_1` đọc lại sau khi hết TTL 3 giây, `GETATTR` phát hiện `1798306035519 != 1798305907034`, hủy cache cũ và tải về `v2`.
- Khi `fail DataNode_2` chạy, Chunk `104` (vốn nằm trên `DataNode_1` và `DataNode_2`) được sao chép ngay từ `DataNode_1` sang `DataNode_3`, còn Chunk `105` đã nằm sẵn trên `DataNode_3` và `DataNode_1` nên giữ nguyên; kết quả `status` xác nhận cả hai chunk đều có đủ 2 bản sao trên 2 node sống và `CLIENT_3` đọc lại nguyên vẹn `v2`.
- Đường dẫn không bắt đầu bằng `/` (`open docs/file.txt`) bị server từ chối ngay tại biên kiểm tra đầu vào.

### 7.2. Kết quả kiểm thử tự động (`demo`)

```text
[DFS_SERVER] VFS + HDFS Master listening on 127.0.0.1:9201 (DataNodes=['DataNode_1', 'DataNode_2', 'DataNode_3'], chunk_size=32B, 2x replication)
[CLIENT_1] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0xFCFB5B.
[CLIENT_1] OPEN -> Fetched Attributes (mtime=1798305299615). Cached locally.
[CLIENT_1] WRITE (buffered locally) path='/docs/file.txt' (66 bytes). Pending close().
[CLIENT_1] WRITE FileHandle 0xFCFB5B -> Modified server file (mtime=1798305299687, chunks=[102, 103, 104]).
[CLIENT_1] CLOSE -> Flushed dirty buffer to server (fh=0xFCFB5B, mtime=1798305299687).
[CLIENT_1] READ -> Served from local cache (TTL valid, mtime=1798305299687).
[CLIENT_2] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0xFCFB5B.
[CLIENT_2] OPEN -> Fetched Attributes (mtime=1798305299687). Cached locally.
[CLIENT_2] WRITE (buffered locally) path='/docs/file.txt' (72 bytes). Pending close().
[CLIENT_3] LOOKUP path='/docs/file.txt' -> Obtained FileHandle 0xFCFB5B.
[CLIENT_3] OPEN -> Fetched Attributes (mtime=1798305299687). Cached locally.
[CLIENT_3] READ -> Served from local cache (TTL valid, mtime=1798305299687).
[CLIENT_2] WRITE FileHandle 0xFCFB5B -> Modified server file (mtime=1798305299844, chunks=[105, 106, 107]).
[CLIENT_2] CLOSE -> Flushed dirty buffer to server (fh=0xFCFB5B, mtime=1798305299844).
[CLIENT_1] READ -> Served from local cache (TTL valid, mtime=1798305299687).
[CLIENT_1] READ -> TTL expired. Re-validated mtime (1798305299844 != 1798305299687). Local cache invalidated!
[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 106 to DataNode_1 (2x restored).
[HDFS_MASTER] DataNode_2 failed! Re-replicating Chunk 107 to DataNode_3 (2x restored).
[CLIENT_3] OPEN -> Fetched Attributes (mtime=1798305299844). Cached locally.
[CLIENT_3] READ -> Served from local cache (TTL valid, mtime=1798305299844).
[DEMO] ALL CHECKS PASSED: VFS FileHandle, Close-to-Open + TTL Invalidation, HDFS 2x Chunk Replication & DataNode Recovery.
```

### 7.3. Đối chiếu tiêu chí đánh giá (Grading Rubric – Slide 39)

| Tiêu chí | Trọng số | Kiểm chứng thực tế | Kết quả |
| --- | --- | --- | --- |
| NFS File Handle & RPC VFS Lookup Implementation | 30% | `LOOKUP` sinh FileHandle `0xFCFB5B`, `GETATTR`/`READ`/`WRITE` qua TCP/JSON, kiểm tra đường dẫn hợp lệ | Đạt |
| Close-to-Open Caching & TTL Attribute Validation Logic | 30% | Đệm cục bộ tới `close()`, phục vụ cache trong hạn TTL (`demo`), `GETATTR` phát hiện lệch `mtime` và hủy cache cục bộ | Đạt |
| HDFS Chunk Slicing & Replication Recovery | 25% | Cắt chunk 32B kèm CRC-32, ghi 2x xuống `DataNode_1..3`; đánh sập `DataNode_2` tự re-replicate Chunk 104 (`manual`) và Chunk 106/107 (`demo`) khôi phục đủ 2x | Đạt |
| Code Quality, Documentation & Design Report | 15% | Mã nguồn gọn, dùng thư viện chuẩn, bảo vệ đồng thời bằng `Lock`, báo cáo và log đầy đủ | Đạt |

---

## 8. Phân tích giới hạn và phạm vi kiểm chứng

### 8.1. Giới hạn thiết kế trong phạm vi mô phỏng

- **Metadata nằm trong RAM:** Các bảng `path_to_fh`, `files`, `chunks` không ghi ra `FSImage` hay `EditLog`; khi khởi động lại server, thư mục `lect12/datanodes` được làm mới sạch.
- **DataNode mô phỏng bằng thư mục cục bộ:** Ba DataNode chạy chung tiến trình với Master thay vì ba tiến trình mạng tách biệt có Heartbeat 3 giây định kỳ; việc phát hiện lỗi được kích hoạt chủ động qua RPC `FAIL_DATANODE`.
- **Không hỗ trợ ghi theo byte-range hoặc khóa file phân tán:** `WRITE` ghi đè toàn bộ nội dung file (kiểu whole-file flush tương tự AFS kết hợp Close-to-Open của NFS); nếu hai client ghi đồng thời rồi lần lượt `close()`, bản đóng sau sẽ ghi đè bản đóng trước (*last-writer-wins*).
- **Ngưỡng chịu lỗi của cấu hình 3 DataNode / 2x replication:** Hệ thống chịu được tối đa 1 DataNode sập để khôi phục lại đủ 2x; nếu 2 DataNode cùng sập, không còn đủ node đích để tái nhân bản 2x.

### 8.2. Phạm vi đã và chưa kiểm chứng

Phiên thực nghiệm (thủ công 4 terminal + `demo`) đã xác nhận đầy đủ: VFS lookup & FileHandle, Close-to-Open buffering trước và sau `close()`, cache hit trong TTL, re-validation khi `mtime` giữ nguyên và khi `mtime` thay đổi, cắt chunk 2x xuống đĩa kèm CRC-32, và tự động re-replication sau khi `DataNode_2` sập.

Báo cáo **chưa** kiểm chứng thực tế:
- Trường hợp sửa hỏng trực tiếp 1 byte trong tệp `chunk_*.bin` trên đĩa để kiểm chứng nhánh chuyển sang replica dự phòng khi lệch CRC-32 (đã cài đặt trong `_read_chunks()` nhưng chưa tạo test case riêng).
- Trường hợp 2 DataNode cùng sập liên tiếp hoặc nhiều client ghi song song cùng một file.

---

## 9. Kết luận

Hệ thống đã hoàn thành mô phỏng **Distributed File System** kết hợp các cơ chế nền tảng của **NFS** (File Handle mờ, VFS lookup, Close-to-Open caching, kiểm tra `mtime` theo TTL) và **HDFS** (cắt chunk, CRC-32, nhân bản 2x trên các thư mục DataNode và tự động khôi phục khi mất nút lưu trữ). Kết quả chạy tay trên 4 terminal độc lập cùng kiểm thử tự động `demo` đều khớp chặt với yêu cầu và tiêu chí đánh giá của Lecture 12.
