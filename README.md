# Distributed File System (NFS / HDFS Protocol) Simulator

## (A) Thông tin Trường, Môn học & Sinh viên

| Thông tin | Chi tiết |
| :--- | :--- |
| **Trường / Khoa** | Khoa Công nghệ Thông tin 2 — Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| **Môn học phần** | `INT1405` — Các Hệ thống Phân tán (Distributed Systems) |
| **Nhóm bài tập** | Nhóm 1 — Bài điểm danh (Attendance Labs) |
| **Chương / Bài giảng** | Lecture 12 — Distributed File Systems (Slides 38–39) |
| **Sinh viên thực hiện** | **Lê Vũ Hảo** |
| **Mã sinh viên** | `N23DCCN154` |
| **Email trường** | `n23dccn154@student.ptithcm.edu.vn` |
| **Giảng viên hướng dẫn** | TS. Lê Hà Thanh (`lehathanh@ptithcm.edu.vn`) |

---

## (B) Mô tả bài tập, Hướng dẫn cài đặt & Minh chứng thực thi

### 1. Mô tả bài tập theo yêu cầu môn học
Xây dựng bộ mô phỏng Hệ thống Tệp Phân tán kết hợp **Sun NFS** (VFS Metadata & Close-to-Open Caching) và **Apache HDFS** (Chia khối & Nhân bản 2x) với 1 Server và 3 Client giao tiếp qua **TCP Sockets**:
- Sinh định danh tệp mờ (**Opaque File Handle**) và bảng tra cứu VFS.
- Đệm phía Client theo ngữ nghĩa **Close-to-Open**: `write()` ghi đệm cục bộ và chỉ đẩy lên server khi `close()`, kết hợp kiểm định TTL của `mtime` khi `read()`.
- Chia tệp thành các chunk nhân bản `2x` trên các thư mục `DataNode_1..3` và tự động tái nhân bản khi một DataNode gặp sự cố.

**Tiêu chí đánh giá (Rubric):**
- NFS File Handle & RPC VFS Lookup Implementation (30%)
- Close-to-Open Caching & TTL Attribute Validation (30%)
- HDFS Chunk Slicing & Replication Recovery (25%)
- Code Quality, Documentation & Design Report (15%)

### 2. Cấu trúc thư mục dự án
- `server.py`: `DFSServer`, `VFSMetadataManager` (NFS File Handles, mtime) và `HDFSStorageManager` (chunk 2x replication & recovery).
- `client.py`: `DFSClient` thực thi `LOOKUP`, `OPEN`, `READ` (TTL `mtime` validation), `WRITE` (dirty buffer) và `CLOSE` (flush).
- `simulate.py`: Kịch bản mô phỏng tự động toàn bộ quy trình 3 client.
- `run_server.bat`, `run_client.bat`, `run_simulation.bat`: Script chạy nhanh trên Windows.
- `output/run_output.txt`: Kết quả chạy thực nghiệm.
- `screenshots/demo_output.png`: Ảnh chụp màn hình kết quả chạy.
- `docs/Bao_Cao_Lab12_Distributed_File_System_DFS.docx`: Báo cáo thiết kế và thực nghiệm DFS.

### 3. Môi trường & Hướng dẫn cài đặt
- **Công nghệ sử dụng:** Python 3.8+ (thư viện chuẩn `socket`, `threading`, `json`, `os`, `shutil`, `hashlib`).
- **Cài đặt phụ thuộc:**
Không cần cài đặt thư viện ngoài.

### 4. Cách thực thi (chạy) chương trình
```bash
# 1. Chạy mô phỏng toàn trình NFS Close-to-Open + HDFS Re-replication (Slide 39)
python simulate.py

# 2. Hoặc chạy tách tiến trình Server và Client CLI tương tác
python server.py --port 8888
python client.py --id CLIENT_1 --port 8888
```

### 5. Ảnh chụp màn hình kết quả chạy chương trình
![Kết quả chạy chương trình Lab 12](screenshots/demo_output.png)

- Log đầy đủ của lần chạy kiểm thử gần nhất được lưu tại: [`output/run_output.txt`](output/run_output.txt)
- Báo cáo chi tiết định dạng Word đính kèm tại: [`docs/Bao_Cao_Lab12_Distributed_File_System_DFS.docx`](docs/Bao_Cao_Lab12_Distributed_File_System_DFS.docx)
