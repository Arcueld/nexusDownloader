# NexusDownloader

Nexus maven私服内容批量下载

## 使用方法

1. 编辑 `down.py` 设置配置：
   ```python
   BASE_URL = "http://your-nexus-server/repository/path/"
   SAVE_DIR = r"C:\path\to\save\directory"
   MAX_WORKERS = 8  # 并发线程数
   ```

2. 运行


