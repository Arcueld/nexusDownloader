import os
import re
import requests
from urllib.parse import urljoin, urlparse, unquote
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
from queue import Queue

BASE_URL = "http://xxx.xxx.xxx.xxx/service/rest/repository/browse/xxx"  
SAVE_DIR = r""  
MAX_WORKERS = 8  # 最大并发线程数
DOWNLOAD_TIMEOUT = 60  

session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0 (sync-nexus-script)"})

_base_parsed = urlparse(BASE_URL)
BASE_PATH = _base_parsed.path.rstrip("/")  

download_queue = Queue()  
download_stats = {
    'total': 0,
    'completed': 0,
    'skipped': 0,
    'failed': 0
}
stats_lock = threading.Lock()  


def get_links_from_index(html_text):
    """从html提取超链接"""
    return re.findall(r'<a\s+[^>]*href=["\']([^"\']+)["\']', html_text, flags=re.IGNORECASE)


def make_local_path_from_url(remote_url):
    p = urlparse(remote_url)
    remote_path = unquote(p.path)
    if BASE_PATH and remote_path.startswith(BASE_PATH):
        relative = remote_path[len(BASE_PATH):]
    else:
        relative = remote_path.lstrip("/")
    relative = relative.lstrip("/")
    parts = [part for part in relative.split("/") if part and part != ".."]
    local_path = os.path.join(SAVE_DIR, *parts) if parts else SAVE_DIR
    return local_path


def detect_latest_version_dirs(dir_links):
    pattern = re.compile(r'^(\d+\.\d+\.\d+)-.*-(\d+)$')
    groups = {}
    others = []

    for orig in dir_links:
        name = orig.rstrip("/")
        m = pattern.match(name)
        if m:
            prefix = m.group(1)   
            tail = int(m.group(2)) 
            groups.setdefault(prefix, []).append((tail, orig))
        else:
            others.append(orig)

    result = []
    for prefix, versions in groups.items():
        latest = max(versions, key=lambda x: x[0])[1]
        result.append(latest)
    result.extend(others)
    return result


def parse_index(url, file_list=None):
    try:
        resp = session.get(url, timeout=20)
        resp.raise_for_status()
    except:
        return

    links = get_links_from_index(resp.text)
    if not links:
        return

    dir_links = [l for l in links if l.endswith("/")]
    file_links = [l for l in links if not l.endswith("/")]
    dir_links = detect_latest_version_dirs(dir_links)

    for link in dir_links + file_links:
        if link in ("../", "./"):
            continue
        remote = urljoin(url, link)
        local_path = make_local_path_from_url(remote)

        parsed_link = urlparse(remote)
        if remote.endswith("/") or parsed_link.path.endswith("/"):
            try:
                os.makedirs(local_path, exist_ok=True)
            except:
                continue
            parse_index(remote, file_list)
        else:
            if file_list is not None:
                file_list.append((remote, local_path))
            else:
                download_file(remote, local_path)


def update_stats(status):
    with stats_lock:
        download_stats[status] += 1
        total = download_stats['total']
        completed = download_stats['completed']
        skipped = download_stats['skipped']
        failed = download_stats['failed']
        print(f"[Progress] Total:{total} Completed:{completed} Skipped:{skipped} Failed:{failed}")


def download_file(url, local_path):
    try:
        if os.path.exists(local_path):
            update_stats('skipped')
            return True
            
        os.makedirs(os.path.dirname(local_path), exist_ok=True)
        
        thread_session = requests.Session()
        thread_session.headers.update({"User-Agent": "Mozilla/5.0 (sync-nexus-script)"})
        
        with thread_session.get(url, stream=True, timeout=DOWNLOAD_TIMEOUT) as r:
            r.raise_for_status()
            with open(local_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)
        
        update_stats('completed')
        return True
        
    except:
        update_stats('failed')
        return False


def download_worker():
    while True:
        try:
            task = download_queue.get(timeout=1)
            if task is None:
                break
            url, local_path = task
            download_file(url, local_path)
            download_queue.task_done()
        except:
            break


def start_multithread_download():
    print(f"[+] Starting multithread download with {MAX_WORKERS} threads")
    
    file_list = []
    parse_index(BASE_URL, file_list)
    
    if not file_list:
        print("[!] No files found to download")
        return
    
    with stats_lock:
        download_stats['total'] = len(file_list)
    
    print(f"[+] Found {len(file_list)} files to download")
    start_time = time.time()
    
    threads = []
    for _ in range(MAX_WORKERS):
        t = threading.Thread(target=download_worker, daemon=True)
        t.start()
        threads.append(t)
    
    for url, local_path in file_list:
        download_queue.put((url, local_path))
    
    download_queue.join()
    
    for _ in range(MAX_WORKERS):
        download_queue.put(None)
    
    for t in threads:
        t.join()
    
    end_time = time.time()
    duration = end_time - start_time
    
    print(f"\n[+] Download completed!")
    print(f"[+] Total time: {duration:.2f} seconds")
    print(f"[+] Total: {download_stats['total']} files")
    print(f"[+] Completed: {download_stats['completed']} files")
    print(f"[+] Skipped: {download_stats['skipped']} files")
    print(f"[+] Failed: {download_stats['failed']} files")
    if download_stats['completed'] > 0:
        print(f"[+] Average speed: {download_stats['completed']/duration:.2f} files/sec")






os.makedirs(SAVE_DIR, exist_ok=True)
start_multithread_download()
