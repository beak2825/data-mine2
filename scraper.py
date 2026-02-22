import requests
from bs4 import BeautifulSoup
from urllib.parse import urlparse, urljoin
import os
import datetime
import json
import csv
import argparse
import time
import threading
import queue as Queue
import hashlib
from collections import Counter, defaultdict

# ────────────────────────────────────────────────
# Configurable
# ────────────────────────────────────────────────
URL_TAGS = {
    'a': 'href',
    'img': 'src',
    'script': 'src',
    'link': 'href',
}

SEEDS = [
    'https://en.wikipedia.org/wiki/Robert_II_of_Scotland',
]

MAX_THREADS = 5
RATE_LIMIT_SLEEP = 1.0  # seconds between requests per thread

# ────────────────────────────────────────────────

def get_base_domain(netloc):
    parts = netloc.lower().split('.')
    if len(parts) >= 2:
        return '.'.join(parts[-2:])
    return netloc

def save_state(seen, queue_list):
    with open('state.json', 'w') as sf:
        json.dump({'queue': queue_list, 'seen': list(seen)}, sf)

def save_found_json(found_dict):
    with open('found_links.json', 'w') as jf:
        json.dump(
            {k: {'count': v['count'], 'urls': list(v['urls'])} for k, v in found_dict.items()},
            jf,
            indent=4
        )

def progress_printer(stats, stop_event, lock):
    """Print stats every ~5 seconds"""
    while not stop_event.is_set():
        time.sleep(5)
        with lock:
            files = stats['files_downloaded']
            mb = stats['bytes_downloaded'] / (1024 * 1024)
            codes = stats['status_codes']
            code_str = ", ".join(f"{k}: {v}" for k, v in sorted(codes.items()) if v > 0)
            print(f"[Progress] Files: {files} | MB: {mb:.2f} | Codes: {code_str}")

def worker(task_queue, seen, found_dict, mod_dict, failed_429, stats, lock, log_lock, csv_lock, stop_event):
    while not stop_event.is_set():
        try:
            url = task_queue.get(timeout=1)
        except Queue.Empty:
            break

        with log_lock:
            with open('links_tried.log', 'a') as f:
                f.write(url + '\n')

        headers = {'User-Agent': 'MyScraper/1.0 (polite archival bot)'}
        last_mod_for_cond = None
        with lock:
            if url in mod_dict and mod_dict[url]:
                last_mod_for_cond = mod_dict[url]

        if last_mod_for_cond:
            headers['If-Modified-Since'] = last_mod_for_cond

        start_time = time.time()
        try:
            response = requests.get(url, headers=headers, allow_redirects=True, timeout=30)

            elapsed_sec = response.elapsed.total_seconds()
            ttfb_approx = elapsed_sec  # fallback; improve later if needed

            with log_lock:
                with open('requests.log', 'a') as f:
                    f.write(f"GET {url}\n")

                with open('responses.log', 'a') as f:
                    f.write(f"{url} {response.status_code} {response.reason}\n{str(response.headers)}\n\n")

            # Log redirect chain if any
            if response.history:
                chain = " → ".join(str(r.status_code) for r in response.history) + f" → {response.status_code}"
                history_urls = [r.url for r in response.history]
                with log_lock:
                    with open('redirect_chains.log', 'a') as rf:
                        rf.write(f"url: {url}\n")
                        rf.write(f"final_url: {response.url}\n")
                        rf.write(f"status_codes: {chain}\n")
                        rf.write(f"history: {history_urls}\n\n")

            if response.status_code == 304:
                continue

            if response.status_code == 429:
                with lock:
                    failed_429.append(url)
                continue

            if not response.ok:
                with lock:
                    stats['status_codes'][response.status_code] += 1
                continue

            # Update stats
            content = response.content
            bytes_written = len(content)
            with lock:
                stats['bytes_downloaded'] += bytes_written
                stats['files_downloaded'] += 1
                stats['status_codes'][response.status_code] += 1

            last_mod = response.headers.get('Last-Modified', '')
            cont_len_header = response.headers.get('Content-Length', '')
            cont_len = len(content) if not cont_len_header else int(cont_len_header)
            cont_type = response.headers.get('Content-Type', '')
            cont_enc = response.headers.get('Content-Encoding', '')
            cache_ctrl = response.headers.get('Cache-Control', '')
            date_hdr = response.headers.get('Date', '')

            file_hash = hashlib.sha256(content).hexdigest()

            with lock:
                mod_dict[url] = last_mod

            with csv_lock:
                # urls_data.csv
                with open('urls_data.csv', 'a', newline='', encoding='utf-8') as uf:
                    writer = csv.writer(uf)
                    writer.writerow([
                        url,
                        last_mod,
                        date_hdr,
                        cont_len,
                        file_hash,
                        cont_type,
                        cont_enc,
                        cache_ctrl,
                        f"{ttfb_approx:.4f}",
                        f"{elapsed_sec:.4f}"
                    ])

                # links_modified.csv (keep old one too)
                with open('links_modified.csv', 'a', newline='') as cf:
                    writer = csv.writer(cf)
                    writer.writerow([url, last_mod, cont_len])

                # hashes.csv
                with open('hashes.csv', 'a', newline='') as hf:
                    writer = csv.writer(hf)
                    writer.writerow([url, file_hash])

            # Save file
            parsed_url = urlparse(response.url)  # use final URL after redirects
            netloc = parsed_url.netloc
            path = parsed_url.path
            if parsed_url.query:
                path += '?' + parsed_url.query

            base_domain = get_base_domain(netloc)
            save_path = path.lstrip('/')
            if cont_type.startswith('text/html') and not save_path.lower().endswith(('.html', '.htm')):
                if save_path and not save_path.endswith('/'):
                    save_path += '.html'
                else:
                    save_path += 'index.html'

            save_dir = os.path.join(base_domain, netloc, os.path.dirname(save_path))
            os.makedirs(save_dir, exist_ok=True)
            full_save_path = os.path.join(save_dir, os.path.basename(save_path) or 'index.html')

            with open(full_save_path, 'wb') as f:
                f.write(content)

            if last_mod:
                try:
                    dt = datetime.datetime.strptime(last_mod, "%a, %d %b %Y %H:%M:%S %Z")
                    ts = dt.timestamp()
                    os.utime(full_save_path, (ts, ts))
                except:
                    pass

            # Parse links if HTML
            if 'text/html' in cont_type:
                soup = BeautifulSoup(response.text, 'html.parser')
                for tag_name, attr in URL_TAGS.items():
                    for tag in soup.find_all(tag_name):
                        link = tag.get(attr)
                        if link:
                            abs_link = urljoin(response.url, link)
                            parsed_link = urlparse(abs_link)
                            if parsed_link.scheme in ('http', 'https'):
                                with lock:
                                    if abs_link not in found_dict:
                                        found_dict[abs_link] = {'count': 0, 'urls': set()}
                                    if url not in found_dict[abs_link]['urls']:
                                        found_dict[abs_link]['urls'].add(url)
                                        found_dict[abs_link]['count'] += 1

                                    if abs_link not in seen:
                                        seen.add(abs_link)
                                        task_queue.put(abs_link)

                save_found_json(found_dict)

            # Checkpoint state
            with lock:
                queue_list = []
                while True:
                    try:
                        queue_list.append(task_queue.get_nowait())
                    except Queue.Empty:
                        break
                for item in queue_list:
                    task_queue.put(item)  # put back
                save_state(seen, queue_list)

        except Exception as e:
            # Log error optionally
            pass

        time.sleep(RATE_LIMIT_SLEEP)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--resume', action='store_true')
    parser.add_argument('--retry-429', action='store_true')
    args = parser.parse_args()

    # CSV setup
    csv_files = {
        'urls_data.csv': ['url', 'last_modified', 'date', 'content_length', 'hash',
                          'content_type', 'content_encoding', 'cache_control',
                          'ttfb_sec', 'elapsed_sec'],
        'links_modified.csv': ['url', 'last_modified', 'content_length'],
        'hashes.csv': ['url', 'hash']
    }
    for fname, headers in csv_files.items():
        if not os.path.exists(fname) or os.path.getsize(fname) == 0:
            with open(fname, 'w', newline='', encoding='utf-8') as f:
                writer = csv.writer(f)
                writer.writerow(headers)

    for log in ['requests.log', 'responses.log', 'links_tried.log', 'redirect_chains.log', '429.log']:
        if not os.path.exists(log):
            open(log, 'w').close()

    mod_dict = {}
    if os.path.exists('links_modified.csv'):
        with open('links_modified.csv', 'r', encoding='utf-8') as cf:
            reader = csv.DictReader(cf)
            for row in reader:
                mod_dict[row['url']] = row['last_modified']

    task_queue = Queue.Queue()
    seen = set()
    found_dict = {}
    failed_429 = []
    stats = {
        'files_downloaded': 0,
        'bytes_downloaded': 0,
        'status_codes': Counter()
    }
    lock = threading.Lock()
    log_lock = threading.Lock()
    csv_lock = threading.Lock()
    stop_event = threading.Event()

    # Progress thread
    progress_thread = threading.Thread(
        target=progress_printer,
        args=(stats, stop_event, lock),
        daemon=True
    )
    progress_thread.start()

    if args.resume:
        if os.path.exists('state.json'):
            with open('state.json', 'r') as sf:
                state = json.load(sf)
                for q in state['queue']:
                    task_queue.put(q)
                seen = set(state.get('seen', []))
        if os.path.exists('found_links.json'):
            with open('found_links.json', 'r') as jf:
                fd = json.load(jf)
                found_dict = {k: {'count': v['count'], 'urls': set(v['urls'])} for k, v in fd.items()}
    elif args.retry_429:
        if os.path.exists('429.log'):
            with open('429.log', 'r') as f:
                for line in f:
                    u = line.strip()
                    if u:
                        task_queue.put(u)
                        seen.add(u)
    else:
        for s in SEEDS:
            if s not in seen:
                seen.add(s)
                task_queue.put(s)

    threads = []
    for _ in range(MAX_THREADS):
        t = threading.Thread(
            target=worker,
            args=(task_queue, seen, found_dict, mod_dict, failed_429,
                  stats, lock, log_lock, csv_lock, stop_event)
        )
        t.start()
        threads.append(t)

    try:
        for t in threads:
            t.join()
    except KeyboardInterrupt:
        print("\nInterrupted. Saving state...")
    finally:
        stop_event.set()
        progress_thread.join(timeout=2)

        with lock:
            queue_list = []
            while True:
                try:
                    queue_list.append(task_queue.get_nowait())
                except Queue.Empty:
                    break
            for item in queue_list:
                task_queue.put(item)
            save_state(seen, queue_list)
            save_found_json(found_dict)

        # 429 log
        mode = 'w' if args.retry_429 else 'a'
        with open('429.log', mode) as f:
            for u in failed_429:
                f.write(u + '\n')

if __name__ == "__main__":
    main()