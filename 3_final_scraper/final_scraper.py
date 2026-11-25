#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
     ⚡ DRAMACAFE ULTIMATE EXTRACTOR PRO  |  DEVELOPER: MOSTAFA EMAD ⚡
================================================================================
Version: 4.1.0 (Category Taxonomy & Episode Duration Edition)
Lead Developer: Mostafa Emad
Description:
    High-throughput, multi-threaded streaming scraper for DramaCafe catalog.
    Features automated Category-based folder organization, Episode duration extraction,
    real-time per-thread monitoring dashboard, live progress tracking,
    smart resume engine, robust error handling, and clean JSON export.
================================================================================
"""

import os
import sys
import re
import json
import time
import signal
import logging
import argparse
import threading
import urllib.parse
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

import requests
from rich.console import Console, Group
from rich.panel import Panel
from rich.table import Table
from rich.progress import (
    Progress,
    SpinnerColumn,
    BarColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
    MofNCompleteColumn
)
from rich.live import Live
from rich.prompt import Prompt, IntPrompt, Confirm
from rich.align import Align
from rich.text import Text

# ==================== Paths & System Constants ====================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DOWNLOADS_DIR = os.path.join(BASE_DIR, "series_download")
SITEMAP_FILE = os.path.join(BASE_DIR, "sitemap.json")
LOG_FILE = os.path.join(BASE_DIR, "scraper.log")
PROGRESS_FILE = os.path.join(BASE_DIR, "progress.json")
REPORT_FILE = os.path.join(BASE_DIR, "session_report.json")

BASE_DOMAIN = "https://ddramacafe-tv.mom"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
    "Referer": "https://ddramacafe-tv.mom/"
}

# Default Thread Settings
DEFAULT_SERIES_WORKERS = 10
DEFAULT_EMBED_WORKERS = 10

os.makedirs(DOWNLOADS_DIR, exist_ok=True)
console = Console()

# Configure Logging
file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
file_handler.setLevel(logging.DEBUG)
file_formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] [%(threadName)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
file_handler.setFormatter(file_formatter)

logger = logging.getLogger("DramaCafePro")
logger.setLevel(logging.DEBUG)
logger.addHandler(file_handler)

# Graceful termination control
IS_TERMINATING = False

def handle_interrupt(sig, frame):
    global IS_TERMINATING
    IS_TERMINATING = True
    console.print("\n[bold yellow]⚠️ Interrupt received (Ctrl+C). Finishing active threads and saving state safely...[/bold yellow]")
    logger.warning("Interrupted by user. Cleaning up...")

signal.signal(signal.SIGINT, handle_interrupt)
signal.signal(signal.SIGTERM, handle_interrupt)


# ==================== Progress & State Tracking ====================
class ProgressTracker:
    def __init__(self, filepath: str):
        self.filepath = filepath
        self.lock = Lock()
        self.data = self._load()

    def _load(self) -> dict:
        if os.path.exists(self.filepath):
            try:
                with open(self.filepath, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception as e:
                logger.error(f"Error reading progress file: {e}")
        return {
            "developer": "Mostafa Emad",
            "tool_name": "DramaCafe Pro Extractor",
            "completed_series": {},
            "failed_series": {},
            "last_updated": None,
            "total_episodes_saved": 0
        }

    def save(self):
        with self.lock:
            self.data["last_updated"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            try:
                with open(self.filepath, "w", encoding="utf-8") as f:
                    json.dump(self.data, f, ensure_ascii=False, indent=2)
            except Exception as e:
                logger.error(f"Error writing progress file: {e}")

    def mark_completed(self, slug: str, series_name: str, episode_count: int, seasons_count: int, category: str = ""):
        with self.lock:
            self.data["completed_series"][slug] = {
                "name": series_name,
                "category": category,
                "episodes": episode_count,
                "seasons": seasons_count,
                "completed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }
            if slug in self.data["failed_series"]:
                del self.data["failed_series"][slug]
            self.data["total_episodes_saved"] = sum(
                item.get("episodes", 0) for item in self.data["completed_series"].values()
            )
        self.save()

    def mark_failed(self, slug: str, series_name: str, error_msg: str):
        with self.lock:
            self.data["failed_series"][slug] = {
                "name": series_name,
                "error": error_msg,
                "failed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            }
        self.save()

    def is_completed(self, slug: str) -> bool:
        with self.lock:
            return slug in self.data["completed_series"]


tracker = ProgressTracker(PROGRESS_FILE)


# ==================== Live Multi-Thread Worker Monitor ====================
class WorkerState:
    def __init__(self, worker_id: int):
        self.worker_id = worker_id
        self.series_name = "[dim]Idle (Waiting for job)[/dim]"
        self.status = "IDLE"
        self.status_color = "dim"
        self.current_ep = 0
        self.total_eps = 0
        self.details = "Ready"
        self.updated_at = time.time()

    def progress_bar(self, width: int = 14) -> str:
        if self.total_eps <= 0:
            if self.status == "IDLE":
                return "[dim]──────────────[/dim]"
            return "[cyan]⠋ Working...  [/cyan]"
        pct = min(1.0, max(0.0, self.current_ep / self.total_eps))
        filled = int(width * pct)
        empty = width - filled
        bar = f"[bold green]{'━' * filled}[/bold green][dim]{'━' * empty}[/dim]"
        return f"{bar} {int(pct * 100):>3}%"


class LiveDashboardManager:
    def __init__(self, num_workers: int, total_items: int):
        self.num_workers = num_workers
        self.total_items = total_items
        self.workers = {i: WorkerState(i) for i in range(1, num_workers + 1)}
        self.lock = Lock()
        self.activity_log = []
        self.completed_series = 0
        self.skipped_series = 0
        self.failed_series = 0
        self.total_episodes = 0
        self.start_time = time.time()

    def update_worker(self, worker_id: int, series_name: str = None, status: str = None, 
                      status_color: str = "cyan", current_ep: int = None, total_eps: int = None, 
                      details: str = None):
        with self.lock:
            w = self.workers.get(worker_id)
            if not w:
                return
            if series_name is not None:
                w.series_name = series_name
            if status is not None:
                w.status = status
                w.status_color = status_color
            if current_ep is not None:
                w.current_ep = current_ep
            if total_eps is not None:
                w.total_eps = total_eps
            if details is not None:
                w.details = details
            w.updated_at = time.time()

    def set_worker_idle(self, worker_id: int):
        with self.lock:
            w = self.workers.get(worker_id)
            if w:
                w.series_name = "[dim]Idle (Waiting for job)[/dim]"
                w.status = "IDLE"
                w.status_color = "dim"
                w.current_ep = 0
                w.total_eps = 0
                w.details = "Ready"

    def add_log(self, text: str):
        with self.lock:
            t_str = datetime.now().strftime("%H:%M:%S")
            self.activity_log.append(f"[{t_str}] {text}")
            if len(self.activity_log) > 5:
                self.activity_log.pop(0)

    def increment_success(self, ep_count: int):
        with self.lock:
            self.completed_series += 1
            self.total_episodes += ep_count

    def increment_skipped(self):
        with self.lock:
            self.skipped_series += 1

    def increment_failed(self):
        with self.lock:
            self.failed_series += 1

    def render(self) -> Group:
        with self.lock:
            now = time.time()
            elapsed = max(0.1, now - self.start_time)
            processed = self.completed_series + self.skipped_series + self.failed_series
            overall_pct = (processed / self.total_items) if self.total_items > 0 else 0
            
            eps_per_sec = self.total_episodes / elapsed
            series_per_min = (processed / elapsed) * 60
            
            remaining = max(0, self.total_items - processed)
            eta_seconds = (remaining / (processed / elapsed)) if processed > 0 else 0
            eta_str = str(timedelta(seconds=int(eta_seconds))) if eta_seconds > 0 else "--:--:--"

            # 1. Header
            header_table = Table(show_header=False, expand=True, box=None, padding=(0, 1))
            header_table.add_column("Left", justify="left")
            header_table.add_column("Right", justify="right")
            header_table.add_row(
                "[bold cyan]⚡ DRAMACAFE ULTIMATE EXTRACTOR PRO v4.1[/bold cyan]",
                "[bold white]Developed by: [bold yellow]Mostafa Emad[/bold yellow][/bold white]"
            )

            # 2. Master Metrics
            bar_len = 36
            filled_len = int(bar_len * overall_pct)
            master_bar = f"[bold green]{'━' * filled_len}[/bold green][dim]{'━' * (bar_len - filled_len)}[/dim]"

            stats_table = Table(show_header=False, expand=True, box=None, padding=(0, 1))
            stats_table.add_column("Col1", ratio=3)
            stats_table.add_column("Col2", ratio=2)
            stats_table.add_column("Col3", ratio=2)

            stats_table.add_row(
                f"[bold white]Progress:[/bold white] {master_bar} [bold yellow]{overall_pct*100:>5.1f}%[/bold yellow] ([bold cyan]{processed:,}[/bold cyan]/{self.total_items:,})",
                f"[bold white]Speed:[/bold white] [bold green]{eps_per_sec:.1f} eps/s[/bold green] ({series_per_min:.1f} series/m)",
                f"[bold white]Time:[/bold white] [cyan]{str(timedelta(seconds=int(elapsed)))}[/cyan] • ETA: [yellow]{eta_str}[/yellow]"
            )
            stats_table.add_row(
                f"[bold white]Saved Episodes:[/bold white] [bold green]{self.total_episodes:,}[/bold green]",
                f"[bold white]Completed:[/bold white] [green]{self.completed_series:,}[/green] • Skipped: [yellow]{self.skipped_series:,}[/yellow]",
                f"[bold white]Errors:[/bold white] [bold red]{self.failed_series}[/bold red] • Active Threads: [bold cyan]{self.num_workers}[/bold cyan]"
            )

            metrics_panel = Panel(
                stats_table,
                title="[bold green]📊 Live Engine Metrics & Master Progress[/bold green]",
                border_style="cyan"
            )

            # 3. Active Threads Table
            threads_table = Table(expand=True, border_style="blue", show_edge=True, padding=(0, 1))
            threads_table.add_column("Thread", justify="center", style="bold yellow", width=10)
            threads_table.add_column("Target Series", justify="left", style="bold white", ratio=4)
            threads_table.add_column("Phase / Status", justify="center", width=18)
            threads_table.add_column("Thread Progress", justify="center", width=22)
            threads_table.add_column("Real-time Details", justify="left", style="dim", ratio=3)

            for w_id in sorted(self.workers.keys()):
                w = self.workers[w_id]
                status_styled = f"[{w.status_color}]{w.status}[/{w.status_color}]"
                clean_name = w.series_name
                if len(clean_name) > 34:
                    clean_name = clean_name[:31] + "..."
                threads_table.add_row(
                    f"⚡ Worker #{w_id:02d}",
                    clean_name,
                    status_styled,
                    w.progress_bar(12),
                    w.details
                )

            threads_panel = Panel(
                threads_table,
                title=f"[bold yellow]🧵 Active Multi-Threaded Workers ({self.num_workers} Concurrent Slots)[/bold yellow]",
                border_style="blue"
            )

            # 4. Activity Log Ticker
            log_lines = self.activity_log if self.activity_log else ["[dim]Engine initialized. Waiting for tasks...[/dim]"]
            log_content = "\n".join(log_lines)
            log_panel = Panel(
                log_content,
                title="[bold magenta]📜 Live Activity Feed[/bold magenta]",
                border_style="magenta",
                height=7
            )

            return Group(
                Panel(header_table, style="bold cyan", border_style="cyan"),
                metrics_panel,
                threads_panel,
                log_panel
            )


# ==================== Utility Functions ====================
def sanitize_folder_name(name: str) -> str:
    """Sanitize directory names across all operating systems."""
    clean = re.sub(r'[\\/*?:"<>|]', "", name)
    clean = re.sub(r'\s+', " ", clean).strip()
    return clean or "unnamed_series"


def normalize_season_name(season_raw: str, idx: int) -> str:
    """Normalize season names to Season X format."""
    num_m = re.search(r'\d+', season_raw)
    if num_m:
        return f"Season {num_m.group(0)}"
    return f"Season {idx}"


def extract_episode_number(title: str, fallback_idx: int) -> int:
    """Extract episode number from Arabic or numeric episode titles."""
    arabic_numbers_map = {
        "الاولى": 1, "الأولى": 1, "الاول": 1, "الأول": 1,
        "الثانية": 2, "الثاني": 2,
        "الثالثة": 3, "الثالث": 3,
        "الرابعة": 4, "الرابع": 4,
        "الخامسة": 5, "الخامس": 5,
        "السادسة": 6, "السادس": 6,
        "السابعة": 7, "السابع": 7,
        "الثامنة": 8, "الثامن": 8,
        "التاسعة": 9, "التاسع": 9,
        "العاشرة": 10, "العاشر": 10,
        "الحادية عشرة": 11, "الحادي عشر": 11,
        "الثانية عشرة": 12, "الثاني عشر": 12,
        "الثالثة عشرة": 13, "الثالث عشر": 13,
        "الرابعة عشرة": 14, "الرابع عشر": 14,
        "الخامسة عشرة": 15, "الخامس عشر": 15,
        "السادسة عشرة": 16, "السادس عشر": 16,
        "السابعة عشرة": 17, "السابع عشر": 17,
        "الثامنة عشرة": 18, "الثامن عشر": 18,
        "التاسعة عشرة": 19, "التاسع عشر": 19,
        "العشرون": 20, "العشرين": 20,
        "الثلاثون": 30, "الثلاثين": 30
    }

    m = re.search(r'(?:الحلقة|حلقة|ep|episode)\s*(\d+)', title, re.IGNORECASE)
    if m:
        try:
            return int(m.group(1))
        except ValueError:
            pass

    for word, num in arabic_numbers_map.items():
        if word in title:
            return num

    nums = re.findall(r'\d+', title)
    if nums:
        return int(nums[-1])

    return fallback_idx


def check_existing_series_on_disk(folder_name: str) -> tuple[bool, int, int]:
    """
    Search for completed series across all category subfolders and root DOWNLOADS_DIR.
    Returns: (is_completed, total_episodes, seasons_count)
    """
    candidates = [os.path.join(DOWNLOADS_DIR, folder_name)]
    try:
        for entry in os.listdir(DOWNLOADS_DIR):
            cat_dir = os.path.join(DOWNLOADS_DIR, entry)
            if os.path.isdir(cat_dir):
                candidates.append(os.path.join(cat_dir, folder_name))
    except Exception:
        pass

    for s_path in candidates:
        if not os.path.exists(s_path):
            continue

        # Check Multi-season
        for s1_name in ["Season 1", "الموسم 1"]:
            s1_info = os.path.join(s_path, s1_name, "info.json")
            if os.path.exists(s1_info) and os.path.getsize(s1_info) > 10:
                try:
                    with open(s1_info, "r", encoding="utf-8") as f:
                        c1 = json.load(f)
                        if c1.get("episodes") and len(c1["episodes"]) > 0:
                            if "servers" in c1["episodes"][0]:
                                return True, len(c1["episodes"]), 2
                except Exception:
                    pass

        # Check Single season
        info_path = os.path.join(s_path, "info.json")
        cover_path = os.path.join(s_path, "cover.jpg")
        if os.path.exists(info_path) and os.path.getsize(info_path) > 10 and os.path.exists(cover_path):
            try:
                with open(info_path, "r", encoding="utf-8") as f:
                    c = json.load(f)
                    if c.get("episodes") and len(c["episodes"]) > 0:
                        if "servers" in c["episodes"][0]:
                            return True, len(c["episodes"]), 1
            except Exception:
                pass

    return False, 0, 0


# ==================== Video Embed Servers & Metadata Extraction ====================
def fetch_episode_details(session: requests.Session, vid: str) -> dict:
    """
    Fetch play.php?vid=... and extract streaming servers, duration, and category.
    Returns: {"servers": dict, "duration": str, "category": str}
    """
    play_url = f"{BASE_DOMAIN}/play.php?vid={vid}"
    servers = {}
    duration = ""
    category = ""

    for attempt in range(3):
        try:
            res = session.get(play_url, headers=HEADERS, timeout=12)
            if res.status_code == 200:
                html = res.text

                # 1. Extract Embed Servers
                items = re.findall(r'<li[^>]*data-embed-url=[\"\']([^\"\']+)[\"\'][^>]*>(.*?)</li>', html, re.DOTALL)
                for embed_url, inner in items:
                    name_m = re.search(r'<strong[^>]*>([^<]+)</strong>', inner)
                    server_name = name_m.group(1).strip() if name_m else "Unknown"

                    clean_url = embed_url.strip()
                    if clean_url.startswith("//"):
                        clean_url = "https:" + clean_url
                    elif clean_url.startswith("/"):
                        clean_url = urllib.parse.urljoin(BASE_DOMAIN, clean_url)

                    servers[server_name] = clean_url

                # 2. Extract Category (القسم)
                cat_m = re.search(r'<span>\s*القسم\s*:\s*</span>\s*<span>\s*<a[^>]*>([^<]+)</a>', html)
                if cat_m:
                    category = cat_m.group(1).strip()

                # 3. Extract Duration (مدة العرض)
                dur_m = re.search(r'<span>\s*مدة\s*العرض\s*:\s*</span>\s*<span>([^<]+)</span>', html)
                if dur_m:
                    duration = dur_m.group(1).strip()

                break
            time.sleep(0.5)
        except Exception as e:
            logger.debug(f"Attempt {attempt+1} failed for {play_url}: {e}")
            time.sleep(1)

    return {"servers": servers, "duration": duration, "category": category}


def populate_episodes_servers(session: requests.Session, episodes: list, embed_workers: int, 
                              worker_id: int, dashboard: LiveDashboardManager, series_name: str) -> tuple:
    """
    Populate streaming servers and duration for episodes in parallel.
    Returns: (episodes_list, detected_category)
    """
    completed_count = 0
    total_eps = len(episodes)
    lock = Lock()
    detected_category = ""

    def _worker(ep):
        nonlocal completed_count, detected_category
        vid = ep.get("vid") or ep["url"].split("vid=")[-1]
        ep_data = fetch_episode_details(session, vid)

        ep["duration"] = ep_data.get("duration", "")
        ep["servers"] = ep_data.get("servers", {})
        ep.pop("vid", None)

        with lock:
            completed_count += 1
            cur = completed_count
            if not detected_category and ep_data.get("category"):
                detected_category = ep_data["category"]
        
        server_names = list(ep["servers"].keys())[:3]
        s_str = ", ".join(server_names) if server_names else "No servers"
        dur_str = f" [{ep['duration']}]" if ep.get("duration") else ""
        dashboard.update_worker(
            worker_id=worker_id,
            series_name=series_name,
            status="SCRAPING SERVERS",
            status_color="bold yellow",
            current_ep=cur,
            total_eps=total_eps,
            details=f"Ep {cur}/{total_eps}{dur_str} ({s_str})"
        )
        return ep

    with ThreadPoolExecutor(max_workers=min(embed_workers, max(1, total_eps))) as ex:
        episodes = list(ex.map(_worker, episodes))

    return episodes, detected_category


# ==================== Core Series Scraper ====================
def fetch_series_details_monitored(session: requests.Session, series_item: dict, 
                                   embed_workers: int, dashboard: LiveDashboardManager) -> dict:
    """
    Scrape all details for a series with Category-based folder organization,
    Episode duration extraction, and real-time per-thread monitoring.
    """
    if IS_TERMINATING:
        return {"status": "aborted", "name": series_item.get("name", "")}

    thread_name = threading.current_thread().name
    id_match = re.search(r'\d+', thread_name)
    worker_id = (int(id_match.group(0)) % dashboard.num_workers) + 1 if id_match else 1

    raw_series_name = series_item.get("name", "").strip()
    series_url = series_item.get("url", "").strip()
    series_image = series_item.get("image", "").strip()
    slug = series_item.get("slug", "") or sanitize_folder_name(raw_series_name)
    folder_name = sanitize_folder_name(raw_series_name)

    dashboard.update_worker(
        worker_id=worker_id,
        series_name=raw_series_name,
        status="CHECKING DISK",
        status_color="bold blue",
        current_ep=0,
        total_eps=0,
        details="Verifying existing data..."
    )

    # 1. Disk pre-check across all category folders and root
    is_done, ep_count, s_count = check_existing_series_on_disk(folder_name)
    if is_done:
        tracker.mark_completed(slug, raw_series_name, ep_count, s_count)
        dashboard.increment_skipped()
        dashboard.add_log(f"Worker #{worker_id:02d}: Skipped '{raw_series_name}' (Already complete on disk)")
        dashboard.set_worker_idle(worker_id)
        return {"status": "skipped", "name": raw_series_name, "count": ep_count, "seasons": s_count}

    # 2. Fetch series catalog page
    dashboard.update_worker(
        worker_id=worker_id,
        series_name=raw_series_name,
        status="FETCHING INFO",
        status_color="bold cyan",
        details="Downloading catalog HTML..."
    )

    html = ""
    for attempt in range(3):
        if IS_TERMINATING:
            dashboard.set_worker_idle(worker_id)
            return {"status": "aborted", "name": raw_series_name}
        try:
            res = session.get(series_url, headers=HEADERS, timeout=15)
            if res.status_code == 200:
                html = res.text
                break
            time.sleep(1)
        except Exception as e:
            logger.debug(f"Attempt {attempt+1} failed for {series_url}: {e}")
            time.sleep(1.5)

    if not html:
        err_msg = f"Failed HTML fetch: {series_url}"
        logger.error(err_msg)
        tracker.mark_failed(slug, raw_series_name, err_msg)
        dashboard.increment_failed()
        dashboard.add_log(f"Worker #{worker_id:02d}: [red]FAILED[/red] '{raw_series_name}'")
        dashboard.set_worker_idle(worker_id)
        return {"status": "failed", "name": raw_series_name, "error": err_msg}

    # Extract official full title
    series_name = raw_series_name
    h1_m = re.search(r'<h1 class=[\"\']title[\"\']>([^<]+)</h1>', html)
    if h1_m and h1_m.group(1).strip():
        series_name = h1_m.group(1).strip()
        folder_name = sanitize_folder_name(series_name)

    # Extract description
    desc_m = re.search(r'<div class=[\"\']pm-series-description[^\"]*[\"\']>.*?<p>(.*?)</p>', html, re.DOTALL)
    description = desc_m.group(1).strip() if desc_m else ""

    # Extract poster image
    if not series_image:
        poster_m = re.search(r'<div class=[\"\']pm-poster-img[\"\']>.*?<img[^>]+src=[\"\']([^\"\']+)[\"\']', html, re.DOTALL)
        if poster_m:
            series_image = poster_m.group(1).strip()

    # Extract season tabs
    buttons = re.findall(r'onclick=[\"\']openCity\(event,\s*[\'\"]([^\'\"]+)[\'\"]\)[\"\'][^>]*>([^<]+)</button>', html)
    season_names_map = {city_id: label.strip() for city_id, label in buttons}

    tabcontents = re.findall(
        r'<div[^>]*id=[\"\'](Season\d+)[\"\'][^>]*class=[\"\']tabcontent[\"\'][^>]*>(.*?)</div>\s*(?=(?:<div[^>]*class=[\"\']tabcontent|<script|$))',
        html,
        re.DOTALL
    )

    seasons = []
    if tabcontents:
        for idx, (s_id, s_html) in enumerate(tabcontents, 1):
            raw_label = season_names_map.get(s_id, s_id)
            s_label = normalize_season_name(raw_label, idx)
            ep_matches = re.findall(
                r'<a href=[\"\']([^\"]*watch\.php\?vid=[^\"]*)[\"\'][^>]*title=[\"\']([^\"]*)[\"\']',
                s_html
            )
            s_episodes = []
            s_seen_vids = set()
            for ep_link, ep_title in ep_matches:
                clean_ep_link = ep_link.strip()
                if not clean_ep_link.startswith("http"):
                    clean_ep_link = urllib.parse.urljoin(BASE_DOMAIN, clean_ep_link)
                else:
                    clean_ep_link = re.sub(r'https?://[^/]+', BASE_DOMAIN, clean_ep_link)

                vid = clean_ep_link.split("vid=")[-1]
                if vid in s_seen_vids:
                    continue
                s_seen_vids.add(vid)

                ep_num = extract_episode_number(ep_title.strip(), len(s_seen_vids))
                s_episodes.append({
                    "episode_number": ep_num,
                    "title": ep_title.strip(),
                    "url": clean_ep_link
                })

            if s_episodes:
                seasons.append({
                    "season_id": s_id,
                    "season_name": s_label,
                    "episodes": s_episodes
                })

    # Fallback if no season tabs
    if not seasons:
        episodes_raw = re.findall(
            r'<a href=[\"\']([^\"]*watch\.php\?vid=[^\"]*)[\"\'][^>]*title=[\"\']([^\"]*)[\"\']',
            html
        )
        single_eps = []
        seen_vids = set()
        for ep_link, ep_title in episodes_raw:
            clean_ep_link = ep_link.strip()
            if not clean_ep_link.startswith("http"):
                clean_ep_link = urllib.parse.urljoin(BASE_DOMAIN, clean_ep_link)
            else:
                clean_ep_link = re.sub(r'https?://[^/]+', BASE_DOMAIN, clean_ep_link)

            vid = clean_ep_link.split("vid=")[-1]
            if vid in seen_vids:
                continue
            seen_vids.add(vid)

            ep_num = extract_episode_number(ep_title.strip(), len(seen_vids))
            single_eps.append({
                "episode_number": ep_num,
                "title": ep_title.strip(),
                "url": clean_ep_link
            })

        if single_eps:
            seasons.append({
                "season_id": "Season1",
                "season_name": "Season 1",
                "episodes": single_eps
            })

    # Download poster image in memory
    dashboard.update_worker(
        worker_id=worker_id,
        series_name=series_name,
        status="DOWNLOADING COVER",
        status_color="bold magenta",
        details="Saving poster image..."
    )
    cover_data = None
    if series_image:
        try:
            img_res = session.get(series_image, headers=HEADERS, timeout=15)
            if img_res.status_code == 200:
                cover_data = img_res.content
        except Exception as e:
            logger.debug(f"Failed to fetch cover {series_image}: {e}")

    # ==================== Process Multi-Season Series ====================
    if len(seasons) > 1:
        total_all_episodes = 0
        seasons_data = []
        detected_category = ""

        for s in seasons:
            if IS_TERMINATING:
                dashboard.set_worker_idle(worker_id)
                return {"status": "aborted", "name": series_name}
            s_name = s["season_name"]

            s_episodes, s_cat = populate_episodes_servers(
                session, s["episodes"], embed_workers, worker_id, dashboard, f"{series_name} ({s_name})"
            )
            if not detected_category and s_cat:
                detected_category = s_cat

            seasons_data.append((s_name, s_episodes))
            total_all_episodes += len(s_episodes)

        category_name = detected_category or "مسلسلات متنوعة"
        cat_folder = sanitize_folder_name(category_name)
        series_folder = os.path.join(DOWNLOADS_DIR, cat_folder, folder_name)
        os.makedirs(series_folder, exist_ok=True)

        for s_name, s_episodes in seasons_data:
            s_folder_name = sanitize_folder_name(s_name)
            s_dir = os.path.join(series_folder, s_folder_name)
            os.makedirs(s_dir, exist_ok=True)

            s_info_path = os.path.join(s_dir, "info.json")
            s_cover_path = os.path.join(s_dir, "cover.jpg")

            if cover_data:
                try:
                    with open(s_cover_path, "wb") as img_f:
                        img_f.write(cover_data)
                except Exception:
                    pass

            s_data = {
                "series_name": series_name,
                "season_name": s_name,
                "category": category_name,
                "series_url": series_url,
                "poster_image": series_image,
                "description": description,
                "total_episodes": len(s_episodes),
                "episodes": s_episodes
            }
            with open(s_info_path, "w", encoding="utf-8") as f:
                json.dump(s_data, f, ensure_ascii=False, indent=2)

        tracker.mark_completed(slug, series_name, total_all_episodes, len(seasons), category=category_name)
        dashboard.increment_success(total_all_episodes)
        dashboard.add_log(f"Worker #{worker_id:02d}: [green]Completed[/green] '{series_name}' [{category_name}] ({total_all_episodes} eps, {len(seasons)} seasons)")
        dashboard.set_worker_idle(worker_id)
        return {"status": "success", "name": series_name, "count": total_all_episodes, "seasons": len(seasons), "category": category_name}

    # ==================== Process Single-Season Series ====================
    else:
        single_season_eps = seasons[0]["episodes"] if seasons else []
        single_season_eps, detected_cat = populate_episodes_servers(
            session, single_season_eps, embed_workers, worker_id, dashboard, series_name
        )
        category_name = detected_cat or "مسلسلات متنوعة"
        cat_folder = sanitize_folder_name(category_name)
        series_folder = os.path.join(DOWNLOADS_DIR, cat_folder, folder_name)
        os.makedirs(series_folder, exist_ok=True)

        info_json_path = os.path.join(series_folder, "info.json")
        cover_path = os.path.join(series_folder, "cover.jpg")

        series_data = {
            "series_name": series_name,
            "category": category_name,
            "series_url": series_url,
            "poster_image": series_image,
            "description": description,
            "total_episodes": len(single_season_eps),
            "episodes": single_season_eps
        }
        with open(info_json_path, "w", encoding="utf-8") as f:
            json.dump(series_data, f, ensure_ascii=False, indent=2)

        if cover_data:
            try:
                with open(cover_path, "wb") as img_f:
                    img_f.write(cover_data)
            except Exception:
                pass

        total_cnt = len(single_season_eps)
        tracker.mark_completed(slug, series_name, total_cnt, 1, category=category_name)
        dashboard.increment_success(total_cnt)
        dashboard.add_log(f"Worker #{worker_id:02d}: [green]Completed[/green] '{series_name}' [{category_name}] ({total_cnt} eps)")
        dashboard.set_worker_idle(worker_id)
        return {"status": "success", "name": series_name, "count": total_cnt, "seasons": 1, "category": category_name}


# ==================== Sitemap Generator ====================
def scrape_full_sitemap(workers: int = 10):
    """Scrape and update sitemap.json with all series from the site."""
    console.print("\n[bold cyan]🗺️ Fetching catalog and generating sitemap.json...[/bold cyan]")
    logger.info("Starting fresh sitemap scrape...")

    session = requests.Session()
    first_url = f"{BASE_DOMAIN}/series.php?page=1"
    try:
        r = session.get(first_url, headers=HEADERS, timeout=15)
        pages = re.findall(r'page=(\d+)', r.text)
        max_page = max([int(p) for p in pages]) if pages else 1
    except Exception as e:
        console.print(f"[bold red]❌ Failed to reach site to determine total pages: {e}[/bold red]")
        return False

    console.print(f"[bold green]✔ Total catalog pages discovered: {max_page} pages.[/bold green]")

    all_series = []
    seen_urls = set()
    lock = Lock()

    def _scrape_page(page_num):
        url = f"{BASE_DOMAIN}/series.php?page={page_num}"
        try:
            res = session.get(url, headers=HEADERS, timeout=15)
            if res.status_code != 200:
                return []
            cards = re.findall(r'<li[^>]*class=[\"\'][^\"\']*col-md-3[^\"\']*[\"\'][^>]*>(.*?)</li>', res.text, re.DOTALL)
            page_items = []
            for card in cards:
                a_match = re.search(r'<a\s+href=[\"\']([^\"\']*view-serie\.php\?name=[^\"\']*)[\"\'][^>]*title=[\"\']([^\"\']*)[\"\']', card)
                if not a_match:
                    continue
                link, name = a_match.groups()
                clean_link = link.strip()
                if not clean_link.startswith("http"):
                    clean_link = urllib.parse.urljoin(BASE_DOMAIN, clean_link)
                else:
                    clean_link = re.sub(r'https?://[^/]+', BASE_DOMAIN, clean_link)

                img_match = re.search(r'<img\s+src=[\"\']([^\"\']+)[\"\']', card)
                image_url = ""
                if img_match:
                    image_url = img_match.group(1).strip()
                    if not image_url.startswith("http"):
                        image_url = urllib.parse.urljoin(BASE_DOMAIN, image_url)
                    else:
                        image_url = re.sub(r'https?://[^/]+', BASE_DOMAIN, image_url)

                slug = clean_link.split("name=")[-1]
                slug = urllib.parse.unquote(slug)

                page_items.append({
                    "name": name.strip(),
                    "url": clean_link,
                    "slug": slug,
                    "image": image_url
                })
            return page_items
        except Exception as err:
            logger.debug(f"Failed page {page_num}: {err}")
            return []

    with Progress(
        SpinnerColumn(),
        TextColumn("[bold cyan]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeRemainingColumn(),
        console=console
    ) as progress:
        task = progress.add_task("Downloading sitemap pages...", total=max_page)
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = {executor.submit(_scrape_page, p): p for p in range(1, max_page + 1)}
            for fut in as_completed(futures):
                items = fut.result()
                with lock:
                    for itm in items:
                        if itm["url"] not in seen_urls:
                            seen_urls.add(itm["url"])
                            all_series.append(itm)
                progress.advance(task)

    with open(SITEMAP_FILE, "w", encoding="utf-8") as f:
        json.dump(all_series, f, ensure_ascii=False, indent=2)

    console.print(f"[bold green]✔ Successfully saved {len(all_series):,} series to: [underline]{SITEMAP_FILE}[/underline][/bold green]")
    logger.info(f"Sitemap updated with {len(all_series)} series.")
    return True


# ==================== High-Tech Live Dashboard Bulk Scraper ====================
def run_bulk_scraping_live(series_workers: int, embed_workers: int, resume_only: bool = False):
    """Launch full multi-threaded scraping with real-time per-thread visual dashboard."""
    global IS_TERMINATING
    IS_TERMINATING = False

    if not os.path.exists(SITEMAP_FILE):
        console.print(f"[bold red]❌ Sitemap file not found: {SITEMAP_FILE}[/bold red]")
        if Confirm.ask("Would you like to generate sitemap.json now?"):
            if not scrape_full_sitemap():
                return
        else:
            return

    with open(SITEMAP_FILE, "r", encoding="utf-8") as f:
        all_series = json.load(f)

    if resume_only:
        series_to_scrape = [
            s for s in all_series 
            if not tracker.is_completed(s.get("slug") or sanitize_folder_name(s.get("name", "")))
        ]
    else:
        series_to_scrape = all_series

    if not series_to_scrape:
        console.print("[bold green]🎉 Fantastic! All series are 100% completed on disk.[/bold green]")
        return

    dashboard = LiveDashboardManager(num_workers=series_workers, total_items=len(series_to_scrape))
    session = requests.Session()
    start_time = time.time()

    with Live(dashboard.render(), console=console, refresh_per_second=4, screen=False) as live:
        with ThreadPoolExecutor(max_workers=series_workers, thread_name_prefix="Worker") as executor:
            futures = {
                executor.submit(fetch_series_details_monitored, session, item, embed_workers, dashboard): item
                for item in series_to_scrape
            }

            for fut in as_completed(futures):
                if IS_TERMINATING:
                    dashboard.add_log("[yellow]Interrupt received. Stopping gracefully...[/yellow]")
                    break
                live.update(dashboard.render())

        live.update(dashboard.render())

    elapsed = time.time() - start_time
    show_summary_table(
        success=dashboard.completed_series,
        skipped=dashboard.skipped_series,
        failed=dashboard.failed_series,
        episodes=dashboard.total_episodes,
        elapsed_seconds=elapsed
    )
    save_session_report(dashboard.completed_series, dashboard.skipped_series, dashboard.failed_series, dashboard.total_episodes, elapsed)


# ==================== Single Series Scraper ====================
def run_single_series_scraping(embed_workers: int):
    """Scrape a single series by name or direct URL."""
    console.print("\n[bold cyan]🎯 Single Series Extraction:[/bold cyan]")
    query = Prompt.ask("[yellow]Enter series title or full URL[/yellow]").strip()
    if not query:
        return

    series_url = ""
    series_name = query

    if query.startswith("http"):
        series_url = query
        series_name = "custom_series"
    else:
        if os.path.exists(SITEMAP_FILE):
            with open(SITEMAP_FILE, "r", encoding="utf-8") as f:
                sitemap = json.load(f)
            matches = [s for s in sitemap if query in s.get("name", "")]
            if matches:
                console.print(f"[green]✔ Found {len(matches)} matches in sitemap:[/green]")
                for idx, m in enumerate(matches[:5], 1):
                    console.print(f"  [{idx}] {m['name']}")
                chosen_idx = IntPrompt.ask("Choose series number (1 for default)", default=1)
                selected = matches[chosen_idx - 1]
                series_url = selected["url"]
                series_name = selected["name"]
            else:
                encoded_name = urllib.parse.quote(query)
                series_url = f"{BASE_DOMAIN}/view-serie.php?name={encoded_name}"
        else:
            encoded_name = urllib.parse.quote(query)
            series_url = f"{BASE_DOMAIN}/view-serie.php?name={encoded_name}"

    console.print(f"\n[cyan]Scraping:[/cyan] [bold]{series_name}[/bold] from [underline]{series_url}[/underline] ...")
    session = requests.Session()
    item = {"name": series_name, "url": series_url, "image": ""}

    dashboard = LiveDashboardManager(num_workers=1, total_items=1)
    with console.status("[bold green]Extracting category, duration, episodes, and streaming servers..."):
        res = fetch_series_details_monitored(session, item, embed_workers, dashboard)

    if res.get("status") in ["success", "skipped"]:
        cat = res.get("category", "")
        cat_str = f" [{cat}]" if cat else ""
        console.print(f"[bold green]✔ Successfully Completed! ({res.get('count', 0)} episodes - {res.get('seasons', 1)} seasons){cat_str}[/bold green]")
        target_path = os.path.join(DOWNLOADS_DIR, sanitize_folder_name(cat) if cat else "", sanitize_folder_name(res.get('name', series_name)))
        console.print(f"[cyan]📁 Target Folder:[/cyan] {target_path}")
    else:
        console.print(f"[bold red]❌ Failed: {res.get('error', 'Unknown Error')}[/bold red]")


# ==================== Session Report & Summary Table ====================
def show_summary_table(success: int, skipped: int, failed: int, episodes: int, elapsed_seconds: float):
    table = Table(title="📊 Final Scraping Session Report", border_style="cyan", show_lines=True)
    table.add_column("System Metric", style="bold white", justify="left")
    table.add_column("Result", style="bold green", justify="center")

    table.add_row("👨‍💻 Lead Developer", "[bold yellow]Mostafa Emad[/bold yellow]")
    table.add_row("🚀 Tool Version", "DramaCafe Pro v4.1 (Taxonomy & Duration Edition)")
    table.add_row("✅ Successfully Downloaded", str(success))
    table.add_row("⏭️ Skipped (Already Completed)", str(skipped))
    table.add_row("❌ Failed Series", f"[bold red]{failed}[/bold red]" if failed > 0 else "0")
    table.add_row("🎬 Total Episodes Saved", f"{episodes:,}")
    table.add_row("⏱️ Total Time Elapsed", f"{elapsed_seconds:.1f}s ({elapsed_seconds/60:.1f}m)")
    table.add_row("📁 Storage Location", DOWNLOADS_DIR)
    table.add_row("📜 Activity Log", LOG_FILE)
    table.add_row("📑 Session Report", REPORT_FILE)

    console.print("\n")
    console.print(table)


def save_session_report(success: int, skipped: int, failed: int, episodes: int, elapsed: float):
    report_data = {
        "developer": "Mostafa Emad",
        "tool": "DramaCafe Pro v4.1",
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "success": success,
        "skipped": skipped,
        "failed": failed,
        "total_episodes": episodes,
        "elapsed_seconds": round(elapsed, 2),
        "downloads_dir": DOWNLOADS_DIR
    }
    try:
        with open(REPORT_FILE, "w", encoding="utf-8") as f:
            json.dump(report_data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        logger.error(f"Failed to write session report: {e}")


# ==================== Banner & Main Menu ====================
def print_banner():
    banner = Text()
    banner.append("╔══════════════════════════════════════════════════════════════════════════════════════════╗\n", style="bold cyan")
    banner.append("║           ⚡  D R A M A C A F E   U L T I M A T E   E X T R A C T O R   P R O  ⚡          ║\n", style="bold yellow")
    banner.append("║                             DEVELOPER: MOSTAFA EMAD                                      ║\n", style="bold white")
    banner.append("║                   High-Throughput Multi-Threaded Streaming Engine v4.1                   ║\n", style="bold green")
    banner.append("╚══════════════════════════════════════════════════════════════════════════════════════════╝", style="bold cyan")
    console.print(Align.center(banner))


def main_menu(series_workers: int = DEFAULT_SERIES_WORKERS, embed_workers: int = DEFAULT_EMBED_WORKERS):
    while True:
        console.clear()
        print_banner()

        completed_cnt = len(tracker.data.get("completed_series", {}))
        failed_cnt = len(tracker.data.get("failed_series", {}))
        total_eps = tracker.data.get("total_episodes_saved", 0)

        overview = Panel(
            f"[bold white]Engine Status Overview:[/bold white]\n"
            f"  • Completed Series: [bold green]{completed_cnt:,}[/bold green] | "
            f"Indexed Episodes: [bold cyan]{total_eps:,}[/bold cyan] | "
            f"Failed: [bold red]{failed_cnt}[/bold red]\n"
            f"  • Configured Threads: [bold yellow]{series_workers}[/bold yellow] Series Workers × [bold yellow]{embed_workers}[/bold yellow] Embed Workers\n"
            f"  • Creator: [bold yellow]Mostafa Emad[/bold yellow] | Output Hierarchy: [dim]{DOWNLOADS_DIR}/<Category>/<Series>[/dim]",
            border_style="blue"
        )
        console.print(overview)

        menu_table = Table(show_header=False, box=None, padding=(0, 2))
        menu_table.add_row("[bold cyan][1][/bold cyan]", "[bold white]🚀 Start Full Scrape with Live Multi-Thread Dashboard[/bold white]")
        menu_table.add_row("[bold cyan][2][/bold cyan]", "[bold yellow]🔄 Resume Scrape (Skip completed, process remaining)[/bold yellow]")
        menu_table.add_row("[bold cyan][3][/bold cyan]", "[bold magenta]🎯 Scrape Single Custom Series (By name or URL)[/bold magenta]")
        menu_table.add_row("[bold cyan][4][/bold cyan]", "[bold blue]🗺️ Generate / Refresh Sitemap (sitemap.json)[/bold blue]")
        menu_table.add_row("[bold cyan][5][/bold cyan]", "[bold green]⚙️ Adjust Active Threads & Worker Pool[/bold green]")
        menu_table.add_row("[bold cyan][6][/bold cyan]", "[bold red]📜 View Activity & Error Log (scraper.log)[/bold red]")
        menu_table.add_row("[bold cyan][0][/bold cyan]", "[bold red]❌ Exit Engine[/bold red]")

        console.print(Panel(menu_table, title="[bold green]📋 Main Control Panel[/bold green]", border_style="cyan"))

        choice = Prompt.ask("[bold yellow]Select operation[/bold yellow]", choices=["1", "2", "3", "4", "5", "6", "0"], default="1")

        if choice == "1":
            run_bulk_scraping_live(series_workers, embed_workers, resume_only=False)
            Prompt.ask("\n[dim]Press Enter to return to main menu...[/dim]")
        elif choice == "2":
            run_bulk_scraping_live(series_workers, embed_workers, resume_only=True)
            Prompt.ask("\n[dim]Press Enter to return to main menu...[/dim]")
        elif choice == "3":
            run_single_series_scraping(embed_workers)
            Prompt.ask("\n[dim]Press Enter to return to main menu...[/dim]")
        elif choice == "4":
            scrape_full_sitemap(workers=10)
            Prompt.ask("\n[dim]Press Enter to return to main menu...[/dim]")
        elif choice == "5":
            console.print("\n[bold cyan]⚙️ Configure Worker Threads:[/bold cyan]")
            series_workers = IntPrompt.ask("Series concurrent workers (Threads)", default=series_workers)
            embed_workers = IntPrompt.ask("Episode embed concurrent workers (Threads)", default=embed_workers)
            console.print("[bold green]✔ Threads updated successfully![/bold green]")
            time.sleep(1)
        elif choice == "6":
            console.print("\n[bold cyan]📜 Recent entries from scraper.log:[/bold cyan]")
            if os.path.exists(LOG_FILE):
                with open(LOG_FILE, "r", encoding="utf-8") as lf:
                    lines = lf.readlines()[-25:]
                    for l in lines:
                        console.print(f"[dim]{l.strip()}[/dim]")
            else:
                console.print("[yellow]Log file is currently empty.[/yellow]")
            Prompt.ask("\n[dim]Press Enter to return to main menu...[/dim]")
        elif choice == "0":
            console.print("\n[bold green]👋 Engine exited cleanly. Built by Mostafa Emad.[/bold green]\n")
            break


# ==================== CLI Argument Support ====================
def parse_arguments():
    parser = argparse.ArgumentParser(
        description="DramaCafe Ultimate Extractor Pro v4.1 - Built by Mostafa Emad"
    )
    parser.add_argument("-w", "--workers", type=int, default=DEFAULT_SERIES_WORKERS, help="Number of concurrent series worker threads")
    parser.add_argument("-e", "--embed-workers", type=int, default=DEFAULT_EMBED_WORKERS, help="Number of concurrent embed server worker threads")
    parser.add_argument("-r", "--resume", action="store_true", help="Directly start in resume mode")
    parser.add_argument("-f", "--full", action="store_true", help="Directly start full scrape")
    parser.add_argument("-s", "--sitemap", action="store_true", help="Generate/update sitemap.json and exit")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_arguments()
    if args.sitemap:
        scrape_full_sitemap(workers=args.workers)
    elif args.resume:
        run_bulk_scraping_live(args.workers, args.embed_workers, resume_only=True)
    elif args.full:
        run_bulk_scraping_live(args.workers, args.embed_workers, resume_only=False)
    else:
        main_menu(series_workers=args.workers, embed_workers=args.embed_workers)
