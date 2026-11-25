#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
          🎬 DRAMACAFE ULTIMATE SCRAPER - الإصدار النهائي المتكامل 🚀
================================================================================
المميزات:
1. معالجة متزامنة متقدمة (Multi-threading) للمسلسلات والسيرفرات لتوفير أقصى سرعة.
2. واجهة تيرمينال تفاعلية واحترافية باستخدام Rich (ألوان، جداول، وأشرطة تقدم حية).
3. دعم كامل لنظام الاستئناف الذكي وحفظ التقدم (Progress & Resuming) لتفادي إعادة أي مسلسل مكتمل.
4. تسجيل شامل وسجل أخطاء (Logging) في ملف scraper.log لمتابعة أي أخطاء أو تفاصيل بدقة.
5. استخراج السيرفرات مباشرة بدون وسوم غير لازمة: "servers": {"ServerName": "URL"}.
6. فصل المواسم المتعددة إلى مجلدات فرعية مستقلة (الموسم 1، الموسم 2..) مع غلاف وبيانات كل موسم.
7. دعم استخراج السايت ماب من البداية أو تحديثه في أي وقت.
================================================================================
"""

import os
import sys
import re
import json
import time
import signal
import logging
import urllib.parse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Lock

import requests
from rich.console import Console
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
from rich.prompt import Prompt, IntPrompt, Confirm
from rich.align import Align
from rich.text import Text

# ==================== الإعدادات الأساسية ====================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DOWNLOADS_DIR = os.path.join(BASE_DIR, "series_download")
SITEMAP_FILE = os.path.join(BASE_DIR, "sitemap.json")
LOG_FILE = os.path.join(BASE_DIR, "scraper.log")
PROGRESS_FILE = os.path.join(BASE_DIR, "progress.json")

BASE_DOMAIN = "https://ddramacafe-tv.mom"
HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "ar,en-US;q=0.9,en;q=0.8",
    "Referer": "https://ddramacafe-tv.mom/"
}

# الإعدادات الافتراضية للثريدات
DEFAULT_SERIES_WORKERS = 6
DEFAULT_EMBED_WORKERS = 10

# إنشاء مجلدات العمل الأساسية
os.makedirs(DOWNLOADS_DIR, exist_ok=True)

# تهيئة أدوات العرض والتسجيل
console = Console()

# إعداد الـ Logger
file_handler = logging.FileHandler(LOG_FILE, encoding="utf-8")
file_handler.setLevel(logging.DEBUG)
file_formatter = logging.Formatter("[%(asctime)s] [%(levelname)s] %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
file_handler.setFormatter(file_formatter)

logger = logging.getLogger("DramaCafeScraper")
logger.setLevel(logging.DEBUG)
logger.addHandler(file_handler)

# متغير التحكم في الإيقاف الآمن
IS_TERMINATING = False

def handle_interrupt(sig, frame):
    global IS_TERMINATING
    IS_TERMINATING = True
    console.print("\n[bold yellow]⚠️ تم استلام إشارة إيقاف (Ctrl+C). جاري حفظ التقدم والإغلاق بأمان...[/bold yellow]")
    logger.warning("Execution interrupted by user (SIGINT/Ctrl+C). Saving state...")

signal.signal(signal.SIGINT, handle_interrupt)
signal.signal(signal.SIGTERM, handle_interrupt)


# ==================== إدارة التقدم والاستئناف (Progress Tracker) ====================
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

    def mark_completed(self, slug: str, series_name: str, episode_count: int, seasons_count: int):
        with self.lock:
            self.data["completed_series"][slug] = {
                "name": series_name,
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


# ==================== دوال المساعدة والنصوص ====================
def sanitize_folder_name(name: str) -> str:
    """تنظيف اسم المجلد ليكون صالحاً عبر كل أنظمة التشغيل"""
    clean = re.sub(r'[\\/*?:"<>|]', "", name)
    clean = re.sub(r'\s+', " ", clean).strip()
    return clean or "مسلسل_بدون_اسم"


def extract_episode_number(title: str, fallback_idx: int) -> int:
    """استخراج رقم الحلقة بدقة من العنوان باللغة العربية أو الأرقام"""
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

    # 1. البحث عن رقم بعد كلمة "الحلقة" أو "حلقة"
    m = re.search(r'(?:الحلقة|حلقة)\s*(\d+)', title)
    if m:
        try:
            return int(m.group(1))
        except ValueError:
            pass

    # 2. البحث عن الكلمات الترتيبية
    for word, num in arabic_numbers_map.items():
        if word in title:
            return num

    # 3. أي رقم موجود في العنوان
    nums = re.findall(r'\d+', title)
    if nums:
        return int(nums[-1])

    return fallback_idx


# ==================== استخراج سيرفرات المشاهدة ====================
def fetch_episode_servers(session: requests.Session, vid: str) -> dict:
    """
    الدخول إلى صفحة play.php?vid= واستخراج كافة سيرفرات المشاهدة
    الناتج يكون بصيغة: {"ServerName": "URL"}
    """
    play_url = f"{BASE_DOMAIN}/play.php?vid={vid}"
    servers = {}

    for attempt in range(3):
        try:
            res = session.get(play_url, headers=HEADERS, timeout=12)
            if res.status_code == 200:
                html = res.text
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
                break
            time.sleep(0.5)
        except Exception as e:
            logger.debug(f"Attempt {attempt+1} failed for play.php?vid={vid}: {e}")
            time.sleep(1)

    return servers


def populate_episodes_servers(session: requests.Session, episodes: list, embed_workers: int) -> list:
    """تعبئة سيرفرات المشاهدة للحلقات بالتوازي لتسريع العملية"""
    def _worker(ep):
        vid = ep.get("vid") or ep["url"].split("vid=")[-1]
        ep["servers"] = fetch_episode_servers(session, vid)
        ep.pop("vid", None)
        return ep

    with ThreadPoolExecutor(max_workers=min(embed_workers, max(1, len(episodes)))) as ex:
        episodes = list(ex.map(_worker, episodes))

    return episodes


# ==================== سحب بيانات المسلسل الواحد ====================
def fetch_series_details(session: requests.Session, series_item: dict, embed_workers: int = DEFAULT_EMBED_WORKERS) -> dict:
    """
    سحب مسلسل كامل (مواسم، حلقات، بوستر، وسيرفرات)
    """
    if IS_TERMINATING:
        return {"status": "aborted", "name": series_item.get("name", "")}

    raw_series_name = series_item.get("name", "").strip()
    series_url = series_item.get("url", "").strip()
    series_image = series_item.get("image", "").strip()
    slug = series_item.get("slug", "") or sanitize_folder_name(raw_series_name)

    folder_name = sanitize_folder_name(raw_series_name)
    series_folder = os.path.join(DOWNLOADS_DIR, folder_name)
    info_json_path = os.path.join(series_folder, "info.json")
    cover_path = os.path.join(series_folder, "cover.jpg")

    # فحص الاستئناف السريع من الديسك:
    # 1. إذا كان متعدد المواسم ومجلد الموسم 1 مكتمل
    first_season_info = os.path.join(series_folder, "الموسم 1", "info.json")
    if os.path.exists(first_season_info) and os.path.getsize(first_season_info) > 10:
        try:
            with open(first_season_info, "r", encoding="utf-8") as f:
                c1 = json.load(f)
                if c1.get("episodes") and len(c1["episodes"]) > 0:
                    first_ep = c1["episodes"][0]
                    if "servers" in first_ep and isinstance(first_ep["servers"], dict):
                        tracker.mark_completed(slug, raw_series_name, len(c1["episodes"]), 2)
                        return {"status": "skipped", "name": raw_series_name, "count": 0, "seasons": 2}
        except Exception:
            pass

    # 2. إذا كان موسم واحد ومكتمل
    if os.path.exists(info_json_path) and os.path.getsize(info_json_path) > 10 and os.path.exists(cover_path):
        try:
            with open(info_json_path, "r", encoding="utf-8") as f:
                cached = json.load(f)
                if cached.get("episodes") and len(cached["episodes"]) > 0:
                    first_ep = cached["episodes"][0]
                    if "servers" in first_ep and isinstance(first_ep["servers"], dict):
                        tracker.mark_completed(slug, raw_series_name, len(cached["episodes"]), 1)
                        return {"status": "skipped", "name": raw_series_name, "count": len(cached["episodes"]), "seasons": 1}
        except Exception:
            pass

    # جلب صفحة المسلسل
    html = ""
    for attempt in range(3):
        if IS_TERMINATING:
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
        err_msg = f"Failed to retrieve HTML for {series_url}"
        logger.error(err_msg)
        tracker.mark_failed(slug, raw_series_name, err_msg)
        return {"status": "failed", "name": raw_series_name, "error": err_msg}

    # 1. استخراج العنوان الكامل من وسم h1
    series_name = raw_series_name
    h1_m = re.search(r'<h1 class=[\"\']title[\"\']>([^<]+)</h1>', html)
    if h1_m and h1_m.group(1).strip():
        series_name = h1_m.group(1).strip()
        folder_name = sanitize_folder_name(series_name)
        series_folder = os.path.join(DOWNLOADS_DIR, folder_name)
        info_json_path = os.path.join(series_folder, "info.json")
        cover_path = os.path.join(series_folder, "cover.jpg")

    # 2. استخراج الوصف
    desc_m = re.search(r'<div class=[\"\']pm-series-description[^\"]*[\"\']>.*?<p>(.*?)</p>', html, re.DOTALL)
    description = desc_m.group(1).strip() if desc_m else ""

    # 3. استخراج البوستر إن لم يكن متوفراً
    if not series_image:
        poster_m = re.search(r'<div class=[\"\']pm-poster-img[\"\']>.*?<img[^>]+src=[\"\']([^\"\']+)[\"\']', html, re.DOTALL)
        if poster_m:
            series_image = poster_m.group(1).strip()

    # 4. استخراج المواسم والحلقات
    buttons = re.findall(r'onclick=[\"\']openCity\(event,\s*[\'\"]([^\'\"]+)[\'\"]\)[\"\'][^>]*>([^<]+)</button>', html)
    season_names_map = {city_id: label.strip() for city_id, label in buttons}

    tabcontents = re.findall(
        r'<div[^>]*id=[\"\'](Season\d+)[\"\'][^>]*class=[\"\']tabcontent[\"\'][^>]*>(.*?)</div>\s*(?=(?:<div[^>]*class=[\"\']tabcontent|<script|$))',
        html,
        re.DOTALL
    )

    seasons = []
    if tabcontents:
        for s_id, s_html in tabcontents:
            s_label = season_names_map.get(s_id, s_id)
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

    # إذا لم توجد تبويبات مواسم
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
                "season_name": "الموسم 1",
                "episodes": single_eps
            })

    os.makedirs(series_folder, exist_ok=True)

    # تحميل صورة البوستر في الذاكرة
    cover_data = None
    if series_image:
        try:
            img_res = session.get(series_image, headers=HEADERS, timeout=15)
            if img_res.status_code == 200:
                cover_data = img_res.content
        except Exception as e:
            logger.debug(f"Failed to download image {series_image}: {e}")

    # معالجة المسلسل متعدد المواسم
    if len(seasons) > 1:
        total_all_episodes = 0
        for s in seasons:
            if IS_TERMINATING:
                return {"status": "aborted", "name": series_name}
            s_name = s["season_name"]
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

            s_episodes = populate_episodes_servers(session, s["episodes"], embed_workers)

            s_data = {
                "series_name": series_name,
                "season_name": s_name,
                "series_url": series_url,
                "poster_image": series_image,
                "description": description,
                "total_episodes": len(s_episodes),
                "episodes": s_episodes
            }
            with open(s_info_path, "w", encoding="utf-8") as f:
                json.dump(s_data, f, ensure_ascii=False, indent=2)

            total_all_episodes += len(s_episodes)

        tracker.mark_completed(slug, series_name, total_all_episodes, len(seasons))
        logger.info(f"Successfully scraped multi-season series: {series_name} ({total_all_episodes} eps, {len(seasons)} seasons)")
        return {"status": "success", "name": series_name, "count": total_all_episodes, "seasons": len(seasons)}

    else:
        # موسم واحد فقط
        single_season_eps = seasons[0]["episodes"] if seasons else []
        single_season_eps = populate_episodes_servers(session, single_season_eps, embed_workers)

        series_data = {
            "series_name": series_name,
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

        tracker.mark_completed(slug, series_name, len(single_season_eps), 1)
        logger.info(f"Successfully scraped single-season series: {series_name} ({len(single_season_eps)} eps)")
        return {"status": "success", "name": series_name, "count": len(single_season_eps), "seasons": 1}


# ==================== توليد وتحديث السايت ماب (Sitemap) ====================
def scrape_full_sitemap(workers: int = 10):
    """جلب وتحديث ملف sitemap.json بجميع المسلسلات من الموقع"""
    console.print("\n[bold cyan]🗺️ بدء استخراج قائمة المسلسلات وتحديث sitemap.json...[/bold cyan]")
    logger.info("Starting fresh sitemap scrape...")

    session = requests.Session()
    # معرفة عدد الصفحات الكلي
    first_url = f"{BASE_DOMAIN}/series.php?page=1"
    try:
        r = session.get(first_url, headers=HEADERS, timeout=15)
        pages = re.findall(r'page=(\d+)', r.text)
        max_page = max([int(p) for p in pages]) if pages else 1
    except Exception as e:
        console.print(f"[bold red]❌ خطأ في الاتصال بالموقع لمعرفة عدد الصفحات: {e}[/bold red]")
        return False

    console.print(f"[bold green]✔ إجمالي عدد الصفحات المكتشفة: {max_page} صفحة.[/bold green]")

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
        task = progress.add_task("جاري جلب صفحات السايت ماب...", total=max_page)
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

    console.print(f"[bold green]✔ تم بنجاح حفظ {len(all_series)} مسلسل في: [underline]{SITEMAP_FILE}[/underline][/bold green]")
    logger.info(f"Sitemap updated with {len(all_series)} series.")
    return True


# ==================== عمليات التحميل المجمعة ====================
def run_bulk_scraping(series_workers: int, embed_workers: int, resume_only: bool = False):
    """تشغيل التحميل المجمع مع واجهة احترافية وشريط تقدم حي"""
    global IS_TERMINATING
    IS_TERMINATING = False

    if not os.path.exists(SITEMAP_FILE):
        console.print(f"[bold red]❌ لم يتم العثور على ملف السايت ماب: {SITEMAP_FILE}[/bold red]")
        if Confirm.ask("هل ترغب في توليد السايت ماب الآن؟"):
            if not scrape_full_sitemap():
                return
        else:
            return

    with open(SITEMAP_FILE, "r", encoding="utf-8") as f:
        all_series = json.load(f)

    total_in_sitemap = len(all_series)
    console.print(f"\n[bold cyan]📦 تم تحميل {total_in_sitemap:,} مسلسل من السايت ماب.[/bold cyan]")

    # فلترة المسلسلات في حال وضع الاستئناف
    if resume_only:
        series_to_scrape = [
            s for s in all_series 
            if not tracker.is_completed(s.get("slug") or sanitize_folder_name(s.get("name", "")))
        ]
        console.print(f"[bold yellow]🔄 وضع الاستئناف مفعل: المتبقي {len(series_to_scrape):,} مسلسل للتحميل.[/bold yellow]")
    else:
        series_to_scrape = all_series

    if not series_to_scrape:
        console.print("[bold green]🎉 رائع! جميع المسلسلات مكتملة بالفعل ولا يوجد شيء ناقص.[/bold green]")
        return

    console.print(Panel(
        f"[bold white]⚡ إعدادات التشغيل:[/bold white]\n"
        f"  • خيوط معالجة المسلسلات (Series Workers): [bold yellow]{series_workers}[/bold yellow]\n"
        f"  • خيوط معالجة السيرفرات (Embed Workers): [bold yellow]{embed_workers}[/bold yellow]\n"
        f"  • مجلد الحفظ الرئيسي: [bold cyan]{DOWNLOADS_DIR}[/bold cyan]\n"
        f"  • ملف السجل: [bold green]{LOG_FILE}[/bold green]",
        title="[bold green]🚀 بدء التحميل المتزامن[/bold green]",
        border_style="cyan"
    ))

    session = requests.Session()
    success_count = 0
    skipped_count = 0
    failed_count = 0
    total_episodes = 0
    start_time = time.time()

    with Progress(
        SpinnerColumn(),
        TextColumn("[bold blue]{task.description}"),
        BarColumn(bar_width=40),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=console
    ) as progress:
        main_task = progress.add_task("[bold cyan]جاري السحب والتحميل...", total=len(series_to_scrape))

        with ThreadPoolExecutor(max_workers=series_workers) as executor:
            futures = {
                executor.submit(fetch_series_details, session, item, embed_workers): item 
                for item in series_to_scrape
            }

            for fut in as_completed(futures):
                if IS_TERMINATING:
                    console.print("\n[bold yellow]⏸️ تم إيقاف المعالجة مؤقتاً بناءً على طلبك. التقدم محفوظ بالكامل.[/bold yellow]")
                    break

                res = fut.result()
                status = res.get("status")
                name = res.get("name", "")
                cnt = res.get("count", 0)

                if status == "success":
                    success_count += 1
                    total_episodes += cnt
                elif status == "skipped":
                    skipped_count += 1
                else:
                    failed_count += 1

                progress.advance(main_task)

    elapsed = time.time() - start_time
    show_summary_table(success_count, skipped_count, failed_count, total_episodes, elapsed)


def run_single_series_scraping(embed_workers: int):
    """سحب مسلسل محدد بالاسم أو الرابط"""
    console.print("\n[bold cyan]🎯 سحب مسلسل واحد مخصص:[/bold cyan]")
    query = Prompt.ask("[yellow]أدخل اسم المسلسل أو رابط صفحة المسلسل[/yellow]").strip()
    if not query:
        return

    series_url = ""
    series_name = query

    if query.startswith("http"):
        series_url = query
        series_name = "مسلسل_مخصص"
    else:
        # البحث في السايت ماب إن وجد
        if os.path.exists(SITEMAP_FILE):
            with open(SITEMAP_FILE, "r", encoding="utf-8") as f:
                sitemap = json.load(f)
            matches = [s for s in sitemap if query in s.get("name", "")]
            if matches:
                console.print(f"[green]✔ تم العثور على {len(matches)} نتيجة مطابقة:[/green]")
                for idx, m in enumerate(matches[:5], 1):
                    console.print(f"  [{idx}] {m['name']}")
                chosen_idx = IntPrompt.ask("اختر رقم المسلسل (أو 1 للافتراضي)", default=1)
                selected = matches[chosen_idx - 1]
                series_url = selected["url"]
                series_name = selected["name"]
            else:
                encoded_name = urllib.parse.quote(query)
                series_url = f"{BASE_DOMAIN}/view-serie.php?name={encoded_name}"
        else:
            encoded_name = urllib.parse.quote(query)
            series_url = f"{BASE_DOMAIN}/view-serie.php?name={encoded_name}"

    console.print(f"\n[cyan]جاري سحب:[/cyan] [bold]{series_name}[/bold] من [underline]{series_url}[/underline] ...")
    session = requests.Session()
    item = {"name": series_name, "url": series_url, "image": ""}

    with console.status("[bold green]جاري استخراج المواسم، الحلقات، وسيرفرات المشاهدة..."):
        res = fetch_series_details(session, item, embed_workers)

    if res.get("status") in ["success", "skipped"]:
        console.print(f"[bold green]✔ تم الانتهاء بنجاح! ({res.get('count', 0)} حلقة - {res.get('seasons', 1)} مواسم)[/bold green]")
        console.print(f"[cyan]📁 مسار الحفظ:[/cyan] {DOWNLOADS_DIR}/{sanitize_folder_name(res.get('name', series_name))}")
    else:
        console.print(f"[bold red]❌ فشل سحب المسلسل: {res.get('error', 'Unknown Error')}[/bold red]")


# ==================== ملخص الإحصائيات ====================
def show_summary_table(success: int, skipped: int, failed: int, episodes: int, elapsed_seconds: float):
    table = Table(title="📊 ملخص نتائج جلسة التحميل", border_style="cyan", show_lines=True)
    table.add_column("العنصر", style="bold white", justify="right")
    table.add_column("القيمة", style="bold green", justify="center")

    table.add_row("✅ تم تحميلها بنجاح", str(success))
    table.add_row("⏭️ تم تخطيها (مكتملة مسبقاً)", str(skipped))
    table.add_row("❌ مسلسلات واجهت أخطاء", f"[bold red]{failed}[/bold red]" if failed > 0 else "0")
    table.add_row("🎬 إجمالي الحلقات المسحوبة", f"{episodes:,}")
    table.add_row("⏱️ الوقت المستغرق", f"{elapsed_seconds:.1f} ثانية ({elapsed_seconds/60:.1f} دقيقة)")
    table.add_row("📁 مجلد التحميلات", DOWNLOADS_DIR)
    table.add_row("📜 ملف السجل للتدقيق", LOG_FILE)

    console.print("\n")
    console.print(table)


# ==================== القائمة الرئيسية والواجهة ====================
def print_banner():
    banner_text = Text()
    banner_text.append("╔═════════════════════════════════════════════════════════════════════════╗\n", style="bold cyan")
    banner_text.append("║           🎬  D R A M A C A F E   U L T I M A T E   S C R A P E R        ║\n", style="bold yellow")
    banner_text.append("║                   الإصدار الاحترافي الكامل v3.0                          ║\n", style="bold white")
    banner_text.append("╚═════════════════════════════════════════════════════════════════════════╝", style="bold cyan")
    console.print(Align.center(banner_text))


def main_menu():
    series_workers = DEFAULT_SERIES_WORKERS
    embed_workers = DEFAULT_EMBED_WORKERS

    while True:
        console.clear()
        print_banner()

        completed_cnt = len(tracker.data.get("completed_series", {}))
        failed_cnt = len(tracker.data.get("failed_series", {}))
        total_eps = tracker.data.get("total_episodes_saved", 0)

        # بطاقة الحالة السريعة
        status_panel = Panel(
            f"[bold white]📊 حالة النظام الحالية:[/bold white]\n"
            f"  • المسلسلات المكتملة: [bold green]{completed_cnt:,}[/bold green] | "
            f"الحلقات المسجلة: [bold cyan]{total_eps:,}[/bold cyan] | "
            f"الأخطاء: [bold red]{failed_cnt}[/bold red]\n"
            f"  • الثريدات: [bold yellow]{series_workers}[/bold yellow] للمسلسلات × [bold yellow]{embed_workers}[/bold yellow] للسيرفرات",
            border_style="blue"
        )
        console.print(status_panel)

        menu_table = Table(show_header=False, box=None, padding=(0, 2))
        menu_table.add_row("[bold cyan][1][/bold cyan]", "[bold white]🚀 بدء سحب شامل لجميع المسلسلات (Full Scrape)[/bold white]")
        menu_table.add_row("[bold cyan][2][/bold cyan]", "[bold yellow]🔄 استئناف السحب (تخطي المكتمل ومتابعة الباقي)[/bold yellow]")
        menu_table.add_row("[bold cyan][3][/bold cyan]", "[bold magenta]🎯 سحب مسلسل واحد مخصص (بالاسم أو الرابط)[/bold magenta]")
        menu_table.add_row("[bold cyan][4][/bold cyan]", "[bold blue]🗺️ تحديث أو إعادة توليد السايت ماب (sitemap.json)[/bold blue]")
        menu_table.add_row("[bold cyan][5][/bold cyan]", "[bold green]⚙️ ضبط عدد الثريدات وسرعة الاتصال[/bold green]")
        menu_table.add_row("[bold cyan][6][/bold cyan]", "[bold red]📜 عرض آخر 20 سطر من سجل الأخطاء (scraper.log)[/bold red]")
        menu_table.add_row("[bold cyan][0][/bold cyan]", "[bold red]❌ خروج[/bold red]")

        console.print(Panel(menu_table, title="[bold green]📋 الخيارات المتاحة[/bold green]", border_style="cyan"))

        choice = Prompt.ask("[bold yellow]اختر رقم العملية[/bold yellow]", choices=["1", "2", "3", "4", "5", "6", "0"], default="1")

        if choice == "1":
            run_bulk_scraping(series_workers, embed_workers, resume_only=False)
            Prompt.ask("\n[dim]اضغط Enter للعودة إلى القائمة الرئيسية...[/dim]")
        elif choice == "2":
            run_bulk_scraping(series_workers, embed_workers, resume_only=True)
            Prompt.ask("\n[dim]اضغط Enter للعودة إلى القائمة الرئيسية...[/dim]")
        elif choice == "3":
            run_single_series_scraping(embed_workers)
            Prompt.ask("\n[dim]اضغط Enter للعودة إلى القائمة الرئيسية...[/dim]")
        elif choice == "4":
            scrape_full_sitemap(workers=10)
            Prompt.ask("\n[dim]اضغط Enter للعودة إلى القائمة الرئيسية...[/dim]")
        elif choice == "5":
            console.print("\n[bold cyan]⚙️ تعديل إعدادات الثريدات:[/bold cyan]")
            series_workers = IntPrompt.ask("عدد ثريدات المسلسلات المتزامنة", default=series_workers)
            embed_workers = IntPrompt.ask("عدد ثريدات جلب سيرفرات الحلقات", default=embed_workers)
            console.print("[bold green]✔ تم تحديث الإعدادات بنجاح![/bold green]")
            time.sleep(1)
        elif choice == "6":
            console.print("\n[bold cyan]📜 آخر الأحداث المسجلة في scraper.log:[/bold cyan]")
            if os.path.exists(LOG_FILE):
                with open(LOG_FILE, "r", encoding="utf-8") as lf:
                    lines = lf.readlines()[-25:]
                    for l in lines:
                        console.print(f"[dim]{l.strip()}[/dim]")
            else:
                console.print("[yellow]ملف السجل فارغ حالياً.[/yellow]")
            Prompt.ask("\n[dim]اضغط Enter للعودة إلى القائمة الرئيسية...[/dim]")
        elif choice == "0":
            console.print("\n[bold green]👋 شكراً لك! تم الإغلاق بأمان.[/bold green]\n")
            break


if __name__ == "__main__":
    main_menu()
