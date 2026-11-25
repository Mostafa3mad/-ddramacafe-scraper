import os
import re
import json
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

# ----------------- الإعدادات (Config) -----------------
BASE_DOMAIN = "https://ddramacafe-tv.mom"

# مسار مجلد المشروع ومسار ملف السايت ماب
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(SCRIPT_DIR)
SITEMAP_FILE = os.path.join(PROJECT_ROOT, "1_get_sitemap", "sitemap.json")

# المجلد الرئيسي لحفظ المسلسلات
SERIES_DOWNLOAD_DIR = os.path.join(PROJECT_ROOT, "series_download")

# عدد الاتصالات المتوازية (Threads)
MAX_WORKERS = 8

# هل تريد تحديد عدد مسلسلات للتجربة؟ (ضع رقماً مثل 10 للتجربة، أو None لسحب الكل)
LIMIT = None

# هل تريد سحب سيرفرات المشاهدة embed من صفحة play.php لكل حلقة؟
FETCH_EMBED_SERVERS = True
EMBED_WORKERS = 8

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ar,en-US;q=0.7,en;q=0.3"
}

def sanitize_folder_name(name: str) -> str:
    """
    تنظيف اسم المجلد من الرموز غير المسموحة في أنظمة الملفات
    """
    clean_name = re.sub(r'[\\/*?:"<>|]', '_', name)
    clean_name = re.sub(r'\s+', ' ', clean_name).strip()
    return clean_name or "unknown_series"

ARABIC_WORDS_TO_NUM = {
    'الاولى': 1, 'الأولى': 1, 'الاول': 1, 'الأول': 1,
    'الثانية': 2, 'الثاني': 2,
    'الثالثة': 3, 'الثالث': 3,
    'الرابعة': 4, 'الرابع': 4,
    'الخامسة': 5, 'الخامس': 5,
    'السادسة': 6, 'السادس': 6,
    'السابعة': 7, 'السابع': 7,
    'الثامنة': 8, 'الثامن': 8,
    'التاسعة': 9, 'التاسع': 9,
    'العاشرة': 10, 'العاشر': 10,
}

def extract_episode_number(title: str, fallback_idx: int) -> int:
    """
    استخراج رقم الحلقة من العنوان بدقة
    """
    # 1. البحث عن رقم بعد كلمة الحلقة أو حلقة أو Episode أو E
    m = re.search(r'(?:الحلقة|حلقة|Episode|Ep|E)\s*(\d+)', title, re.IGNORECASE)
    if m:
        return int(m.group(1))

    # 2. البحث عن الكلمات الترتيبية العربية (الأولى، الثانية...)
    for word, num in ARABIC_WORDS_TO_NUM.items():
        if word in title:
            return num

    # 3. أي رقم منفصل داخل العنوان
    digits = re.findall(r'\b(\d+)\b', title)
    if digits:
        return int(digits[-1])

    # 4. إذا لم يوجد أي رقم نستخدم ترتيب الحلقة
    return fallback_idx

def fetch_episode_embeds(session: requests.Session, vid: str) -> dict:
    """
    الدخول على صفحة play.php?vid=... واستخراج سيرفرات المشاهدة ومدة العرض والقسم
    """
    play_url = f"{BASE_DOMAIN}/play.php?vid={vid}"
    servers = {}
    duration = ""
    category = ""
    for attempt in range(2):
        try:
            res = session.get(play_url, headers=HEADERS, timeout=12)
            if res.status_code == 200:
                html = res.text
                matches = re.findall(r'<li[^>]*data-embed-url=[\"\']([^\"\']+)[\"\'][^>]*>.*?<strong>([^<]+)</strong>', html, re.DOTALL)
                for embed_url, server_name in matches:
                    clean_url = embed_url.strip()
                    if clean_url.startswith("//"):
                        clean_url = "https:" + clean_url
                    elif clean_url.startswith("/"):
                        clean_url = urllib.parse.urljoin(BASE_DOMAIN, clean_url)
                    servers[server_name.strip()] = clean_url
                
                cat_m = re.search(r'<span>\s*القسم\s*:\s*</span>\s*<span>\s*<a[^>]*>([^<]+)</a>', html)
                if cat_m:
                    category = cat_m.group(1).strip()
                dur_m = re.search(r'<span>\s*مدة\s*العرض\s*:\s*</span>\s*<span>([^<]+)</span>', html)
                if dur_m:
                    duration = dur_m.group(1).strip()

                return {"servers": servers, "duration": duration, "category": category}
        except Exception:
            time.sleep(1)
    return {"servers": servers, "duration": duration, "category": category}

def populate_episodes_embeds(session: requests.Session, episodes: list) -> tuple:
    """
    تعبئة سيرفرات المشاهدة embed ومدة العرض للحلقات بالتوازي
    """
    if not FETCH_EMBED_SERVERS or not episodes:
        return episodes, ""

    detected_category = ""
    lock = Lock()

    def _worker(ep):
        nonlocal detected_category
        vid = ep.get("vid") or ep["url"].split("vid=")[-1]
        data = fetch_episode_embeds(session, vid)
        ep["duration"] = data.get("duration", "")
        ep["servers"] = data.get("servers", {})
        ep.pop("vid", None)
        with lock:
            if not detected_category and data.get("category"):
                detected_category = data["category"]
        return ep

    with ThreadPoolExecutor(max_workers=min(EMBED_WORKERS, len(episodes))) as ex:
        episodes = list(ex.map(_worker, episodes))

    return episodes, detected_category

def check_existing_series_on_disk(folder_name: str) -> tuple:
    candidates = [os.path.join(SERIES_DOWNLOAD_DIR, folder_name)]
    try:
        for entry in os.listdir(SERIES_DOWNLOAD_DIR):
            cat_dir = os.path.join(SERIES_DOWNLOAD_DIR, entry)
            if os.path.isdir(cat_dir):
                candidates.append(os.path.join(cat_dir, folder_name))
    except Exception:
        pass

    for s_path in candidates:
        if not os.path.exists(s_path):
            continue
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

def fetch_series_details(session: requests.Session, series_item: dict) -> dict:
    """
    فتح صفحة المسلسل واستخراج كل الداتا والحلقات
    """
    series_name = series_item.get("name", "").strip()
    series_url = series_item.get("url", "").strip()
    series_image = series_item.get("image", "").strip()
    folder_name = sanitize_folder_name(series_name)

    # ميزة الاستئناف الشاملة:
    is_done, ep_count, s_count = check_existing_series_on_disk(folder_name)
    if is_done:
        return {"status": "skipped", "name": series_name, "count": ep_count, "seasons": s_count}

    # محاولة جلب صفحة المسلسل
    html = ""
    for attempt in range(3):
        try:
            res = session.get(series_url, headers=HEADERS, timeout=15)
            if res.status_code == 200:
                html = res.text
                break
            time.sleep(1)
        except Exception:
            time.sleep(1.5)

    if not html:
        return {"status": "failed", "name": series_name, "error": "Could not fetch page"}

    # 1. استخراج الاسم الكامل للمسلسل من وسم h1 في الصفحة
    h1_m = re.search(r'<h1 class=[\"\']title[\"\']>([^<]+)</h1>', html)
    if h1_m and h1_m.group(1).strip():
        series_name = h1_m.group(1).strip()
        # تحديث مسار المجلد بالاسم الكامل الجديد
        folder_name = sanitize_folder_name(series_name)
        series_folder = os.path.join(SERIES_DOWNLOAD_DIR, folder_name)
        info_json_path = os.path.join(series_folder, "info.json")
        cover_path = os.path.join(series_folder, "cover.jpg")

    # 2. استخراج وصف المسلسل
    desc_m = re.search(r'<div class=[\"\']pm-series-description[^\"]*[\"\']>.*?<p>(.*?)</p>', html, re.DOTALL)
    description = desc_m.group(1).strip() if desc_m else ""

    # 2. استخراج البوستر إن لم يكن متوفراً
    if not series_image:
        poster_m = re.search(r'<div class=[\"\']pm-poster-img[\"\']>.*?<img[^>]+src=[\"\']([^\"\']+)[\"\']', html, re.DOTALL)
        if poster_m:
            series_image = poster_m.group(1).strip()

    # 3. استخراج المواسم والحلقات
    buttons = re.findall(r'onclick=[\"\']openCity\(event,\s*[\'\"]([^\'\"]+)[\'\"]\)[\"\'][^>]*>([^<]+)</button>', html)
    season_names_map = {city_id: label.strip() for city_id, label in buttons}

    # البحث عن محتوى التبويبات لكل موسم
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

    # إذا لم توجد تبويبات مواسم، نستخرج الحلقات مباشرة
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

    # إنشاء المجلد الرئيسي للمسلسل
    os.makedirs(series_folder, exist_ok=True)

    # تحميل بيانات صورة البوستر في الذاكرة لاستخدامها
    cover_data = None
    if series_image:
        try:
            img_res = session.get(series_image, headers=HEADERS, timeout=15)
            if img_res.status_code == 200:
                cover_data = img_res.content
        except Exception:
            pass

    # إذا كان المسلسل يحتوي على أكثر من موسم (كذا موسم): ننشئ الملفات داخل مجلد كل موسم فقط
    if len(seasons) > 1:
        total_all_episodes = 0
        seasons_data = []
        detected_category = ""

        for s in seasons:
            s_name = s["season_name"]
            s_episodes, s_cat = populate_episodes_embeds(session, s["episodes"])
            if not detected_category and s_cat:
                detected_category = s_cat
            seasons_data.append((s_name, s_episodes))
            total_all_episodes += len(s_episodes)

        category_name = detected_category or "مسلسلات متنوعة"
        cat_folder = sanitize_folder_name(category_name)
        series_folder = os.path.join(SERIES_DOWNLOAD_DIR, cat_folder, folder_name)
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

        return {"status": "success", "name": series_name, "count": total_all_episodes, "seasons": len(seasons), "category": category_name}

    else:
        # موسم واحد فقط: الحلقات والغلاف في مجلد المسلسل
        single_season_eps = seasons[0]["episodes"] if seasons else []
        single_season_eps, detected_cat = populate_episodes_embeds(session, single_season_eps)
        category_name = detected_cat or "مسلسلات متنوعة"

        cat_folder = sanitize_folder_name(category_name)
        series_folder = os.path.join(SERIES_DOWNLOAD_DIR, cat_folder, folder_name)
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

        return {"status": "success", "name": series_name, "count": len(single_season_eps), "seasons": 1, "category": category_name}

def main():
    if not os.path.exists(SITEMAP_FILE):
        print(f"[-] خطأ: لم يتم العثور على ملف السايت ماب في: {SITEMAP_FILE}")
        print("[!] يرجى تشغيل اسكربت get_sitemap.py أولاً.")
        return

    print(f"[*] جاري قراءة المسلسلات من: {SITEMAP_FILE}")
    with open(SITEMAP_FILE, "r", encoding="utf-8") as f:
        series_list = json.load(f)

    total_series = len(series_list)
    print(f"[+] تم تحميل {total_series} مسلسل من ملف السايت ماب.")

    if LIMIT:
        series_list = series_list[:LIMIT]
        print(f"[!] تم تفعيل حد التجربة: سيتم معالجة أول {LIMIT} مسلسل فقط.")

    os.makedirs(SERIES_DOWNLOAD_DIR, exist_ok=True)
    print(f"[*] سيتم حفظ المسلسلات داخل المجلد: {SERIES_DOWNLOAD_DIR}")
    print(f"[*] بدء السحب عبر {MAX_WORKERS} خيوط معالجة متوازية...")

    session = requests.Session()
    success_count = 0
    skipped_count = 0
    failed_count = 0
    start_time = time.time()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_series = {
            executor.submit(fetch_series_details, session, item): item 
            for item in series_list
        }

        total_to_process = len(series_list)
        for i, future in enumerate(as_completed(future_to_series), 1):
            res = future.result()
            status = res.get("status")
            name = res.get("name")
            count = res.get("count", 0)

            seasons_cnt = res.get("seasons", 1)
            seasons_str = f" - {seasons_cnt} مواسم" if seasons_cnt > 1 else ""

            if status == "success":
                success_count += 1
                print(f"[{i}/{total_to_process}] [+] تم سحب: {name} ({count} حلقة{seasons_str})")
            elif status == "skipped":
                skipped_count += 1
                print(f"[{i}/{total_to_process}] [~] تم التخطي (موجود مسبقاً): {name} ({count} حلقة{seasons_str})")
            else:
                failed_count += 1
                print(f"[{i}/{total_to_process}] [-] فشل سحب: {name}")

    elapsed = time.time() - start_time
    print("=" * 60)
    print(f"[+] اكتملت العملية في {elapsed:.1f} ثانية!")
    print(f"[+] ناجح: {success_count} | تم التخطي: {skipped_count} | فاشل: {failed_count}")
    print(f"[+] المجلد الرئيسي: {SERIES_DOWNLOAD_DIR}")
    print("=" * 60)

if __name__ == "__main__":
    main()
