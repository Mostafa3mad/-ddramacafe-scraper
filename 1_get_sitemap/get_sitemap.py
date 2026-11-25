import os
import re
import json
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
import requests

# ----------------- الإعدادات (Config) -----------------
BASE_DOMAIN = "https://ddramacafe-tv.mom"
START_URL = f"{BASE_DOMAIN}/moslslat.php"

# المجلد وملف الإخراج
OUTPUT_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "sitemap.json")

# عدد الاتصالات المتوازية لتسريع السحب
MAX_WORKERS = 8

# هل تريد المسلسلات العربية فقط؟ (False = كل المسلسلات بدون استثناء)
ARABIC_ONLY = False

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "ar,en-US;q=0.7,en;q=0.3"
}

def is_arabic_series(title: str) -> bool:
    """
    التحقق من أن اسم المسلسل عربي واستبعاد المسلسلات الأجنبية التي تحتوي على أحرف لاتينية
    """
    has_arabic = bool(re.search(r'[\u0600-\u06FF]', title))
    has_latin = bool(re.search(r'[a-zA-Z]', title))
    return has_arabic and not has_latin

def get_total_pages(session: requests.Session) -> int:
    """
    جلب إجمالي عدد الصفحات من صفحة البداية
    """
    print(f"[*] جاري الاتصال بـ {START_URL} لمعرفة إجمالي عدد الصفحات...")
    try:
        res = session.get(START_URL, headers=HEADERS, timeout=15)
        res.raise_for_status()
        
        # البحث عن أرقام الصفحات في روابط الترقيم
        pages = re.findall(r'moslslat\.php\?&amp;page=(\d+)|moslslat\.php\?&page=(\d+)', res.text)
        page_numbers = []
        for p1, p2 in pages:
            val = p1 or p2
            if val.isdigit():
                page_numbers.append(int(val))
        
        if page_numbers:
            total = max(page_numbers)
            print(f"[+] تم اكتشاف {total} صفحة مسلسلات.")
            return total
    except Exception as e:
        print(f"[-] حدث خطأ أثناء تحديد عدد الصفحات: {e}")
    
    print("[!] سيتم استخدام القيمة الافتراضية: 146 صفحة.")
    return 146

def fetch_page_series(session: requests.Session, page_num: int) -> list:
    """
    سحب المسلسلات من صفحة محددة
    """
    url = f"{BASE_DOMAIN}/moslslat.php?&page={page_num}"
    series_list = []
    
    for attempt in range(3):
        try:
            res = session.get(url, headers=HEADERS, timeout=15)
            if res.status_code == 200:
                html = res.text
                
                # استخراج كروت المسلسلات من عناصر li لربط كل مسلسل بصورته بدقة
                cards = re.findall(
                    r'<li[^>]*class=[\"\'][^\"\']*col-md-3[^\"\']*[\"\']>(.*?)</li>',
                    html,
                    re.DOTALL
                )
                
                seen_slugs = set()
                for card in cards:
                    link_m = re.search(
                        r'<a href=[\"\']([^\"]*view-serie\.php\?name=[^\"]*)[\"\'][^>]*title=[\"\']([^\"]*)[\"\']',
                        card
                    )
                    if not link_m:
                        continue
                    
                    link = link_m.group(1).strip()
                    title = link_m.group(2).strip()
                    
                    # استخراج صورة البوستر المحددة لهذا الكارت
                    img_m = re.search(r'(?:data-echo|src)=[\"\']([^\"\']*uploads/thumbs/[^\"\']+)[\"\']', card)
                    img_url = img_m.group(1).strip() if img_m else ""
                    
                    # توحيد الرابط إلى النطاق الفعال
                    clean_link = link
                    if not clean_link.startswith("http"):
                        clean_link = urllib.parse.urljoin(BASE_DOMAIN, clean_link)
                    else:
                        clean_link = re.sub(r'https?://[^/]+', BASE_DOMAIN, clean_link)
                    
                    # توحيد رابط الصورة إن وجد
                    if img_url:
                        if not img_url.startswith("http"):
                            img_url = urllib.parse.urljoin(BASE_DOMAIN, img_url)
                        else:
                            img_url = re.sub(r'https?://[^/]+', BASE_DOMAIN, img_url)
                    
                    # استخراج الاسم من المعامل name
                    slug = ""
                    if "name=" in clean_link:
                        slug = clean_link.split("name=")[-1]
                        slug_decoded = urllib.parse.unquote(slug)
                    else:
                        slug_decoded = title
                    
                    if slug_decoded in seen_slugs:
                        continue
                    seen_slugs.add(slug_decoded)
                    
                    # فلترة المسلسلات العربية إذا كان الخيار مفعلاً
                    if ARABIC_ONLY and not is_arabic_series(title):
                        continue
                    
                    series_list.append({
                        "name": title,
                        "url": clean_link,
                        "slug": slug_decoded,
                        "image": img_url
                    })
                
                return series_list
            time.sleep(1)
        except Exception as e:
            print(f"[-] Fetch error page {page_num}: {e}")
            time.sleep(2)
            
    return series_list

def main():
    session = requests.Session()
    
    total_pages = get_total_pages(session)
    print(f"[*] بدء سحب المسلسلات من صفحة 1 إلى {total_pages} (موازاة: {MAX_WORKERS} خيوط)...")
    
    all_series = {}
    completed_pages = 0
    start_time = time.time()
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_page = {
            executor.submit(fetch_page_series, session, p): p 
            for p in range(1, total_pages + 1)
        }
        
        for future in as_completed(future_to_page):
            p = future_to_page[future]
            completed_pages += 1
            try:
                page_results = future.result()
                for item in page_results:
                    # تفادي التكرار باستخدام الرابط كمعرّف
                    all_series[item["url"]] = item
            except Exception as e:
                print(f"[-] خطأ في معالجة الصفحة {p}: {e}")
                
            if completed_pages % 10 == 0 or completed_pages == total_pages:
                print(f"[{completed_pages}/{total_pages}] تم فحص {completed_pages} صفحة - المسلسلات المجمعة حتى الآن: {len(all_series)}")

    results_list = list(all_series.values())
    
    # حفظ النتائج في sitemap.json
    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(results_list, f, ensure_ascii=False, indent=2)

    elapsed = time.time() - start_time
    print("=" * 60)
    print(f"[+] تم الانتهاء بنجاح في {elapsed:.1f} ثانية!")
    print(f"[+] إجمالي المسلسلات المحفوظة: {len(results_list)}")
    print(f"[+] مسار الملف: {OUTPUT_FILE}")
    print("=" * 60)

if __name__ == "__main__":
    main()
