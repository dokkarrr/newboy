import requests
import sqlite3
from datetime import datetime

DB = "data/output.db"

def init_db():
    conn = sqlite3.connect(DB)
    c = conn.cursor()
    c.execute("""
        CREATE TABLE IF NOT EXISTS urls (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            url TEXT UNIQUE,
            added_at TEXT
        )
    """)
    conn.commit()
    conn.close()

def save(url):
    conn = sqlite3.connect(DB)
    c = conn.cursor()
    try:
        c.execute(
            "INSERT INTO urls (url, added_at) VALUES (?, ?)",
            (url, datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        )
        conn.commit()
    except:
        pass
    conn.close()

def fetch():
    url = "https://example.com/sitemap.xml"
    return requests.get(url, timeout=10).text

def extract(xml):
    urls = []
    for line in xml.split():
        if "<loc>" in line:
            urls.append(line.replace("<loc>", "").replace("</loc>", ""))
    return urls

def main():
    print("Running sitemap...")
    init_db()

    xml = fetch()
    urls = extract(xml)

    for u in urls:
        save(u)

    print("Saved:", len(urls))

if __name__ == "__main__":
    main()
