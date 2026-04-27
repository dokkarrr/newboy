import sys
import asyncio
import aiohttp
import xml.etree.ElementTree as ET
from urllib.parse import urljoin, urlparse
import pandas as pd
from datetime import datetime
import pytz
from tqdm.asyncio import tqdm_asyncio
from typing import List, Set, Dict
import os
from bs4 import BeautifulSoup
import re
from pathlib import Path
import logging
from PyQt6.QtWidgets import *
from PyQt6.QtCore import *
from PyQt6.QtGui import *
import qasync
from functools import partial
import requests
from concurrent.futures import ThreadPoolExecutor
import random
import sqlite3
from dateutil import parser as date_parser
import validators

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class WorkerSignals(QObject):
    """Defines signals available from a running worker thread"""
    finished = pyqtSignal()
    error = pyqtSignal(str)
    progress = pyqtSignal(int, str)
    log = pyqtSignal(str, str)
    progress_update = pyqtSignal(int, int, str)
    table_update = pyqtSignal(dict)
    extraction_complete = pyqtSignal(str, int, int)
    site_complete = pyqtSignal(str, bool)

class SitemapWorker(QRunnable):
    """Worker thread for sitemap extraction"""
    
    def __init__(self, sites: List[Dict], use_async: bool = False, process_percentage: float = 100.0):
        super().__init__()
        self.sites = sites
        self.use_async = use_async
        self.process_percentage = process_percentage
        self.signals = WorkerSignals()
        self.is_running = True
        self.setAutoDelete(True)
        
    @pyqtSlot()
    def run(self):
        """Run the extraction process for multiple sites"""
        try:
            for site in self.sites:
                if not self.is_running:
                    break
                    
                domain = site['domain']
                output_file = site['output_file']
                db_file = site['db_file']
                
                self.signals.log.emit(f"\n{'='*60}", "info")
                self.signals.log.emit(f"🌐 Processing site: {domain}", "info")
                self.signals.log.emit(f"📁 Excel: {output_file}", "info")
                self.signals.log.emit(f"🗄️ Database: {db_file}", "info")
                self.signals.log.emit(f"{'='*60}", "info")
                
                try:
                    if self.use_async:
                        loop = asyncio.new_event_loop()
                        asyncio.set_event_loop(loop)
                        try:
                            loop.run_until_complete(self.async_extract(domain, output_file, db_file))
                        finally:
                            loop.close()
                    else:
                        self.sync_extract(domain, output_file, db_file)
                    
                    self.signals.site_complete.emit(domain, True)
                except Exception as e:
                    self.signals.site_complete.emit(domain, False)
                    self.signals.error.emit(f"Failed to process {domain}: {str(e)}")
                    
        except Exception as e:
            self.signals.error.emit(str(e))
        finally:
            self.signals.finished.emit()
    
    async def async_extract(self, domain: str, output_file: str, db_file: str):
        """Ultra-fast asynchronous extraction"""
        extractor = UltraFastSitemapExtractor(domain, output_file, db_file, self.signals, self.process_percentage)
        await extractor.extract_all_sitemaps()
    
    def sync_extract(self, domain: str, output_file: str, db_file: str):
        """Normal synchronous extraction"""
        extractor = NormalSitemapExtractor(domain, output_file, db_file, self.signals, self.process_percentage)
        extractor.extract_all_sitemaps()

class UltraFastSitemapExtractor:
    """Ultra-fast asynchronous sitemap extractor"""
    
    def __init__(self, domain: str, output_file: str, db_file: str, signals: WorkerSignals, process_percentage: float = 100.0):
        self.domain = domain.rstrip('/')
        self.output_file = output_file
        self.db_file = db_file
        self.signals = signals
        self.process_percentage = process_percentage
        self.existing_urls = self.load_existing_urls()
        self.all_urls = set()
        self.urls_metadata = {}
        self.batch_size = 50
        self.semaphore = None
        
    def load_existing_urls(self) -> Set[str]:
        """Load existing URLs from Excel file"""
        if os.path.exists(self.output_file):
            try:
                df = pd.read_excel(self.output_file)
                existing = set(df['url'].tolist())
                self.signals.log.emit(f"📚 Loaded {len(existing)} existing URLs from Excel", "info")
                return existing
            except Exception as e:
                self.signals.log.emit(f"Error loading existing file: {e}", "error")
                return set()
        return set()
    
    def init_database(self):
        """Initialize SQLite database for news articles without source_url, word_count, created_at"""
        try:
            conn = sqlite3.connect(self.db_file)
            cursor = conn.cursor()
            
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS news_articles (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT UNIQUE,
                    title TEXT,
                    published_date TEXT,
                    article_content TEXT,
                    extracted_date TEXT
                )
            ''')
            
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_url ON news_articles(url)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_published_date ON news_articles(published_date)')
            
            conn.commit()
            conn.close()
            self.signals.log.emit(f"🗄️ Database initialized: {self.db_file}", "info")
        except Exception as e:
            self.signals.log.emit(f"Error initializing database: {e}", "error")
    
    async def fetch_robots_txt(self, session: aiohttp.ClientSession) -> str:
        """Fetch robots.txt from domain"""
        robots_url = f"{self.domain}/robots.txt"
        try:
            async with session.get(robots_url, timeout=10) as response:
                if response.status == 200:
                    return await response.text()
        except Exception as e:
            self.signals.log.emit(f"Could not fetch robots.txt: {e}", "warning")
        return ""
    
    def extract_sitemap_from_robots(self, robots_content: str) -> List[str]:
        """Extract sitemap URLs from robots.txt"""
        sitemaps = []
        pattern = r'[Ss]itemap:\s*(https?://\S+)'
        matches = re.findall(pattern, robots_content)
        
        if matches:
            sitemaps.extend(matches)
            self.signals.log.emit(f"🔍 Found {len(matches)} sitemap(s) in robots.txt", "info")
        else:
            default_sitemaps = [
                f"{self.domain}/sitemap.xml",
                f"{self.domain}/sitemap_index.xml",
                f"{self.domain}/sitemap/sitemap.xml",
                f"{self.domain}/sitemap/sitemap_index.xml",
                f"{self.domain}/sitemap-0.xml",
                f"{self.domain}/sitemap1.xml",
                f"{self.domain}/news_sitemap.xml",
                f"{self.domain}/sitemap_news.xml"
            ]
            sitemaps.extend(default_sitemaps)
            self.signals.log.emit("No sitemaps in robots.txt, trying common locations", "info")
            
        return list(set(sitemaps))
    
    async def fetch_sitemap(self, session: aiohttp.ClientSession, sitemap_url: str) -> tuple[str, str]:
        """Fetch sitemap XML content"""
        try:
            async with self.semaphore:
                async with session.get(sitemap_url, timeout=15) as response:
                    if response.status == 200:
                        content = await response.text()
                        return content, sitemap_url
                    else:
                        self.signals.log.emit(f"Failed to fetch {sitemap_url}: HTTP {response.status}", "warning")
        except Exception as e:
            self.signals.log.emit(f"Error fetching {sitemap_url}: {e}", "warning")
        return "", sitemap_url
    
    def parse_sitemap_with_metadata(self, content: str, sitemap_url: str) -> tuple[Set[str], Set[str], Dict]:
        """Parse sitemap XML and extract URLs with metadata"""
        urls = set()
        subsitemaps = set()
        url_metadata = {}
        
        try:
            root = ET.fromstring(content)
            
            namespaces = {
                'ns': 'http://www.sitemaps.org/schemas/sitemap/0.9',
                'news': 'http://www.google.com/schemas/sitemap-news/0.9',
                'image': 'http://www.google.com/schemas/sitemap-image/1.1',
                'video': 'http://www.google.com/schemas/sitemap-video/1.1'
            }
            
            if root.find('.//ns:sitemap', namespaces) is not None:
                for sitemap_elem in root.findall('.//ns:sitemap', namespaces):
                    loc = sitemap_elem.find('ns:loc', namespaces)
                    if loc is not None and loc.text:
                        subsitemaps.add(loc.text)
            else:
                for url_elem in root.findall('.//ns:url', namespaces):
                    loc = url_elem.find('ns:loc', namespaces)
                    if loc is not None and loc.text:
                        url = loc.text
                        urls.add(url)
                        
                        metadata = {}
                        
                        news_date_elem = url_elem.find('.//news:publication_date', namespaces)
                        if news_date_elem is not None and news_date_elem.text:
                            metadata['news_date'] = news_date_elem.text
                            
                        news_title_elem = url_elem.find('.//news:title', namespaces)
                        if news_title_elem is not None and news_title_elem.text:
                            metadata['news_title'] = news_title_elem.text
                        
                        lastmod_elem = url_elem.find('ns:lastmod', namespaces)
                        if lastmod_elem is not None and lastmod_elem.text:
                            metadata['lastmod'] = lastmod_elem.text
                        
                        date_from_url = self.extract_date_from_url(url)
                        if date_from_url:
                            metadata['url_date'] = date_from_url
                        
                        url_metadata[url] = metadata
                        
        except Exception as e:
            self.signals.log.emit(f"Error parsing sitemap XML: {e}", "error")
            
        return urls, subsitemaps, url_metadata
    
    def extract_date_from_url(self, url: str) -> str:
        """Extract date from URL pattern"""
        patterns = [
            r'/(\d{4})/(\d{1,2})/(\d{1,2})/',
            r'/(\d{4})-(\d{1,2})-(\d{1,2})/',
            r'/(\d{4})(\d{2})(\d{2})/',
            r'/(\d{4})[/-](\d{1,2})[/-](\d{1,2})'
        ]
        
        for pattern in patterns:
            match = re.search(pattern, url)
            if match:
                try:
                    year = int(match.group(1))
                    month = int(match.group(2))
                    day = int(match.group(3))
                    if 1900 <= year <= 2100 and 1 <= month <= 12 and 1 <= day <= 31:
                        date_obj = datetime(year, month, day)
                        return date_obj.strftime("%Y-%m-%d")
                except:
                    continue
        return None
    
    def parse_date_from_string(self, date_str: str) -> datetime:
        """Parse date from various string formats"""
        try:
            dt = date_parser.parse(date_str)
            return dt
        except:
            return None
    
    async def crawl_sitemap_tree(self, session: aiohttp.ClientSession, sitemap_url: str):
        """Recursively crawl sitemap tree"""
        visited_sitemaps = set()
        to_visit = [sitemap_url]
        
        while to_visit and len(visited_sitemaps) < 200:
            current = to_visit.pop(0)
            if current in visited_sitemaps:
                continue
                
            visited_sitemaps.add(current)
            self.signals.progress_update.emit(len(visited_sitemaps), len(to_visit) + len(visited_sitemaps), "Processing sitemaps")
            
            content, sitemap_url = await self.fetch_sitemap(session, current)
            if not content:
                continue
                
            urls, subsitemaps, url_metadata = self.parse_sitemap_with_metadata(content, current)
            
            for url in urls:
                if url not in self.existing_urls:
                    self.all_urls.add(url)
                    if url in url_metadata:
                        self.urls_metadata[url] = url_metadata[url]
            
            for submap in subsitemaps:
                if submap not in visited_sitemaps:
                    to_visit.append(submap)
    
    def select_urls_by_percentage(self, urls_list: List[str]) -> List[str]:
        """Select URLs based on percentage"""
        if self.process_percentage >= 100.0:
            return urls_list
        
        total_urls = len(urls_list)
        urls_to_process = max(1, int((self.process_percentage / 100.0) * total_urls))
        
        if urls_to_process < 1:
            urls_to_process = 1
            
        selected_urls = random.sample(urls_list, urls_to_process)
        
        self.signals.log.emit(f"🎯 Processing {self.process_percentage}% of total URLs ({urls_to_process}/{total_urls})", "info")
        
        return selected_urls
    
    def extract_date_from_article_content(self, article_content: str) -> datetime:
        """Extract date from article content using various patterns"""
        if not article_content:
            return None
        
        # Common date patterns in article content
        date_patterns = [
            # Full date formats
            r'(\d{1,2})\s+(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{4})',
            r'(\d{1,2})\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(\d{4})',
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2}),?\s+(\d{4})',
            r'(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(\d{1,2}),?\s+(\d{4})',
            r'(\d{4})-(\d{2})-(\d{2})',
            r'(\d{2})/(\d{2})/(\d{4})',
            r'(\d{2})\.(\d{2})\.(\d{4})',
            r'(\d{4})/(\d{2})/(\d{2})',
            # Date with time
            r'(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})',
            r'(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})',
        ]
        
        for pattern in date_patterns:
            match = re.search(pattern, article_content, re.IGNORECASE)
            if match:
                try:
                    # Handle different group structures
                    if len(match.groups()) == 3:
                        if match.group(1).isdigit() and match.group(3).isdigit():
                            # Numeric date
                            day = int(match.group(1))
                            month = self.get_month_number(match.group(2))
                            year = int(match.group(3))
                            if 1900 <= year <= 2100 and 1 <= month <= 12 and 1 <= day <= 31:
                                return datetime(year, month, day)
                        elif match.group(1).isalpha():
                            # Month name first
                            month = self.get_month_number(match.group(1))
                            day = int(match.group(2))
                            year = int(match.group(3))
                            if 1900 <= year <= 2100 and 1 <= month <= 12 and 1 <= day <= 31:
                                return datetime(year, month, day)
                    elif len(match.groups()) == 1:
                        # Single group match (ISO format)
                        dt = self.parse_date_from_string(match.group(1))
                        if dt and dt.year > 2000:
                            return dt
                except:
                    continue
        
        return None
    
    def get_month_number(self, month_str: str) -> int:
        """Convert month name to number"""
        months = {
            'january': 1, 'jan': 1,
            'february': 2, 'feb': 2,
            'march': 3, 'mar': 3,
            'april': 4, 'apr': 4,
            'may': 5,
            'june': 6, 'jun': 6,
            'july': 7, 'jul': 7,
            'august': 8, 'aug': 8,
            'september': 9, 'sep': 9,
            'october': 10, 'oct': 10,
            'november': 11, 'nov': 11,
            'december': 12, 'dec': 12
        }
        return months.get(month_str.lower(), 1)
    
    def get_best_published_date(self, url: str, metadata: Dict, article_content: str = "", soup: BeautifulSoup = None) -> str:
        """Get the best available published date from multiple sources"""
        best_date = None
        date_source = None
        
        # Priority 1: News date from sitemap
        if 'news_date' in metadata and metadata['news_date']:
            parsed = self.parse_date_from_string(metadata['news_date'])
            if parsed and parsed.year > 2000:
                best_date = parsed
                date_source = "news_tag"
                self.signals.log.emit(f"📰 Using news date from sitemap: {metadata['news_date']}", "info")
        
        # Priority 2: Date from URL pattern
        if not best_date and 'url_date' in metadata and metadata['url_date']:
            parsed = self.parse_date_from_string(metadata['url_date'])
            if parsed:
                best_date = parsed
                date_source = "url_pattern"
                self.signals.log.emit(f"🔗 Using date from URL pattern: {metadata['url_date']}", "info")
        
        # Priority 3: Lastmod from sitemap
        if not best_date and 'lastmod' in metadata and metadata['lastmod']:
            parsed = self.parse_date_from_string(metadata['lastmod'])
            if parsed:
                best_date = parsed
                date_source = "lastmod"
                self.signals.log.emit(f"📅 Using lastmod date: {metadata['lastmod']}", "info")
        
        # Priority 4: Extract from article content
        if not best_date and article_content:
            parsed = self.extract_date_from_article_content(article_content)
            if parsed:
                best_date = parsed
                date_source = "article_content"
                self.signals.log.emit(f"📄 Extracted date from article content: {parsed.strftime('%Y-%m-%d')}", "info")
        
        # Priority 5: Extract from HTML if soup provided
        if not best_date and soup:
            html_date = self.extract_date_from_html(soup)
            if html_date:
                best_date = html_date
                date_source = "html_meta"
                self.signals.log.emit(f"🌐 Extracted date from HTML meta: {html_date.strftime('%Y-%m-%d')}", "info")
        
        # If no date found, use None (will be empty in database)
        if not best_date:
            self.signals.log.emit(f"⚠️ No date found for {url[:80]}", "warning")
            return ""
        
        return best_date.strftime("%d %b %Y, %I:%M %p")
    
    def extract_date_from_html(self, soup: BeautifulSoup) -> datetime:
        """Extract date from HTML meta tags"""
        date_patterns = [
            ('meta[property="article:published_time"]', 'content'),
            ('meta[name="article:published_time"]', 'content'),
            ('meta[name="date"]', 'content'),
            ('meta[property="og:article:published_time"]', 'content'),
            ('meta[name="published_date"]', 'content'),
            ('meta[name="publish_date"]', 'content'),
            ('time[datetime]', 'datetime'),
            ('[itemprop="datePublished"]', 'content'),
        ]
        
        for selector, attr in date_patterns:
            try:
                elements = soup.select(selector)
                for elem in elements:
                    if attr:
                        date_str = elem.get(attr, '')
                    else:
                        date_str = elem.get_text(strip=True)
                    
                    if date_str:
                        parsed = self.parse_date_from_string(date_str)
                        if parsed and parsed.year > 2000:
                            return parsed
            except:
                continue
        
        return None
    
    def extract_article_content(self, soup: BeautifulSoup) -> str:
        """Extract article content from <p> tags"""
        article_paragraphs = []
        
        paragraphs = soup.find_all('p')
        
        for p in paragraphs:
            text = p.get_text(strip=True)
            if text and len(text) > 20:
                article_paragraphs.append(text)
        
        article_selectors = [
            'article', '[class*="article"]', '[class*="content"]',
            '[class*="post"]', '[class*="story"]', '[id*="article"]',
            '[id*="content"]', 'main', '.entry-content', '.post-content'
        ]
        
        for selector in article_selectors:
            try:
                containers = soup.select(selector)
                for container in containers:
                    container_paragraphs = container.find_all('p')
                    for p in container_paragraphs:
                        text = p.get_text(strip=True)
                        if text and len(text) > 20 and text not in article_paragraphs:
                            article_paragraphs.append(text)
            except:
                continue
        
        if article_paragraphs:
            article_text = '\n\n'.join(article_paragraphs)
            if len(article_text) > 10000:
                article_text = article_text[:10000] + "..."
            return article_text
        
        return ""
    
    def extract_title(self, soup: BeautifulSoup, metadata: Dict) -> str:
        """Extract title from H1 tag or title tag"""
        title = ""
        
        if 'news_title' in metadata and metadata['news_title']:
            title = metadata['news_title']
            self.signals.log.emit(f"📰 Using news title from sitemap", "info")
        
        if not title:
            h1_tag = soup.find('h1')
            if h1_tag and h1_tag.get_text(strip=True):
                title = h1_tag.get_text(strip=True)[:500]
                self.signals.log.emit(f"📌 Using H1 tag as title", "info")
        
        if not title:
            title_tag = soup.find('title')
            if title_tag and title_tag.get_text(strip=True):
                title = title_tag.get_text(strip=True)[:500]
                self.signals.log.emit(f"🏷️ Using meta title as title", "info")
        
        return title
    
    async def extract_page_metadata_async(self, session: aiohttp.ClientSession, url: str) -> Dict:
        """Extract page metadata"""
        metadata = {
            'url': url,
            'title': '',
            'published_date': '',
            'article_content': ''
        }
        
        try:
            async with self.semaphore:
                async with session.get(url, timeout=10, headers={
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
                }) as response:
                    if response.status == 200:
                        html = await response.text()
                        soup = BeautifulSoup(html, 'html.parser')
                        
                        url_metadata = self.urls_metadata.get(url, {})
                        metadata['title'] = self.extract_title(soup, url_metadata)
                        metadata['article_content'] = self.extract_article_content(soup)
                        
                        # Get published date (pass article content for extraction)
                        metadata['published_date'] = self.get_best_published_date(
                            url, url_metadata, metadata['article_content'], soup
                        )
                        
                        if metadata['article_content']:
                            word_count = len(metadata['article_content'].split())
                            self.signals.log.emit(f"📄 Extracted {word_count} words from {url[:80]}...", "info")
                        
        except Exception as e:
            self.signals.log.emit(f"Error extracting from {url[:80]}: {e}", "warning")
            
        return metadata
    
    async def process_all_urls_ultrafast(self):
        """Process all URLs with ultra-fast concurrent requests"""
        all_new_urls = [url for url in self.all_urls if url not in self.existing_urls]
        
        if not all_new_urls:
            self.signals.log.emit("No new URLs to process", "info")
            return []
        
        urls_to_process = self.select_urls_by_percentage(all_new_urls)
        
        self.signals.log.emit(f"🚀 Processing {len(urls_to_process)} new URLs ultra-fast...", "info")
        
        results = []
        async with aiohttp.ClientSession() as session:
            for i in range(0, len(urls_to_process), self.batch_size):
                batch = urls_to_process[i:i + self.batch_size]
                tasks = [self.extract_page_metadata_async(session, url) for url in batch]
                batch_results = await asyncio.gather(*tasks, return_exceptions=True)
                
                for result in batch_results:
                    if isinstance(result, dict):
                        results.append(result)
                
                self.signals.progress_update.emit(i + len(batch), len(urls_to_process), "Extracting metadata")
        
        return results
    
    def save_to_database(self, metadata_list: List[Dict]):
        """Save news articles to SQLite database (without source_url, word_count, created_at)"""
        try:
            conn = sqlite3.connect(self.db_file)
            cursor = conn.cursor()
            
            new_count = 0
            for metadata in metadata_list:
                if metadata['article_content']:
                    try:
                        cursor.execute('''
                            INSERT OR IGNORE INTO news_articles 
                            (url, title, published_date, article_content, extracted_date)
                            VALUES (?, ?, ?, ?, ?)
                        ''', (
                            metadata['url'],
                            metadata['title'][:500] if metadata['title'] else '',
                            metadata['published_date'] if metadata['published_date'] else None,
                            metadata['article_content'],
                            datetime.now().isoformat()
                        ))
                        if cursor.rowcount > 0:
                            new_count += 1
                    except Exception as e:
                        self.signals.log.emit(f"Error saving {metadata['url']} to DB: {e}", "warning")
            
            conn.commit()
            conn.close()
            
            if new_count > 0:
                self.signals.log.emit(f"💾 Saved {new_count} news articles to database: {self.db_file}", "success")
            
        except Exception as e:
            self.signals.log.emit(f"Error saving to database: {e}", "error")
    
    def save_to_excel(self, metadata_list: List[Dict]):
        """Save to Excel file"""
        if os.path.exists(self.output_file):
            existing_df = pd.read_excel(self.output_file)
            all_data = existing_df.to_dict('records')
        else:
            all_data = []
        
        new_count = 0
        for metadata in metadata_list:
            if metadata['url'] not in self.existing_urls:
                all_data.append({
                    'serial': len(all_data) + 1,
                    'url': metadata['url'],
                    'title': metadata.get('title', ''),
                    'published_date': metadata.get('published_date', '')
                })
                new_count += 1
        
        if all_data:
            df = pd.DataFrame(all_data)
            df = df[['serial', 'url', 'title', 'published_date']]
            df.to_excel(self.output_file, index=False)
            self.signals.log.emit(f"✅ Saved {new_count} new URLs to Excel: {self.output_file}", "success")
        else:
            self.signals.log.emit("No new data to save to Excel", "info")
    
    async def extract_all_sitemaps(self):
        """Main extraction method"""
        self.semaphore = asyncio.Semaphore(50)
        
        self.init_database()
        
        self.signals.log.emit(f"🌐 Starting ultra-fast extraction for {self.domain}", "info")
        self.signals.log.emit(f"📊 Processing mode: {self.process_percentage}% of total URLs", "info")
        
        async with aiohttp.ClientSession() as session:
            robots_content = await self.fetch_robots_txt(session)
            sitemap_list = self.extract_sitemap_from_robots(robots_content)
            
            if not sitemap_list:
                self.signals.error.emit("No sitemaps found! Make sure the website has sitemaps.")
                return
            
            self.signals.log.emit(f"📑 Processing {len(sitemap_list)} sitemap(s)...", "info")
            
            for sitemap in sitemap_list:
                await self.crawl_sitemap_tree(session, sitemap)
            
            self.signals.log.emit(f"📊 Total unique URLs found: {len(self.all_urls)}", "info")
            
            metadata_results = await self.process_all_urls_ultrafast()
            
            self.save_to_excel(metadata_results)
            self.save_to_database(metadata_results)
            
            news_dates_found = sum(1 for m in metadata_results if 'news_date' in self.urls_metadata.get(m['url'], {}))
            url_dates_found = sum(1 for m in metadata_results if 'url_date' in self.urls_metadata.get(m['url'], {}))
            articles_with_content = sum(1 for m in metadata_results if m['article_content'])
            
            self.signals.log.emit(f"📊 Statistics for {self.domain}:", "info")
            self.signals.log.emit(f"   - News dates from sitemap: {news_dates_found}", "info")
            self.signals.log.emit(f"   - Dates from URL patterns: {url_dates_found}", "info")
            self.signals.log.emit(f"   - Articles with full content: {articles_with_content}", "info")
            
            self.signals.extraction_complete.emit(self.domain, len(metadata_results), len(self.all_urls))

class NormalSitemapExtractor:
    """Normal synchronous sitemap extractor"""
    
    def __init__(self, domain: str, output_file: str, db_file: str, signals: WorkerSignals, process_percentage: float = 100.0):
        self.domain = domain.rstrip('/')
        self.output_file = output_file
        self.db_file = db_file
        self.signals = signals
        self.process_percentage = process_percentage
        self.existing_urls = self.load_existing_urls()
        self.all_urls = set()
        self.urls_metadata = {}
        
    def load_existing_urls(self) -> Set[str]:
        """Load existing URLs from Excel file"""
        if os.path.exists(self.output_file):
            try:
                df = pd.read_excel(self.output_file)
                existing = set(df['url'].tolist())
                self.signals.log.emit(f"Loaded {len(existing)} existing URLs", "info")
                return existing
            except Exception as e:
                self.signals.log.emit(f"Error loading existing file: {e}", "error")
                return set()
        return set()
    
    def init_database(self):
        """Initialize SQLite database (without source_url, word_count, created_at)"""
        try:
            conn = sqlite3.connect(self.db_file)
            cursor = conn.cursor()
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS news_articles (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    url TEXT UNIQUE,
                    title TEXT,
                    published_date TEXT,
                    article_content TEXT,
                    extracted_date TEXT
                )
            ''')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_url ON news_articles(url)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_published_date ON news_articles(published_date)')
            conn.commit()
            conn.close()
            self.signals.log.emit(f"Database initialized: {self.db_file}", "info")
        except Exception as e:
            self.signals.log.emit(f"Error initializing database: {e}", "error")
    
    def select_urls_by_percentage(self, urls_list: List[str]) -> List[str]:
        """Select URLs based on percentage"""
        if self.process_percentage >= 100.0:
            return urls_list
        
        total_urls = len(urls_list)
        urls_to_process = max(1, int((self.process_percentage / 100.0) * total_urls))
        
        if urls_to_process < 1:
            urls_to_process = 1
            
        selected_urls = random.sample(urls_list, urls_to_process)
        
        self.signals.log.emit(f"Processing {self.process_percentage}% of total URLs ({urls_to_process}/{total_urls})", "info")
        
        return selected_urls
    
    def fetch_robots_txt(self) -> str:
        """Fetch robots.txt"""
        robots_url = f"{self.domain}/robots.txt"
        try:
            response = requests.get(robots_url, timeout=10)
            if response.status_code == 200:
                return response.text
        except Exception as e:
            self.signals.log.emit(f"Could not fetch robots.txt: {e}", "warning")
        return ""
    
    def extract_sitemap_from_robots(self, robots_content: str) -> List[str]:
        """Extract sitemap URLs"""
        sitemaps = []
        pattern = r'[Ss]itemap:\s*(https?://\S+)'
        matches = re.findall(pattern, robots_content)
        
        if matches:
            sitemaps.extend(matches)
            self.signals.log.emit(f"Found {len(matches)} sitemap(s) in robots.txt", "info")
        else:
            default_sitemaps = [
                f"{self.domain}/sitemap.xml",
                f"{self.domain}/sitemap_index.xml",
                f"{self.domain}/sitemap/sitemap.xml",
                f"{self.domain}/news_sitemap.xml"
            ]
            sitemaps.extend(default_sitemaps)
            self.signals.log.emit("No sitemaps in robots.txt, trying common locations", "info")
            
        return list(set(sitemaps))
    
    def fetch_sitemap(self, sitemap_url: str) -> tuple[str, str]:
        """Fetch sitemap"""
        try:
            response = requests.get(sitemap_url, timeout=15)
            if response.status_code == 200:
                return response.text, sitemap_url
        except Exception as e:
            self.signals.log.emit(f"Error fetching {sitemap_url}: {e}", "warning")
        return "", sitemap_url
    
    def parse_sitemap_with_metadata(self, content: str) -> tuple[Set[str], Set[str], Dict]:
        """Parse sitemap"""
        urls = set()
        subsitemaps = set()
        url_metadata = {}
        
        try:
            root = ET.fromstring(content)
            namespaces = {
                'ns': 'http://www.sitemaps.org/schemas/sitemap/0.9',
                'news': 'http://www.google.com/schemas/sitemap-news/0.9'
            }
            
            if root.find('.//ns:sitemap', namespaces) is not None:
                for sitemap_elem in root.findall('.//ns:sitemap', namespaces):
                    loc = sitemap_elem.find('ns:loc', namespaces)
                    if loc is not None and loc.text:
                        subsitemaps.add(loc.text)
            else:
                for url_elem in root.findall('.//ns:url', namespaces):
                    loc = url_elem.find('ns:loc', namespaces)
                    if loc is not None and loc.text:
                        url = loc.text
                        urls.add(url)
                        
                        metadata = {}
                        news_date_elem = url_elem.find('.//news:publication_date', namespaces)
                        if news_date_elem is not None and news_date_elem.text:
                            metadata['news_date'] = news_date_elem.text
                        
                        url_metadata[url] = metadata
        except Exception as e:
            self.signals.log.emit(f"Error parsing sitemap: {e}", "error")
            
        return urls, subsitemaps, url_metadata
    
    def extract_date_from_url(self, url: str) -> str:
        """Extract date from URL"""
        patterns = [
            r'/(\d{4})/(\d{1,2})/(\d{1,2})/',
            r'/(\d{4})-(\d{1,2})-(\d{1,2})/'
        ]
        
        for pattern in patterns:
            match = re.search(pattern, url)
            if match:
                try:
                    year = int(match.group(1))
                    month = int(match.group(2))
                    day = int(match.group(3))
                    if 1900 <= year <= 2100 and 1 <= month <= 12 and 1 <= day <= 31:
                        return f"{year}-{month:02d}-{day:02d}"
                except:
                    continue
        return None
    
    def parse_date_from_string(self, date_str: str) -> datetime:
        """Parse date string"""
        try:
            dt = date_parser.parse(date_str)
            return dt
        except:
            return None
    
    def extract_date_from_article_content(self, article_content: str) -> datetime:
        """Extract date from article content"""
        if not article_content:
            return None
        
        date_patterns = [
            r'(\d{1,2})\s+(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{4})',
            r'(\d{1,2})\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\s+(\d{4})',
            r'(January|February|March|April|May|June|July|August|September|October|November|December)\s+(\d{1,2}),?\s+(\d{4})',
            r'(\d{4})-(\d{2})-(\d{2})',
            r'(\d{2})/(\d{2})/(\d{4})',
            r'(\d{4})/(\d{2})/(\d{2})',
        ]
        
        for pattern in date_patterns:
            match = re.search(pattern, article_content, re.IGNORECASE)
            if match:
                try:
                    if len(match.groups()) == 3:
                        if match.group(1).isdigit() and match.group(3).isdigit():
                            day = int(match.group(1))
                            month = self.get_month_number(match.group(2))
                            year = int(match.group(3))
                            return datetime(year, month, day)
                except:
                    continue
        return None
    
    def get_month_number(self, month_str: str) -> int:
        """Convert month name to number"""
        months = {
            'january': 1, 'jan': 1, 'february': 2, 'feb': 2,
            'march': 3, 'mar': 3, 'april': 4, 'apr': 4,
            'may': 5, 'june': 6, 'jun': 6, 'july': 7, 'jul': 7,
            'august': 8, 'aug': 8, 'september': 9, 'sep': 9,
            'october': 10, 'oct': 10, 'november': 11, 'nov': 11,
            'december': 12, 'dec': 12
        }
        return months.get(month_str.lower(), 1)
    
    def get_best_published_date(self, url: str, metadata: Dict, article_content: str = "") -> str:
        """Get best published date"""
        best_date = None
        
        if 'news_date' in metadata and metadata['news_date']:
            try:
                dt = self.parse_date_from_string(metadata['news_date'])
                if dt and dt.year > 2000:
                    best_date = dt
            except:
                pass
        
        if not best_date:
            date_from_url = self.extract_date_from_url(url)
            if date_from_url:
                try:
                    dt = self.parse_date_from_string(date_from_url)
                    best_date = dt
                except:
                    pass
        
        if not best_date and article_content:
            dt = self.extract_date_from_article_content(article_content)
            if dt:
                best_date = dt
        
        if not best_date:
            return ""
        
        return best_date.strftime("%d %b %Y, %I:%M %p")
    
    def extract_article_content(self, soup: BeautifulSoup) -> str:
        """Extract article content from <p> tags"""
        article_paragraphs = []
        
        paragraphs = soup.find_all('p')
        
        for p in paragraphs:
            text = p.get_text(strip=True)
            if text and len(text) > 20:
                article_paragraphs.append(text)
        
        article_selectors = [
            'article', '[class*="article"]', '[class*="content"]',
            '[class*="post"]', 'main', '.entry-content'
        ]
        
        for selector in article_selectors:
            try:
                containers = soup.select(selector)
                for container in containers:
                    container_paragraphs = container.find_all('p')
                    for p in container_paragraphs:
                        text = p.get_text(strip=True)
                        if text and len(text) > 20 and text not in article_paragraphs:
                            article_paragraphs.append(text)
            except:
                continue
        
        if article_paragraphs:
            article_text = '\n\n'.join(article_paragraphs)
            if len(article_text) > 10000:
                article_text = article_text[:10000] + "..."
            return article_text
        
        return ""
    
    def extract_title(self, soup: BeautifulSoup) -> str:
        """Extract title"""
        h1_tag = soup.find('h1')
        if h1_tag and h1_tag.get_text(strip=True):
            return h1_tag.get_text(strip=True)[:500]
        
        title_tag = soup.find('title')
        if title_tag and title_tag.get_text(strip=True):
            return title_tag.get_text(strip=True)[:500]
        
        return ""
    
    def extract_page_metadata(self, url: str) -> Dict:
        """Extract page metadata"""
        metadata = {
            'url': url,
            'title': '',
            'published_date': '',
            'article_content': ''
        }
        
        try:
            response = requests.get(url, timeout=10, headers={
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
            })
            if response.status_code == 200:
                soup = BeautifulSoup(response.text, 'html.parser')
                
                metadata['title'] = self.extract_title(soup)
                metadata['article_content'] = self.extract_article_content(soup)
                
                url_metadata = self.urls_metadata.get(url, {})
                metadata['published_date'] = self.get_best_published_date(url, url_metadata, metadata['article_content'])
        except Exception:
            pass
            
        return metadata
    
    def crawl_sitemap_tree(self, sitemap_url: str):
        """Crawl sitemap tree"""
        visited_sitemaps = set()
        to_visit = [sitemap_url]
        
        while to_visit:
            current = to_visit.pop(0)
            if current in visited_sitemaps:
                continue
                
            visited_sitemaps.add(current)
            self.signals.progress_update.emit(len(visited_sitemaps), len(to_visit) + len(visited_sitemaps), "Processing sitemaps")
            
            content, _ = self.fetch_sitemap(current)
            if not content:
                continue
                
            urls, subsitemaps, url_metadata = self.parse_sitemap_with_metadata(content)
            
            for url in urls:
                if url not in self.existing_urls:
                    self.all_urls.add(url)
                    if url in url_metadata:
                        self.urls_metadata[url] = url_metadata[url]
            
            for submap in subsitemaps:
                if submap not in visited_sitemaps:
                    to_visit.append(submap)
    
    def process_all_urls(self):
        """Process all URLs"""
        all_new_urls = [url for url in self.all_urls if url not in self.existing_urls]
        
        if not all_new_urls:
            return []
        
        urls_to_process = self.select_urls_by_percentage(all_new_urls)
        
        self.signals.log.emit(f"Processing {len(urls_to_process)} URLs...", "info")
        
        results = []
        for i, url in enumerate(urls_to_process):
            metadata = self.extract_page_metadata(url)
            results.append(metadata)
            self.signals.progress_update.emit(i + 1, len(urls_to_process), "Extracting metadata")
        
        return results
    
    def save_to_excel(self, metadata_list: List[Dict]):
        """Save to Excel"""
        if os.path.exists(self.output_file):
            existing_df = pd.read_excel(self.output_file)
            all_data = existing_df.to_dict('records')
        else:
            all_data = []
        
        for metadata in metadata_list:
            if metadata['url'] not in self.existing_urls:
                all_data.append({
                    'serial': len(all_data) + 1,
                    'url': metadata['url'],
                    'title': metadata.get('title', ''),
                    'published_date': metadata.get('published_date', '')
                })
        
        if all_data:
            df = pd.DataFrame(all_data)
            df = df[['serial', 'url', 'title', 'published_date']]
            df.to_excel(self.output_file, index=False)
            self.signals.log.emit(f"Data saved to {self.output_file}", "success")
    
    def save_to_database(self, metadata_list: List[Dict]):
        """Save to database (without source_url, word_count, created_at)"""
        try:
            conn = sqlite3.connect(self.db_file)
            cursor = conn.cursor()
            
            for metadata in metadata_list:
                if metadata['article_content']:
                    cursor.execute('''
                        INSERT OR IGNORE INTO news_articles 
                        (url, title, published_date, article_content, extracted_date)
                        VALUES (?, ?, ?, ?, ?)
                    ''', (
                        metadata['url'],
                        metadata['title'][:500] if metadata['title'] else '',
                        metadata['published_date'] if metadata['published_date'] else None,
                        metadata['article_content'],
                        datetime.now().isoformat()
                    ))
            
            conn.commit()
            conn.close()
            self.signals.log.emit(f"Data saved to database: {self.db_file}", "success")
        except Exception as e:
            self.signals.log.emit(f"Error saving to database: {e}", "error")
    
    def extract_all_sitemaps(self):
        """Main extraction method"""
        try:
            self.init_database()
            
            self.signals.log.emit(f"Starting normal extraction for {self.domain}", "info")
            self.signals.log.emit(f"Processing mode: {self.process_percentage}% of total URLs", "info")
            
            robots_content = self.fetch_robots_txt()
            sitemap_list = self.extract_sitemap_from_robots(robots_content)
            
            if not sitemap_list:
                self.signals.error.emit("No sitemaps found!")
                return
            
            self.signals.log.emit(f"Processing {len(sitemap_list)} sitemap(s)...", "info")
            
            for sitemap in sitemap_list:
                self.crawl_sitemap_tree(sitemap)
            
            self.signals.log.emit(f"Total unique URLs found: {len(self.all_urls)}", "info")
            
            metadata_results = self.process_all_urls()
            self.save_to_excel(metadata_results)
            self.save_to_database(metadata_results)
            self.signals.extraction_complete.emit(self.domain, len(metadata_results), len(self.all_urls))
            
        except Exception as e:
            self.signals.error.emit(f"Extraction failed: {str(e)}")

# [Rest of the GUI classes remain the same as previous version...]
# AddSitesDialog, SiteListWidget, MainWindow, SitemapExtractorApp classes
# (keeping them identical to the previous version)

class AddSitesDialog(QDialog):
    """Dialog for adding single or multiple sites at once"""
    
    def __init__(self, parent=None):
        super().__init__(parent)
        self.setWindowTitle("Add Websites")
        self.setModal(True)
        self.setMinimumSize(600, 500)
        self.init_ui()
    
    def init_ui(self):
        layout = QVBoxLayout()
        
        # Tab widget for different input methods
        tab_widget = QTabWidget()
        
        # Single site tab
        single_tab = QWidget()
        single_layout = QVBoxLayout(single_tab)
        
        single_layout.addWidget(QLabel("Enter website URL:"))
        self.single_url = QLineEdit()
        self.single_url.setPlaceholderText("https://example.com")
        single_layout.addWidget(self.single_url)
        
        self.single_custom_naming = QCheckBox("Use custom file naming")
        single_layout.addWidget(self.single_custom_naming)
        
        excel_layout = QHBoxLayout()
        excel_layout.addWidget(QLabel("Excel file:"))
        self.single_excel = QLineEdit()
        self.single_excel.setPlaceholderText("example.xlsx")
        self.single_excel.setEnabled(False)
        excel_layout.addWidget(self.single_excel)
        single_layout.addLayout(excel_layout)
        
        db_layout = QHBoxLayout()
        db_layout.addWidget(QLabel("Database file:"))
        self.single_db = QLineEdit()
        self.single_db.setPlaceholderText("example.db")
        self.single_db.setEnabled(False)
        db_layout.addWidget(self.single_db)
        single_layout.addLayout(db_layout)
        
        self.single_custom_naming.toggled.connect(lambda checked: self.single_excel.setEnabled(checked))
        self.single_custom_naming.toggled.connect(lambda checked: self.single_db.setEnabled(checked))
        
        single_layout.addStretch()
        tab_widget.addTab(single_tab, "Single Site")
        
        # Multiple sites tab
        multi_tab = QWidget()
        multi_layout = QVBoxLayout(multi_tab)
        
        multi_layout.addWidget(QLabel("Enter multiple websites (one per line):"))
        self.multi_urls = QTextEdit()
        self.multi_urls.setPlaceholderText("https://example1.com\nhttps://example2.com\nhttps://example3.com")
        self.multi_urls.setMaximumHeight(150)
        multi_layout.addWidget(self.multi_urls)
        
        self.multi_custom_naming = QCheckBox("Use custom naming pattern")
        multi_layout.addWidget(self.multi_custom_naming)
        
        pattern_layout = QGridLayout()
        pattern_layout.addWidget(QLabel("Excel prefix:"), 0, 0)
        self.multi_excel_prefix = QLineEdit()
        self.multi_excel_prefix.setPlaceholderText("site_")
        self.multi_excel_prefix.setEnabled(False)
        pattern_layout.addWidget(self.multi_excel_prefix, 0, 1)
        
        pattern_layout.addWidget(QLabel("DB prefix:"), 1, 0)
        self.multi_db_prefix = QLineEdit()
        self.multi_db_prefix.setPlaceholderText("site_")
        self.multi_db_prefix.setEnabled(False)
        pattern_layout.addWidget(self.multi_db_prefix, 1, 1)
        
        self.multi_custom_naming.toggled.connect(lambda checked: self.multi_excel_prefix.setEnabled(checked))
        self.multi_custom_naming.toggled.connect(lambda checked: self.multi_db_prefix.setEnabled(checked))
        
        multi_layout.addLayout(pattern_layout)
        
        # Bulk import from file
        bulk_layout = QHBoxLayout()
        bulk_layout.addWidget(QLabel("Or import from file:"))
        import_btn = QPushButton("📂 Import URLs from Text File")
        import_btn.clicked.connect(self.import_from_file)
        bulk_layout.addWidget(import_btn)
        bulk_layout.addStretch()
        multi_layout.addLayout(bulk_layout)
        
        multi_layout.addStretch()
        tab_widget.addTab(multi_tab, "Multiple Sites")
        
        layout.addWidget(tab_widget)
        
        # Buttons
        btn_layout = QHBoxLayout()
        add_btn = QPushButton("Add Sites")
        add_btn.clicked.connect(self.accept)
        cancel_btn = QPushButton("Cancel")
        cancel_btn.clicked.connect(self.reject)
        btn_layout.addWidget(add_btn)
        btn_layout.addWidget(cancel_btn)
        layout.addLayout(btn_layout)
        
        self.setLayout(layout)
    
    def import_from_file(self):
        """Import URLs from text file"""
        file_path, _ = QFileDialog.getOpenFileName(self, "Select Text File", "", "Text Files (*.txt)")
        if file_path:
            try:
                with open(file_path, 'r', encoding='utf-8') as f:
                    urls = f.read()
                self.multi_urls.setText(urls)
                QMessageBox.information(self, "Success", f"Imported URLs from {file_path}")
            except Exception as e:
                QMessageBox.critical(self, "Error", f"Failed to import: {str(e)}")
    
    def get_sites(self):
        """Get list of sites from dialog"""
        sites = []
        
        # Check which tab is active (simplified: check if multi URLs has content)
        if self.multi_urls.toPlainText().strip():
            # Multiple sites
            urls = self.multi_urls.toPlainText().strip().split('\n')
            for url in urls:
                url = url.strip()
                if url and validators.url(url):
                    if self.multi_custom_naming.isChecked():
                        # Use custom naming with prefix
                        domain_name = re.sub(r'^https?://(www\.)?', '', url)
                        domain_name = re.sub(r'\.[^.]+$', '', domain_name)
                        domain_name = re.sub(r'[^a-zA-Z0-9]', '_', domain_name)
                        excel_file = f"{self.multi_excel_prefix.text()}{domain_name}.xlsx" if self.multi_excel_prefix.text() else f"{domain_name}.xlsx"
                        db_file = f"{self.multi_db_prefix.text()}{domain_name}.db" if self.multi_db_prefix.text() else f"{domain_name}.db"
                    else:
                        # Auto-generate filenames
                        domain_name = re.sub(r'^https?://(www\.)?', '', url)
                        domain_name = re.sub(r'\.[^.]+$', '', domain_name)
                        domain_name = re.sub(r'[^a-zA-Z0-9]', '_', domain_name)
                        excel_file = f"{domain_name}.xlsx"
                        db_file = f"{domain_name}.db"
                    
                    sites.append({
                        'domain': url,
                        'output_file': excel_file,
                        'db_file': db_file
                    })
                elif url:
                    QMessageBox.warning(self, "Invalid URL", f"'{url}' is not a valid URL")
        else:
            # Single site
            url = self.single_url.text().strip()
            if url and validators.url(url):
                if self.single_custom_naming.isChecked():
                    excel_file = self.single_excel.text().strip()
                    db_file = self.single_db.text().strip()
                    if not excel_file.endswith('.xlsx'):
                        excel_file += '.xlsx'
                    if not db_file.endswith('.db'):
                        db_file += '.db'
                else:
                    domain_name = re.sub(r'^https?://(www\.)?', '', url)
                    domain_name = re.sub(r'\.[^.]+$', '', domain_name)
                    domain_name = re.sub(r'[^a-zA-Z0-9]', '_', domain_name)
                    excel_file = f"{domain_name}.xlsx"
                    db_file = f"{domain_name}.db"
                
                sites.append({
                    'domain': url,
                    'output_file': excel_file,
                    'db_file': db_file
                })
            elif url:
                QMessageBox.warning(self, "Invalid URL", "Please enter a valid URL")
        
        return sites

class SiteListWidget(QWidget):
    """Custom widget for managing multiple sites"""
    
    def __init__(self):
        super().__init__()
        self.sites = []
        self.init_ui()
    
    def init_ui(self):
        layout = QVBoxLayout()
        
        # Sites table
        self.table = QTableWidget()
        self.table.setColumnCount(4)
        self.table.setHorizontalHeaderLabels(["Website URL", "Excel File", "DB File", "Status"])
        self.table.horizontalHeader().setStretchLastSection(True)
        layout.addWidget(self.table)
        
        # Buttons
        btn_layout = QHBoxLayout()
        add_btn = QPushButton("➕ Add Site(s)")
        add_btn.clicked.connect(self.add_sites)
        remove_btn = QPushButton("❌ Remove Selected")
        remove_btn.clicked.connect(self.remove_site)
        clear_btn = QPushButton("🗑 Clear All")
        clear_btn.clicked.connect(self.clear_all)
        
        btn_layout.addWidget(add_btn)
        btn_layout.addWidget(remove_btn)
        btn_layout.addWidget(clear_btn)
        btn_layout.addStretch()
        layout.addLayout(btn_layout)
        
        self.setLayout(layout)
    
    def add_sites(self):
        """Add single or multiple sites"""
        dialog = AddSitesDialog(self)
        if dialog.exec() == QDialog.DialogCode.Accepted:
            new_sites = dialog.get_sites()
            for site in new_sites:
                # Check if site already exists
                existing = False
                for existing_site in self.sites:
                    if existing_site['domain'] == site['domain']:
                        existing = True
                        break
                
                if not existing:
                    self.sites.append(site)
                    row = self.table.rowCount()
                    self.table.insertRow(row)
                    self.table.setItem(row, 0, QTableWidgetItem(site['domain']))
                    self.table.setItem(row, 1, QTableWidgetItem(site['output_file']))
                    self.table.setItem(row, 2, QTableWidgetItem(site['db_file']))
                    self.table.setItem(row, 3, QTableWidgetItem("Pending"))
            
            QMessageBox.information(self, "Success", f"Added {len(new_sites)} site(s)")
    
    def remove_site(self):
        """Remove selected site"""
        current_row = self.table.currentRow()
        if current_row >= 0:
            self.table.removeRow(current_row)
            del self.sites[current_row]
    
    def clear_all(self):
        """Clear all sites"""
        reply = QMessageBox.question(self, "Confirm", "Clear all sites?",
                                     QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No)
        if reply == QMessageBox.StandardButton.Yes:
            self.table.setRowCount(0)
            self.sites.clear()
    
    def update_site_status(self, domain, status):
        """Update site status in table"""
        for row in range(self.table.rowCount()):
            if self.table.item(row, 0).text() == domain:
                self.table.setItem(row, 3, QTableWidgetItem(status))
                break
    
    def get_sites(self):
        """Get all sites"""
        return self.sites

class MainWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        self.threadpool = QThreadPool()
        self.worker = None
        self.init_ui()
        
    def init_ui(self):
        """Initialize the user interface"""
        self.setWindowTitle("🚀 Advanced Sitemap Extractor Pro - Multi-Site Edition")
        self.setMinimumSize(1300, 950)
        
        # Set application style (same as before)
        self.setStyleSheet("""
            QMainWindow {
                background-color: qlineargradient(x1:0, y1:0, x2:1, y2:1,
                    stop:0 #f0f0f0, stop:1 #e0e0e0);
            }
            QGroupBox {
                font-weight: bold;
                border: 2px solid #4CAF50;
                border-radius: 8px;
                margin-top: 12px;
                padding-top: 10px;
                background-color: white;
            }
            QGroupBox::title {
                subcontrol-origin: margin;
                left: 10px;
                padding: 0 8px 0 8px;
                color: #4CAF50;
            }
            QPushButton {
                background-color: #4CAF50;
                color: white;
                border: none;
                padding: 8px 16px;
                border-radius: 6px;
                font-size: 13px;
                font-weight: bold;
            }
            QPushButton:hover {
                background-color: #45a049;
            }
            QPushButton:disabled {
                background-color: #cccccc;
            }
            QPushButton#stopBtn {
                background-color: #f44336;
            }
            QPushButton#stopBtn:hover {
                background-color: #da190b;
            }
            QLineEdit, QDoubleSpinBox, QTextEdit {
                border: 1px solid #cccccc;
                border-radius: 4px;
                padding: 6px;
                font-size: 12px;
            }
            QProgressBar {
                border: 1px solid #cccccc;
                border-radius: 5px;
                text-align: center;
                background-color: white;
            }
            QProgressBar::chunk {
                background-color: qlineargradient(x1:0, y1:0, x2:1, y2:0,
                    stop:0 #4CAF50, stop:1 #45a049);
                border-radius: 4px;
            }
            QTableWidget {
                border: 1px solid #cccccc;
                border-radius: 4px;
                alternate-background-color: #f9f9f9;
            }
            QHeaderView::section {
                background-color: #4CAF50;
                color: white;
                padding: 5px;
                border: none;
            }
        """)
        
        # Central widget
        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        main_layout = QVBoxLayout(central_widget)
        main_layout.setSpacing(10)
        
        # Header
        header_widget = QWidget()
        header_layout = QHBoxLayout(header_widget)
        header_label = QLabel("📰 Advanced Sitemap Extractor Pro - Multi-Site Edition")
        header_label.setStyleSheet("font-size: 22px; font-weight: bold; color: #4CAF50;")
        version_label = QLabel("v5.1")
        version_label.setStyleSheet("color: #999999; font-size: 12px;")
        header_layout.addWidget(header_label)
        header_layout.addWidget(version_label)
        header_layout.addStretch()
        main_layout.addWidget(header_widget)
        
        # Sites management
        sites_group = QGroupBox("🌐 Websites to Extract")
        sites_layout = QVBoxLayout()
        self.site_list = SiteListWidget()
        sites_layout.addWidget(self.site_list)
        sites_group.setLayout(sites_layout)
        main_layout.addWidget(sites_group)
        
        # Settings section
        settings_group = QGroupBox("⚙️ Extraction Settings")
        settings_layout = QGridLayout()
        settings_layout.setSpacing(10)
        
        # Async mode
        self.async_checkbox = QCheckBox("⚡ Enable Ultra-Fast Mode (Recommended for large sites)")
        self.async_checkbox.setChecked(False)
        settings_layout.addWidget(self.async_checkbox, 0, 0, 1, 2)
        
        async_note = QLabel("⚠️ Ultra-fast mode uses 50 concurrent connections - much faster but uses more resources")
        async_note.setStyleSheet("color: #666666; font-size: 10px; font-style: italic;")
        settings_layout.addWidget(async_note, 1, 0, 1, 2)
        
        # Percentage Range
        settings_layout.addWidget(QLabel("Processing Range:"), 2, 0)
        
        percentage_layout = QHBoxLayout()
        self.percentage_spinbox = QDoubleSpinBox()
        self.percentage_spinbox.setRange(0.01, 100.0)
        self.percentage_spinbox.setValue(100.0)
        self.percentage_spinbox.setSuffix("%")
        self.percentage_spinbox.setDecimals(2)
        self.percentage_spinbox.setSingleStep(0.5)
        percentage_layout.addWidget(self.percentage_spinbox)
        
        self.percentage_slider = QSlider(Qt.Orientation.Horizontal)
        self.percentage_slider.setRange(0, 10000)
        self.percentage_slider.setValue(10000)
        self.percentage_slider.valueChanged.connect(self.update_percentage)
        percentage_layout.addWidget(self.percentage_slider)
        
        settings_layout.addLayout(percentage_layout, 2, 1)
        
        # Preset buttons
        preset_layout = QHBoxLayout()
        preset_layout.addWidget(QLabel("Presets:"))
        for percent in [0.01, 0.1, 0.5, 1, 2, 5, 10, 25, 50, 100]:
            btn = QPushButton(f"{percent}%")
            btn.setMaximumWidth(60)
            btn.clicked.connect(lambda checked, p=percent: self.percentage_spinbox.setValue(p))
            preset_layout.addWidget(btn)
        preset_layout.addStretch()
        settings_layout.addLayout(preset_layout, 3, 0, 1, 2)
        
        settings_group.setLayout(settings_layout)
        main_layout.addWidget(settings_group)
        
        # Control buttons
        button_layout = QHBoxLayout()
        self.start_btn = QPushButton("▶ START EXTRACTION FOR ALL SITES")
        self.start_btn.clicked.connect(self.start_extraction)
        self.start_btn.setMinimumHeight(40)
        self.start_btn.setStyleSheet("font-size: 14px;")
        
        self.stop_btn = QPushButton("⏹ STOP")
        self.stop_btn.setObjectName("stopBtn")
        self.stop_btn.clicked.connect(self.stop_extraction)
        self.stop_btn.setEnabled(False)
        self.stop_btn.setMinimumHeight(40)
        
        self.clear_btn = QPushButton("🗑 Clear Logs")
        self.clear_btn.clicked.connect(self.clear_logs)
        self.clear_btn.setMinimumHeight(40)
        
        button_layout.addWidget(self.start_btn)
        button_layout.addWidget(self.stop_btn)
        button_layout.addWidget(self.clear_btn)
        button_layout.addStretch()
        main_layout.addLayout(button_layout)
        
        # Progress section
        progress_group = QGroupBox("📊 Overall Progress")
        progress_layout = QVBoxLayout()
        
        self.progress_bar = QProgressBar()
        self.progress_bar.setMinimumHeight(25)
        progress_layout.addWidget(self.progress_bar)
        
        self.status_label = QLabel("✅ Ready to start extraction")
        self.status_label.setStyleSheet("color: #666666; padding: 5px;")
        progress_layout.addWidget(self.status_label)
        
        progress_group.setLayout(progress_layout)
        main_layout.addWidget(progress_group)
        
        # Tab widget for logs and results
        tab_widget = QTabWidget()
        
        # Log output tab
        log_widget = QWidget()
        log_layout = QVBoxLayout(log_widget)
        self.log_text = QTextEdit()
        self.log_text.setReadOnly(True)
        self.log_text.setMaximumHeight(300)
        self.log_text.setStyleSheet("font-family: 'Consolas', monospace; font-size: 11px;")
        log_layout.addWidget(self.log_text)
        tab_widget.addTab(log_widget, "📝 Extraction Log")
        
        # Results summary tab
        results_widget = QWidget()
        results_layout = QVBoxLayout(results_widget)
        self.results_table = QTableWidget()
        self.results_table.setColumnCount(5)
        self.results_table.setHorizontalHeaderLabels(["Site", "Excel File", "DB File", "URLs Extracted", "Status"])
        self.results_table.horizontalHeader().setStretchLastSection(True)
        self.results_table.setAlternatingRowColors(True)
        results_layout.addWidget(self.results_table)
        tab_widget.addTab(results_widget, "📊 Extraction Summary")
        
        main_layout.addWidget(tab_widget)
        
        # Status bar
        self.statusBar().showMessage("Ready")
        
        # Add initial welcome message
        self.add_log("🎉 Welcome to Advanced Sitemap Extractor Pro - Multi-Site Edition!", "success")
        self.add_log("ℹ️ Features:", "info")
        self.add_log("   - Add single or multiple websites at once", "info")
        self.add_log("   - Bulk import from text file", "info")
        self.add_log("   - Automatic file naming based on domain name", "info")
        self.add_log("   - Extracts real publication dates from multiple sources", "info")
        self.add_log("   - Full article content from <p> tags saved to SQLite", "info")
        self.add_log("   - Excel files contain only URLs and titles", "info")
        self.add_log("   - Supports 0.01% to 100% processing range", "info")
    
    def update_percentage(self, value):
        """Update percentage from slider"""
        percentage = value / 100.0
        self.percentage_spinbox.setValue(percentage)
    
    def start_extraction(self):
        """Start extraction for all sites"""
        sites = self.site_list.get_sites()
        if not sites:
            QMessageBox.warning(self, "Warning", "Please add at least one website to extract")
            return
        
        use_async = self.async_checkbox.isChecked()
        process_percentage = self.percentage_spinbox.value()
        
        self.start_btn.setEnabled(False)
        self.stop_btn.setEnabled(True)
        self.progress_bar.setValue(0)
        self.status_label.setText("🚀 Starting extraction for all sites...")
        
        # Clear results table and add sites
        self.results_table.setRowCount(0)
        for site in sites:
            row = self.results_table.rowCount()
            self.results_table.insertRow(row)
            self.results_table.setItem(row, 0, QTableWidgetItem(site['domain']))
            self.results_table.setItem(row, 1, QTableWidgetItem(site['output_file']))
            self.results_table.setItem(row, 2, QTableWidgetItem(site['db_file']))
            self.results_table.setItem(row, 3, QTableWidgetItem("Pending"))
            self.results_table.setItem(row, 4, QTableWidgetItem("⏳ Queued"))
        
        # Create worker
        self.worker = SitemapWorker(sites, use_async, process_percentage)
        self.worker.signals.finished.connect(self.extraction_finished)
        self.worker.signals.error.connect(self.extraction_error)
        self.worker.signals.log.connect(self.add_log)
        self.worker.signals.progress_update.connect(self.update_progress)
        self.worker.signals.extraction_complete.connect(self.extraction_complete)
        self.worker.signals.site_complete.connect(self.site_complete)
        
        self.threadpool.start(self.worker)
        
        mode_text = "ULTRA-FAST (Async)" if use_async else "NORMAL (Sync)"
        self.add_log(f"🎯 Starting extraction for {len(sites)} site(s)", "info")
        self.add_log(f"⚙️ Mode: {mode_text}", "info")
        self.add_log(f"📊 Processing: {process_percentage}% of total URLs per site", "info")
    
    def site_complete(self, site_name, success):
        """Handle site completion"""
        for row in range(self.results_table.rowCount()):
            if self.results_table.item(row, 0).text() == site_name:
                if success:
                    self.results_table.setItem(row, 4, QTableWidgetItem("✅ Completed"))
                else:
                    self.results_table.setItem(row, 4, QTableWidgetItem("❌ Failed"))
                break
        
        self.site_list.update_site_status(site_name, "✅ Completed" if success else "❌ Failed")
    
    def extraction_complete(self, site_name, new_urls, total_urls):
        """Handle extraction complete for a site"""
        for row in range(self.results_table.rowCount()):
            if self.results_table.item(row, 0).text() == site_name:
                self.results_table.setItem(row, 3, QTableWidgetItem(f"{new_urls}/{total_urls}"))
                break
        
        self.add_log(f"✅ {site_name}: Extracted {new_urls} new URLs (Total: {total_urls})", "success")
    
    def stop_extraction(self):
        """Stop extraction"""
        if self.worker:
            self.worker.is_running = False
            self.add_log("⏸️ Stopping extraction...", "warning")
            self.stop_btn.setEnabled(False)
    
    def extraction_finished(self):
        """Handle extraction finished"""
        self.start_btn.setEnabled(True)
        self.stop_btn.setEnabled(False)
        self.statusBar().showMessage("Extraction completed for all sites")
        self.status_label.setText("✅ Extraction process finished")
        self.add_log("🎉 All sites extraction completed!", "success")
        
        QMessageBox.information(self, "Success", "Extraction completed for all sites!\n\nCheck the Extraction Summary tab for details.")
    
    def extraction_error(self, error_msg):
        """Handle extraction error"""
        self.add_log(f"❌ Error: {error_msg}", "error")
        self.start_btn.setEnabled(True)
        self.stop_btn.setEnabled(False)
    
    def clear_logs(self):
        """Clear logs"""
        self.log_text.clear()
        self.add_log("Logs cleared", "info")
    
    def add_log(self, message, level="info"):
        """Add log message"""
        timestamp = datetime.now().strftime("%H:%M:%S")
        
        emoji_map = {
            "error": "❌",
            "warning": "⚠️",
            "success": "✅",
            "info": "ℹ️"
        }
        prefix = emoji_map.get(level, "ℹ️")
        
        color_map = {
            "info": "#000000",
            "warning": "#FFA500",
            "error": "#FF0000",
            "success": "#008000"
        }
        color = color_map.get(level, "#000000")
        
        self.log_text.append(f'<span style="color: {color};">[{timestamp}] {prefix} {message}</span>')
        
        scrollbar = self.log_text.verticalScrollBar()
        scrollbar.setValue(scrollbar.maximum())
        
        self.statusBar().showMessage(message[:100])
    
    def update_progress(self, current, total, description):
        """Update progress bar"""
        if total > 0:
            percentage = int((current / total) * 100)
            self.progress_bar.setValue(percentage)
            self.status_label.setText(f"{description}: {current}/{total} ({percentage}%)")

class SitemapExtractorApp(QApplication):
    def __init__(self, argv):
        super().__init__(argv)
        self.window = MainWindow()
        self.window.show()

def main():
    app = SitemapExtractorApp(sys.argv)
    loop = qasync.QEventLoop(app)
    asyncio.set_event_loop(loop)
    with loop:
        sys.exit(loop.run_forever())

if __name__ == "__main__":
    main()
