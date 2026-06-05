import os
import logging
import mimetypes
import requests
import pandas as pd
from datetime import datetime
from bs4 import BeautifulSoup
from urllib.parse import urljoin


logger = logging.getLogger(__name__)
BASE_URL = 'https://www.kino-teatr.ru'
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36'
}


# Загрузка страницы
def fetch_page(url):
    try:
        response = requests.get(url, headers=HEADERS, timeout=10)
        response.raise_for_status()
        return response.text
    except requests.RequestException as e:
        logger.error(f'Ошибка при загрузке страницы: {e}')
        return None


# Поиск всех статей-новостей на странице
def find_news_articles(html):
    soup = BeautifulSoup(html, 'html.parser')
    news_section = soup.find('div', class_='category_header_nolink')
    if not news_section:
        logger.warning('Блок новостей не найден на странице')
        return []

    content_block = news_section.find_parent('div', class_='content_block')
    if not content_block:
        return []

    all_articles = content_block.find_all('article', class_='block_wrap')
    # фильтр только по новостям
    news_articles = []
    for article in all_articles:
        link_elem = article.find('a', class_='preview_click_stat')
        if link_elem and link_elem.get('data-type') == 'news':
            news_articles.append(article)
    return news_articles


# Скачивание изображения
def download_image(image_url):
    if not image_url:
        return None, None
    try:
        img_resp = requests.get(image_url, headers=HEADERS, timeout=5)
        if img_resp.status_code == 200:
            image_bytes = img_resp.content
            ct = img_resp.headers.get('Content-Type', '')
            if not ct or 'image' not in ct:
                ct = mimetypes.guess_type(image_url)[0] or 'image/jpeg'
            return image_bytes, ct
        else:
            logger.warning(f'Изображение вернуло статус {img_resp.status_code}')
    except Exception as e:
        logger.error(f'Не удалось скачать изображение: {e}')
    return None, None


# Извлечение изображения
def extract_image_url(article):
    img_tag = article.find('img')
    if not img_tag:
        return None
    raw_src = img_tag.get('src')
    if not raw_src:
        return None
    if raw_src.startswith('data:image'):
        raw_src = img_tag.get('data-src') or raw_src
    return urljoin(BASE_URL, raw_src)


# Парсинг даты
def parse_date_time(time_elem):
    date_text = ''
    article_date = None
    if time_elem:
        date_text = time_elem.text.strip()
        article_date_str = time_elem.get('datetime', '')
        if article_date_str:
            try:
                article_date = pd.to_datetime(article_date_str)
            except Exception:
                pass
    return date_text, article_date


# Извлечение всех данных одной новости в словарь
def extract_news_item(article, year, month, day, parsed_at):
    # ссылка и ID
    link_elem = article.find('a', class_='preview_click_stat')
    object_id = link_elem.get('data-object-id', '')
    link = urljoin(BASE_URL, link_elem.get('href', ''))

    # заголовок
    header_elem = article.find('div', class_='prev_block_header')
    title = header_elem.text.strip() if header_elem else ''

    # анонс
    anons_elem = article.find('div', class_='prev_block_anons')
    anons = anons_elem.text.strip() if anons_elem else ''

    # дата
    time_elem = article.find('time')
    date_text, article_date = parse_date_time(time_elem)

    # количество комментариев
    comments_elem = article.find('span', class_='prev_block_comments_q')
    comments_count = 0
    if comments_elem:
        digits = ''.join(filter(str.isdigit, comments_elem.text))
        comments_count = int(digits) if digits else 0

    # изображение
    image_url = extract_image_url(article)
    image_bytes, image_content_type = download_image(image_url)

    return {
        'id': str(object_id),
        'title': title,
        'anons': anons,
        'date': date_text,
        'article_date': article_date,
        'comments_count': comments_count,
        'link': link,
        'parsed_at': parsed_at,
        'year': year,
        'month': month,
        'day': day,
        'image_url': image_url,
        'image_bytes': image_bytes,
        'image_content_type': image_content_type
    }


# Главная функция парсинга. Возвращает список новостей в виде словарей
def pars_kino_teatr(date='2026-05-10'):
    dt = datetime.strptime(date, '%Y-%m-%d')
    year, month, day = dt.year, dt.month, dt.day
    url = f'{BASE_URL}/kino/news/y{year}/{month}-{day}/'

    logger.info(f'Начинаем парсинг страницы: {url}')

    html = fetch_page(url)
    if html is None:
        logger.error('Не удалось получить HTML страницы')
        return []

    articles = find_news_articles(html)
    if not articles:
        logger.warning('На странице не найдено новостей')
        return []

    logger.info(f'Найдено новостей: {len(articles)}')

    current_time = datetime.now()
    all_news = []
    for idx, article in enumerate(articles, 1):
        try:
            item = extract_news_item(article, year, month, day, current_time)
            all_news.append(item)
            logger.debug(f'Обработана новость {idx}: {item["title"]}')
        except Exception as e:
            logger.exception(f'Ошибка при обработке новости {idx}: {e}')
            continue

    return all_news


# Вывод информации о новостях с сохранением изображений (теперь через logging)
def print_news(news_list):
    if not news_list:
        logger.info('Новости не найдены')
        return

    output_dir = 'downloaded_images'
    os.makedirs(output_dir, exist_ok=True)

    for i, news in enumerate(news_list, 1):
        image_bytes = news.get('image_bytes')
        ext = 'jpg'
        if image_bytes:
            ct = news.get('image_content_type', '')
            if ct and '/' in ct:
                ext = ct.split('/')[-1]
                if ext == 'jpeg':
                    ext = 'jpg'
            img_info = f'{len(image_bytes)} байт'
        else:
            img_info = 'нет изображения'

        logger.info(f'{i}. {news["title"]} | изображение: {img_info}')

        if image_bytes:
            safe_id = news.get('id', str(i))
            filename = f'{safe_id}.{ext}'
            filepath = os.path.join(output_dir, filename)
            try:
                with open(filepath, 'wb') as f:
                    f.write(image_bytes)
                logger.info(f'   -> сохранено в {filepath}')
            except Exception as e:
                logger.error(f'   -> не удалось сохранить изображение: {e}')


if __name__ == '__main__':
    logging.basicConfig(level=logging.INFO,
                        format='%(asctime)s - %(levelname)s - %(message)s',
                        datefmt='%H:%M:%S')
    data = pars_kino_teatr()
    print_news(data)