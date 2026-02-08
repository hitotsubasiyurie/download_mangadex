import itertools
import os
import re
import time
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_EXCEPTION
from functools import wraps
from pathlib import Path
from threading import Lock
from typing import Callable

import requests
from rich.progress import Progress, BarColumn, TextColumn, TimeElapsedColumn, TaskProgressColumn


################################################################################
### 工具函数
################################################################################


def retry(retries: int = 3, delay: int | float = 5) -> Callable:
    """
    重试装饰器。

    :param retries: 重试次数
    :param delay: 重试间隔秒
    """
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            attempt = 0
            while attempt < retries:
                try:
                    return func(*args, **kwargs)
                except Exception as e:
                    attempt += 1
                    time.sleep(delay)
                    if attempt == retries:
                        raise e
            return None
        return wrapper
    return decorator


class RateLimiter:
    """
    函数调用频率限制装饰器。

    :param interval: 调用间隔秒
    """

    def __init__(self, interval: int | float) -> None:
        self._interval = interval
        self._last_call = 0
        self._lock = Lock()

    def __call__(self, func: Callable) -> Callable:
        @wraps(func)
        def wrapper(*args, **kwargs):
            with self._lock:
                if 0 < (wait:= self._last_call + self._interval - time.time()):
                    time.sleep(wait)
                self._last_call = time.time()
            return func(*args, **kwargs)
        
        return wrapper


def legalize_filename(name: str) -> str:
    """
    1. 用全角符号替换路径中的非法符号
    2. 去除路径结尾空格
    3. 限制 250 字符文件名
    
    :param name: 文件名，如 1.txt
    """
    name = str(name)
    for i, j in zip(r'\/:*?"<>|', "＼／：＊？＂＜＞｜"):
        name = name.replace(i, j)
        name = name.rstrip()
    if len(name) > 255:
        ext = Path(name).suffix
        uid = str(uuid.uuid3(uuid.NAMESPACE_X500, name))
        name = name[:250-36-len(ext)] + uid + ext
    return name


def archive_directory(dirpath: str) -> None:
    arch_path = f"{dirpath}.zip"

    with zipfile.ZipFile(arch_path, 'w', compression=zipfile.ZIP_STORED) as zipf:
        files = list(filter(os.path.isfile, Path(dirpath).rglob("*")))
        [zipf.write(f, f.relative_to(dirpath)) for f in files]


################################################################################
### MangadexDownloader
################################################################################


class MangadexDownloader:

    # 请求 间隔 0.3 秒
    # https://api.mangadex.org/docs/2-limitations/
    _REQUEST_INTERVAL = 0.3
    _RATE_LIMITER = RateLimiter(_REQUEST_INTERVAL)

    # 请求 超时 5 秒
    _REQUEST_TIMEOUT = 5
    # 请求 重试 5 次
    _REQUEST_RETRY_TIMES = 5
    # 请求 重试间隔 1 秒
    _REQUEST_RETRY_DELAY = 1

    # 请求 请求头
    _REQUEST_HEADERS = None

    @classmethod
    def download_manga(cls, manga_id: str, parent_dir: str) -> None:
        manga_title = cls._get_manga_title(manga_id)
        manga_dir = os.path.join(parent_dir, legalize_filename(manga_title))
        os.makedirs(manga_dir, exist_ok=True)

        print(f"Start downloading manga...")
        cls._download_manga(manga_id, manga_dir)
        print("Successfully downloaded manga.")

        archive_directory(manga_dir)
        print("Successfully archived manga.")

    @classmethod
    def _get_manga_title(cls, manga_id: str) -> str:
        url = f"https://api.mangadex.org/manga/{manga_id}"
        response = cls.__request_get(url).json()
        alt_titles = dict(itertools.chain.from_iterable(d.items() for d in response["data"]["attributes"]["altTitles"]))
        langs = ("zh", "zh-hk", "ja", "en")
        manga_titles = list(filter(None, (alt_titles.get(l) for l in langs))) + ["无题"]
        manga_title = manga_titles[0]
        print(f"Got manga title. {manga_title}")
        return manga_title

    @classmethod
    def _download_manga(cls, manga_id: str, manga_dir: str) -> None:
        url = f"https://api.mangadex.org/manga/{manga_id}/aggregate?translatedLanguage[]=en"
        response = cls.__request_get(url).json()

        progress = Progress(TextColumn("[bold cyan]{task.description}"), BarColumn(), TaskProgressColumn(), 
                            TimeElapsedColumn(), transient=False)
        progress.start()

        # 默认 max_workers = cpu_count + 4
        pool = ThreadPoolExecutor()
        futures = []

        for volume_item in reversed(response["volumes"].values()):
            volume_name = volume_item["volume"]
            volume_dir = os.path.join(manga_dir, legalize_filename(volume_name))
            os.makedirs(volume_dir, exist_ok=True)

            for chapter_item in reversed(volume_item["chapters"].values()):
                chapter_name = chapter_item["chapter"]
                chapter_id = chapter_item["id"]
                chapter_dir = os.path.join(volume_dir, legalize_filename(chapter_name))
                os.makedirs(chapter_dir, exist_ok=True)

                futures.append(pool.submit(cls._download_chapter, progress, chapter_id, chapter_dir))

        # 下载章节 子线程异常时全部退出
        _, not_done_futures = wait(futures, return_when=FIRST_EXCEPTION)
        pool.shutdown()
        progress.stop()

        if not_done_futures:
            print(f"Exception happeden while downloading manga. manga_dir: {manga_dir}, manga_id: {manga_id}")
            raise not_done_futures.pop().exception()

    @classmethod
    def _download_chapter(cls, progress: Progress, chapter_id: str, chapter_dir: str) -> None:
        url = f"https://api.mangadex.org/at-home/server/{chapter_id}"
        response = cls.__request_get(url).json()

        chapter_hash = response["chapter"]["hash"]
        image_ids = response["chapter"]["data"]
        if not image_ids:
            raise Exception(f"chapter has no data. chapter_id: {chapter_id}")

        task_id = progress.add_task(f"ch {os.path.basename(chapter_dir)}", total=len(image_ids))
        pool = ThreadPoolExecutor()
        futures = []

        for image_id in image_ids:
            # 1-9b010398e0a22fa2e3f05e6abceaf899a2eab6b37a3a2031c9ee7686d9732f00.jpg -> 1.ipg
            image_name = re.sub(r"-[0-9a-z]+\.", ".", image_id)
            image_path = os.path.join(chapter_dir, legalize_filename(image_name))
            # 跳过 已下载 图片
            if os.path.exists(image_path):
                progress.advance(task_id, 1)
                continue
            future = pool.submit(cls._download_image, chapter_hash, image_id, image_path)
            future.add_done_callback(lambda f: progress.advance(task_id, 1))
            futures.append(future)

        # 下载图片 子线程异常时全部退出
        _, not_done_futures = wait(futures, return_when=FIRST_EXCEPTION)
        pool.shutdown()

        if not_done_futures:
            print(f"Exception happeden while downloading chapter. chapter_dir: {chapter_dir}, chapter_id: {chapter_id}")
            raise not_done_futures.pop().exception()

    @classmethod
    def _download_image(cls, chapter_hash: str, image_id: str, image_path: str) -> None:
        url = f"https://uploads.mangadex.org/data/{chapter_hash}/{image_id}"
        response = cls.__request_get(url)
        Path(image_path).write_bytes(response.content)

    @classmethod
    @retry(_REQUEST_RETRY_TIMES, _REQUEST_RETRY_DELAY)
    @_RATE_LIMITER
    def __request_get(cls, url: str, **kwargs) -> requests.Response:
        return requests.get(url, timeout=cls._REQUEST_TIMEOUT, headers=cls._REQUEST_HEADERS, **kwargs)


if __name__=="__main__":
    manga_id = input("Please input manga id: ")
    parent_dir = input("Please input save directory: ")
    MangadexDownloader.download_manga(manga_id, parent_dir)


