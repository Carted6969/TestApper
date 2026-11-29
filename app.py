import base64
import hashlib
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.cookiejar import DefaultCookiePolicy
from threading import Lock
from urllib.parse import quote

import requests
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from flask import Flask, Response, jsonify, request
from requests.adapters import HTTPAdapter
from werkzeug.middleware.proxy_fix import ProxyFix

app = Flask(__name__)
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_prefix=1)
app.json.sort_keys = False

UA = "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/154.0.0.0 Mobile Safari/537.36"
UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
SAFE_NAME_RE = re.compile(r"[^a-zA-Z0-9._\- ()]+")


class _NoCookies(DefaultCookiePolicy):
    def set_ok(self, cookie, request):
        return False

    def return_ok(self, cookie, request):
        return False


class _TTLCache:
    __slots__ = ("_data", "_lock", "_maxsize", "_ttl")

    def __init__(self, maxsize, ttl):
        self._data = {}
        self._lock = Lock()
        self._maxsize = maxsize
        self._ttl = ttl

    def get(self, key):
        now = time.monotonic()
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            val, exp = entry
            if now >= exp:
                del self._data[key]
                return None
            return val

    def set(self, key, val):
        now = time.monotonic()
        with self._lock:
            if key in self._data:
                del self._data[key]
            elif len(self._data) >= self._maxsize:
                del self._data[next(iter(self._data))]
            self._data[key] = (val, now + self._ttl)


# Reusable stateless HTTP pool & worker threads (persist across warm invocations)
SESSION = requests.Session()
SESSION.cookies.set_policy(_NoCookies())
_ADAPTER = HTTPAdapter(pool_connections=16, pool_maxsize=16)
SESSION.mount("https://", _ADAPTER)
SESSION.mount("http://", _ADAPTER)
SESSION.headers.update({"user-agent": UA})

EXECUTOR = ThreadPoolExecutor(max_workers=4)
META_CACHE = _TTLCache(maxsize=512, ttl=21600)  # 6 hours
KEYS_CACHE = _TTLCache(maxsize=256, ttl=2700)   # 45 minutes (glt expires at 60m)

SUNO_RIGHTS_HEADERS = {
    "accept": "application/json",
    "content-type": "application/json",
    "origin": "https://suno.com",
    "referer": "https://suno.com/",
}


def resolve_suno_id(raw_url):
    raw_url = raw_url.strip()
    m = UUID_RE.search(raw_url)
    if m:
        return m.group(0).lower()

    if not raw_url.startswith(("http://", "https://")):
        return None

    # Fast path: follow redirects via HEAD without downloading page HTML
    try:
        r = SESSION.head(raw_url, allow_redirects=True, timeout=(3, 6))
        m = UUID_RE.search(r.url)
        if m:
            return m.group(0).lower()
    except requests.RequestException:
        pass

    # Fallback: streamed GET, inspect URL or first 64 KB only
    with SESSION.get(raw_url, allow_redirects=True, stream=True, timeout=(4, 10)) as r:
        m = UUID_RE.search(r.url)
        if m:
            return m.group(0).lower()
        chunk = next(r.iter_content(chunk_size=65536), b"")
        m = UUID_RE.search(chunk.decode("utf-8", errors="ignore"))
        if m:
            return m.group(0).lower()

    return None


def fetch_suno_meta(clip_id):
    cached = META_CACHE.get(clip_id)
    if cached is not None:
        return cached

    title = clip_id
    author = "Unknown"
    cover_url = f"https://cdn2.suno.ai/image_large_{clip_id}.jpeg"
    try:
        r = SESSION.get(
            "https://studio-api-prod.suno.com/api/oembed",
            params={"url": f"https://suno.com/song/{clip_id}"},
            timeout=(3, 8),
        )
        if r.status_code == 200:
            data = r.json()
            title = data.get("title") or title
            author = data.get("author_name") or author
            cover_url = data.get("thumbnail_url") or cover_url
            result = (title, author, cover_url)
            META_CACHE.set(clip_id, result)
            return result
    except Exception:
        pass

    return title, author, cover_url


def fetch_suno_rights(clip_id):
    payload = {"content_params": {"content_id": clip_id, "content_type": "clip"}}

    # 1. Direct guest call to Suno
    try:
        r = SESSION.post(
            "https://studio-api-prod.suno.com/api/mango/rights",
            headers=SUNO_RIGHTS_HEADERS,
            json=payload,
            timeout=(4, 12),
        )
        if r.status_code == 200:
            data = r.json()
            if "glt" in data and "key" in data and "iv" in data:
                return data
    except requests.RequestException:
        pass

    # 2. Fallback via usesuno.com (read headers only on /api/proxy)
    browser_id = str(uuid.uuid4())
    base_headers = {
        "origin": "https://usesuno.com",
        "referer": "https://usesuno.com/tools/downloader/",
        "x-usesuno-browser": browser_id,
        "x-usesuno-protocol": "1",
    }
    song_url = f"https://suno.com/song/{clip_id}"
    with SESSION.get(
        f"https://usesuno.com/api/proxy?url={quote(song_url, safe='')}",
        headers=base_headers,
        stream=True,
        timeout=(4, 12),
    ) as p:
        p.raise_for_status()
        identity = p.headers.get("X-Usesuno-Identity")
        task = p.headers.get("X-Usesuno-Task")

    if not identity or not task:
        raise RuntimeError("Missing usesuno session headers")

    r2 = SESSION.post(
        "https://usesuno.com/api/rights",
        headers={
            **base_headers,
            "accept": "application/json",
            "content-type": "application/json",
            "x-usesuno-identity": identity,
            "x-usesuno-task": task,
        },
        json=payload,
        timeout=(4, 12),
    )
    r2.raise_for_status()
    return r2.json()


def get_suno_keys(clip_id):
    cached = KEYS_CACHE.get(clip_id)
    if cached is not None:
        return cached

    rights = fetch_suno_rights(clip_id)
    wrapper_key = hashlib.sha256(rights["glt"].encode("utf-8")).digest()
    aesgcm = AESGCM(wrapper_key)
    aad = clip_id.encode("utf-8")

    raw_key = base64.b64decode(rights["key"])
    raw_iv = base64.b64decode(rights["iv"])

    pair = (
        aesgcm.decrypt(raw_key[:12], raw_key[12:], aad),
        aesgcm.decrypt(raw_iv[:12], raw_iv[12:], aad),
    )
    KEYS_CACHE.set(clip_id, pair)
    return pair


@app.route("/")
def health():
    return jsonify({"status": "ok"})


@app.route("/suno")
def suno_info():
    raw_url = request.args.get("url") or request.args.get("id")
    if not raw_url:
        return jsonify({"success": False, "error": "Missing url"}), 400

    try:
        clip_id = resolve_suno_id(raw_url)
        if not clip_id:
            return jsonify({"success": False, "error": "Invalid Suno song URL or ID"}), 400

        title, author, cover_url = fetch_suno_meta(clip_id)
        base = request.host_url.rstrip("/")
        dl_url = f"{base}/suno/file/{clip_id}?title={quote(title, safe='')}"

        resp = jsonify({
            "success": True,
            "data": {
                "clip_id": clip_id,
                "title": title,
                "author": author,
                "cover_url": cover_url,
                "download_url": dl_url,
            },
        })
        resp.headers["Cache-Control"] = "public, s-maxage=3600, stale-while-revalidate=86400"
        return resp
    except Exception as e:
        return jsonify({"success": False, "error": str(e)}), 502


@app.route("/suno/file/<clip_id>")
def suno_download(clip_id):
    if not UUID_RE.fullmatch(clip_id):
        return jsonify({"success": False, "error": "Invalid clip ID"}), 400

    clip_id = clip_id.lower()
    raw_title = request.args.get("title") or clip_id
    safe_title = SAFE_NAME_RE.sub("_", raw_title).strip() or clip_id
    media_url = f"https://d2lwuy8qc234o3.cloudfront.net/1/clip/{clip_id}.m4a"

    media = None
    try:
        cached_keys = KEYS_CACHE.get(clip_id)
        if cached_keys is not None:
            content_key, content_iv = cached_keys
            media = SESSION.get(
                media_url,
                headers={"accept-encoding": "identity"},
                stream=True,
                timeout=(4, 25),
            )
        else:
            fut_keys = EXECUTOR.submit(get_suno_keys, clip_id)
            fut_media = EXECUTOR.submit(
                SESSION.get,
                media_url,
                headers={"accept-encoding": "identity"},
                stream=True,
                timeout=(4, 25),
            )
            try:
                content_key, content_iv = fut_keys.result()
                media = fut_media.result()
            except Exception:
                # Guarantee the media stream is closed if keys failed first
                if media is not None:
                    media.close()
                elif fut_media.done():
                    if not fut_media.exception():
                        fut_media.result().close()
                else:
                    fut_media.add_done_callback(
                        lambda f: f.result().close() if not f.exception() else None
                    )
                raise

        if media.status_code != 200:
            status = media.status_code
            media.close()
            return jsonify({"success": False, "error": "Audio file not found", "status": status}), 502

        decryptor = Cipher(algorithms.AES(content_key), modes.CTR(content_iv)).decryptor()

        out_headers = {
            "Content-Type": "audio/mp4",
            "Content-Disposition": f'attachment; filename="{safe_title}.m4a"',
            "Cache-Control": "private, max-age=3600",
        }
        content_length = media.headers.get("Content-Length")
        if content_length:
            out_headers["Content-Length"] = content_length

        def generate(resp=media, dec=decryptor):
            try:
                for chunk in resp.iter_content(chunk_size=131072):
                    if chunk:
                        yield dec.update(chunk)
                tail = dec.finalize()
                if tail:
                    yield tail
            finally:
                resp.close()

        return Response(generate(), headers=out_headers)
    except Exception as e:
        if media is not None:
            media.close()
        return jsonify({"success": False, "error": str(e)}), 502


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, threaded=True)
