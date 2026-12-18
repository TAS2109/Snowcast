# -*- coding: utf-8 -*-
"""
SNOW CAST  -  複数予報モデル統合による降雪確率サイト (Python / Flask)

対象: 甲府市（初期）/ 予報期間: 11日先まで

データ源
  - 予報モデル : Open-Meteo API 経由で 気象庁MSM・GSM / ECMWF / NOAA GFS / DWD ICON
  - アンサンブル: GEPS(gem_global) / ECMWF-ENS / GEFS（全メンバーを個別に雪判別）
  - 実測       : 気象庁 アメダス 甲府(49142) ＋ 周辺アメダス（雪の観測・積雪深・風・日照）
  - 追加の予報元: UKMO / Météo-France / カナダGDPS / CMA、MET Norway（Open-Meteoを経由しない独立系）
  - 追加アンサンブル: ICON-EPS / ECMWF AIFS-ENS / MOGREPS-G
  - AI系・豪州: ECMWF AIFS / GraphCast / NOAA AIGFS / 豪州BoM ACCESS-G、アンサンブル ACCESS-GE
  - 公式       : 気象庁 府県予報（天気・降水確率・気温・週間）と警報・注意報（大雪・風雪・なだれ・着雪など）
  - 追加の要素 : 風速・雲量・モデル降雪量・0℃高度（確定論モデルのみ。表示用で、雪判別の計算には使わない）

独自雪判別エンジン
  湿球温度を主軸に、850hPa気温・地上気温・降水量でロジスティック判別
  -> モデル毎の降雪確率 -> モデル一致度・過去成績で重み付け統合
  -> 積雪（融雪付き）・積雪確率を算出

検証・学習
  - 予報を SQLite に記録し、アメダス実測と照合（Brier / BSS / POD / FAR）
  - 湿球温度しきい値・モデル重み・確率補正(Platt)を実測から再学習（/api/retrain）

起動:  python app.py          (開発)
       gunicorn app:app --workers 1 --threads 4 --timeout 120   (本番)
       ※ workers は 1 に固定（バックグラウンド処理が各ワーカーで重複するため）。
         threads を増やすと、予報取得中でも /health や画面が固まらない。
環境変数: SNOWCAST_DB (DBパス), SNOWCAST_BG=0 (バックグラウンド処理を無効化), PORT
    SNOWCAST_OPENMETEO_KEY Open-Meteo 有料プランのAPIキー(任意)
    SNOWCAST_UA            MET Norway 用の User-Agent（連絡先入り推奨）。例 "snowcast/1.0 you@example.com"
    SNOWCAST_ADMIN_TOKEN   設定すると /api/retrain と /api/observe にトークンが必要になる
                           (ヘッダ X-Admin-Token または ?token=)。公開URLで運用するなら設定推奨
  Render無料プラン対策（永続ディスクなしでも検証データを残す）:
    SNOWCAST_BACKUP_REPO   例 "yourname/snowcast"   DBバックアップ先のGitHubリポジトリ
    SNOWCAST_BACKUP_TOKEN  Contents の Read/Write 権限を持つ fine-grained トークン
    SNOWCAST_BACKUP_BRANCH (既定 snowcast-data) / SNOWCAST_BACKUP_H (既定 6 時間ごと)
    SNOWCAST_KEEP_DAYS     (既定 120) 記録保持日数。バックアップを軽くしたいときは 60 など
    RENDER_EXTERNAL_URL    Renderが自動設定。あれば10分おきに自分の /health を叩きスリープを防ぐ
依存: flask (標準ライブラリのみ他に不要)
"""
import atexit
import base64
import gzip
import hmac
import json
import logging
import math
import os
import socket
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from urllib import error as urlerror
from urllib import parse as urlparse
from urllib import request as urlrequest

from flask import Flask, Response, jsonify, request

# ----------------------------------------------------------------------------
# 設定
# ----------------------------------------------------------------------------
JST = timezone(timedelta(hours=9))
LOCATION = {
    "name": "甲府市",
    "lat": 35.6642,
    "lon": 138.5683,
    "elev": 272,
    "amedas": "49142",  # アメダス 甲府
    "jma_office": "190000",   # 気象庁 府県予報区（山梨県）
    "jma_area": "190010",     # 一次細分区域（中・西部）
    "jma_city": "1920100",    # 警報・注意報の対象市（甲府市）
}
HORIZON_DAYS = 11
HORIZON_H = HORIZON_DAYS * 24

# (Open-Meteoモデル名, 表示名)
DET_MODELS = [
    ("jma_msm", "気象庁 MSM"),
    ("jma_gsm", "気象庁 GSM"),
    ("ecmwf_ifs025", "ECMWF IFS"),
    ("gfs_seamless", "NOAA GFS"),
    ("icon_seamless", "DWD ICON"),
    ("ukmo_seamless", "英国 UKMO"),
    ("meteofrance_seamless", "仏 ARPEGE"),
    ("gem_seamless", "カナダ GDPS"),
    ("cma_grapes_global", "中国 CMA"),
    # 韓国 KMA (kma_seamless) は甲府では全期間 null が返るため除外
    ("metno", "MET Norway"),          # Open-Meteoを経由しない独立系（fetch_metno）
    # AI系・豪州モデル（追加分。850hPa気温・降雪量・0℃高度が無い場合は fetch_det が自動で要素を減らして再取得）
    ("ecmwf_aifs025_single", "ECMWF AIFS (AI)"),
    ("gfs_graphcast025", "GraphCast (AI)"),
    ("ncep_aigfs025", "NOAA AIGFS (AI)"),
    ("bom_access_global", "豪州 BoM ACCESS-G"),
]
ENS_MODELS = [
    ("gem_global", "GEPS (カナダ)"),
    ("ecmwf_ifs025", "ECMWF-ENS"),
    ("gfs025", "GEFS (NOAA)"),
    ("icon_seamless", "ICON-EPS (DWD)"),
    ("ecmwf_aifs025", "ECMWF AIFS-ENS"),
    ("ukmo_global_ensemble_20km", "MOGREPS-G (UKMO)"),
    ("bom_access_global_ensemble", "ACCESS-GE (豪州BoM)"),
]
# 予報元の事前の信頼度（重み）。実績が溜まって再学習されると、学習で求めた重み（0.3〜2.0）をこの値に掛けて使う
#   主要機関（気象庁MSM/GSM・ECMWF・GFS・ICON）: 大きく / 中国・豪州系（解像度が粗い）: 小さく / その他: 中間
DEFAULT_W = {
    "jma_msm": 2.0, "jma_gsm": 2.0, "ecmwf_ifs025": 2.0, "gfs_seamless": 2.0, "icon_seamless": 2.0,
    "ens_ecmwf_ifs025": 2.0, "ens_gfs025": 2.0, "ens_icon_seamless": 2.0,
    "ukmo_seamless": 0.9, "meteofrance_seamless": 0.8, "gem_seamless": 0.8, "metno": 0.8,
    "ecmwf_aifs025_single": 0.8, "ens_ecmwf_aifs025": 0.8, "ens_gem_global": 0.8, "ens_ukmo_global_ensemble_20km": 0.8,
    "gfs_graphcast025": 0.6, "ncep_aigfs025": 0.6,
    "cma_grapes_global": 0.4, "bom_access_global": 0.4, "ens_bom_access_global_ensemble": 0.4,
}
VARIANTS_ON = os.environ.get("SNOWCAST_VARIANTS", "1") != "0"   # 0 で計算パターンの生成を止める（軽くしたいとき）
DET_VARS_EXTRA = ["wind_speed_10m", "cloud_cover", "snowfall", "freezing_level_height"]   # 表示用
DET_VARS_FULL = ["temperature_2m", "relative_humidity_2m", "precipitation",
                 "pressure_msl", "temperature_850hPa"]
DET_VARS_CORE = ["temperature_2m", "relative_humidity_2m", "precipitation",
                 "pressure_msl"]
ENS_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "pressure_msl"]
ENS_VARS_850 = ENS_VARS + ["temperature_850hPa"]   # 非対応モデルは自動でENS_VARSにフォールバック
CAL_EPS = 0.005             # 確率補正で使う logit の下限
CAL_MIN_N = 300             # 確率補正を学習する最小サンプル数（リード帯ごと）
CAL_MIN_EVENTS = 20         # 同・雪イベント最小数

DEFAULT_PARAMS = {"thr": 0.8, "scale": 0.6}   # 湿球温度しきい値(℃) と 遷移幅
STALE_MAX = 21600           # この秒数以内なら古い予報を即返し、裏で更新（取得失敗時の代替も兼ねる）
CACHE_TTL = 1800            # 予報キャッシュ 秒
SNAPSHOT_INTERVAL_H = 6     # 検証用スナップショット間隔
SNAPSHOT_MAX_LEAD = 168     # 記録するリード時間
KEEP_DAYS = int(os.environ.get("SNOWCAST_KEEP_DAYS", "120"))   # 記録保持日数
BACKUP_REPO = os.environ.get("SNOWCAST_BACKUP_REPO", "")
BACKUP_TOKEN = os.environ.get("SNOWCAST_BACKUP_TOKEN", "")
BACKUP_BRANCH = os.environ.get("SNOWCAST_BACKUP_BRANCH", "snowcast-data")
BACKUP_FILE = "snowcast.sqlite.gz"
ADMIN_TOKEN = os.environ.get("SNOWCAST_ADMIN_TOKEN", "")
OM_KEY = os.environ.get("SNOWCAST_OPENMETEO_KEY", "")   # Open-Meteo 有料プランのAPIキー(任意)。設定すると上限の影響を受けにくい
UA = os.environ.get("SNOWCAST_UA", "SNOWCAST/1.0 (github.com/snowcast)")
LIVE_TTL = 600                # 公式予報・警報・周辺アメダスの再利用秒数
SRC_TTL = 3 * 3600            # 各予報モデルの取得結果を再利用する時間（モデル自体の更新は6時間おき程度）
SRC_FALLBACK_MAX = 18 * 3600  # 取得に失敗したとき、この時間内の前回結果なら代わりに使う
FRESH_MIN_INTERVAL = 600      # 「更新」ボタンで再取得を許す最短間隔(秒)
BACKUP_INTERVAL_H = float(os.environ.get("SNOWCAST_BACKUP_H", "6"))
DB_PATH = os.environ.get("SNOWCAST_DB", os.path.join(os.path.dirname(os.path.abspath(__file__)), "snowcast.sqlite"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("snowcast")

app = Flask(__name__)
app.config["JSON_AS_ASCII"] = False
try:
    app.json.ensure_ascii = False
except Exception:
    pass

_db_lock = threading.Lock()
_fc_lock = threading.Lock()
_cache = {"time": 0, "data": None}
_src_cache = {}     # (kind, model) -> (取得時刻, データ)
_src_lock = threading.Lock()
_blocked = {}       # ホスト名 -> 上限解除の時刻(epoch)

# --- 接続の安定化 -----------------------------------------------------------
# 「_ssl.c:994: The handshake operation timed out」対策。
#  1) IPv6経路が不通/低速な環境で、IPv6を先に試して握手が固まる → 既定でIPv4を優先
#     （SNOWCAST_IPV4=0 で無効化）
#  2) 全モデルを一斉に新規TLS接続すると握手が詰まる → ホストごとの同時接続数を制限
_orig_getaddrinfo = socket.getaddrinfo


def _getaddrinfo_v4first(host, port, family=0, type=0, proto=0, flags=0):
    res = _orig_getaddrinfo(host, port, family, type, proto, flags)
    v4 = [r for r in res if r[0] == socket.AF_INET]
    return v4 + [r for r in res if r[0] != socket.AF_INET] if v4 else res


if os.environ.get("SNOWCAST_IPV4", "1") != "0":
    socket.getaddrinfo = _getaddrinfo_v4first

_HOST_SEM = {}
_HOST_SEM_LOCK = threading.Lock()
HOST_CONCURRENCY = int(os.environ.get("SNOWCAST_HOST_CONCURRENCY", "3"))


def _host_sem(host):
    with _HOST_SEM_LOCK:
        if host not in _HOST_SEM:
            _HOST_SEM[host] = threading.BoundedSemaphore(HOST_CONCURRENCY)
        return _HOST_SEM[host]
_last_fresh = [0.0]
_train_lock = threading.Lock()
_live_lock = threading.Lock()
_live = {"time": 0, "data": None}
_variants = {"data": None}    # 計算方法×データソースの組み合わせ結果（「パターン」タブ用）
_members = {"data": None}     # メンバー別の計算結果（最新の予報計算で更新。画面の「メンバー」タブ用）
_amedas_sel = {"time": 0, "sel": None}
_refreshing = threading.Event()


# ----------------------------------------------------------------------------
# 汎用
# ----------------------------------------------------------------------------
def now_jst():
    return datetime.now(JST)


def hour_floor():
    return now_jst().replace(minute=0, second=0, microsecond=0, tzinfo=None)


def tstr(dt):
    return dt.strftime("%Y-%m-%dT%H:00")


def _next_utc_midnight():
    n = datetime.now(timezone.utc)
    return (n.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)).timestamp()


def http_get(url, params=None, timeout=25, retries=2, ua=None):
    if params:
        url = url + "?" + urlparse.urlencode(params)
    host = urlparse.urlparse(url).netloc
    if _blocked.get(host, 0) > time.time():
        raise RuntimeError("HTTP 429: 予報元の1日の取得上限に達しています（日本時間9時ごろに回復）")
    last = None
    for k in range(retries + 1):
        try:
            req = urlrequest.Request(url, headers={"User-Agent": ua or "SNOWCAST/1.0"})
            with _host_sem(host):
                with urlrequest.urlopen(req, timeout=timeout) as r:
                    return r.read().decode("utf-8")
        except urlerror.HTTPError as e:
            try:
                body = e.read().decode("utf-8", "replace")
                reason = json.loads(body).get("reason") or body
            except Exception:  # noqa
                reason = e.reason
            last = RuntimeError("HTTP %s: %s" % (e.code, str(reason)[:160]))
            if e.code == 429 and "daily" in str(reason).lower():
                _blocked[host] = _next_utc_midnight()   # 当日中は再試行しても無駄（他の呼び出しも止める）
                log.warning("daily limit reached on %s; pausing until UTC midnight", host)
                break
            if 400 <= e.code < 500 and e.code != 429:
                break                       # 入力不正は再試行しても同じ
            if k < retries:
                time.sleep((3.0 if e.code == 429 else 0.8) * (k + 1))
        except Exception as e:  # noqa
            last = e
            if k < retries:
                # 接続/TLS握手のタイムアウトは混雑が原因のことが多いので長めに待つ
                time.sleep((2.5 if "timed out" in str(e) else 0.8) * (k + 1))
    raise last


def http_json(url, params=None, **kw):
    return json.loads(http_get(url, params, **kw))


def sigmoid(x):
    if x < -30:
        return 0.0
    if x > 30:
        return 1.0
    return 1.0 / (1.0 + math.exp(-x))


def interp(x, pts):
    if x <= pts[0][0]:
        return pts[0][1]
    if x >= pts[-1][0]:
        return pts[-1][1]
    for (x0, y0), (x1, y1) in zip(pts, pts[1:]):
        if x0 <= x <= x1:
            return y0 + (y1 - y0) * (x - x0) / (x1 - x0)
    return pts[-1][1]


def mean(vals):
    vals = [v for v in vals if v is not None]
    return sum(vals) / len(vals) if vals else None


def r(v, n=2):
    return None if v is None else round(v, n)


# ----------------------------------------------------------------------------
# 独自雪判別エンジン
# ----------------------------------------------------------------------------
def wet_bulb(t, rh):
    """Stull (2011) の近似式による湿球温度[℃]。"""
    rh = min(max(rh, 1.0), 100.0)
    return (t * math.atan(0.151977 * math.sqrt(rh + 8.313659))
            + math.atan(t + rh) - math.atan(rh - 1.676331)
            + 0.00391838 * rh ** 1.5 * math.atan(0.023101 * rh) - 4.686035)


def p_precip_soft(mm):
    """確定論予報の降水量から降水有無の確率へ。"""
    return 1.0 - math.exp(-mm / 0.3) if mm and mm > 0 else 0.0


def p_snow_given_precip(tw, t2, t850, thr, scale):
    """降水があるとき、それが雪である確率。"""
    z = (thr - tw) / scale
    if t850 is not None:
        # 上空が暖かいと雨・みぞれ寄り、冷たいと雪寄り
        z += max(-1.5, min(1.5, -0.25 * (t850 + 3.0)))
    if t2 > 4.0:
        z -= 0.8 * (t2 - 4.0)
    return sigmoid(z)


def current_t850():
    """予報モデルの「いま」の850hPa気温（取得済みの確定論モデルの中央値）。(値, モデル数) を返す。
    アメダスに上空観測は無いので、各モデルの現在時刻の値で代用する。取得済みデータが無ければ (None, 0)。"""
    now = now_jst().strftime("%Y-%m-%dT%H:00")
    vals = []
    with _src_lock:
        items = [(k, v) for k, v in _src_cache.items() if k[0] == "det"]
    for _k, (_t, d) in items:
        try:
            i = d["time"].index(now)
            v = d["temperature_850hPa"][i]
        except Exception:  # noqa
            continue
        if v is not None:
            vals.append(v)
    if not vals:
        return None, 0
    vals.sort()
    m = len(vals) // 2
    med = vals[m] if len(vals) % 2 else (vals[m - 1] + vals[m]) / 2
    return round(med, 1), len(vals)


def classify_phase(temp, rh, params, t850=None):
    """現在の気温・湿度から、降水があった場合の種類（雪/みぞれ/雨）と雪の確率[%]を返す。
    湿球温度＋雪判別エンジン（p_snow_given_precip）を流用。気温・湿度が欠測なら (None, None, None)。"""
    if temp is None or rh is None:
        return None, None, None
    tw = wet_bulb(temp, rh)
    ps = p_snow_given_precip(tw, temp, t850, params["thr"], params["scale"])
    if ps >= 0.75:
        label = "雪"
    elif ps >= 0.5:
        label = "雪まじりのみぞれ"
    elif ps >= 0.25:
        label = "雨まじりのみぞれ"
    else:
        label = "雨"
    return label, round(ps * 100), round(tw, 1)


SLR_PTS = [(-10, 18), (-5, 14), (-2, 11), (0, 8), (1, 6), (2, 4)]


def snow_ratio(t2):
    """降水1mmあたりの降雪の厚さ比（雪水比）。"""
    return interp(t2, SLR_PTS)


def run_member(n, mem, params, hard, depth0=0.0):
    """1つの予報系列（確定論 or アンサンブル1メンバー）を雪判別する。"""
    thr, scale = params["thr"], params["scale"]
    t_arr, h_arr, p_arr = mem["temp"], mem["rh"], mem["precip"]
    a850 = mem.get("t850")
    ps = [None] * n
    cm = [None] * n
    depth = [None] * n
    tw = [None] * n
    pp_ = [None] * n
    d = depth0
    for i in range(n):
        t, h, p = t_arr[i], h_arr[i], p_arr[i]
        if t is None or h is None or p is None:
            continue
        w = wet_bulb(t, h)
        tw[i] = w
        pc = p_snow_given_precip(w, t, a850[i] if a850 else None, thr, scale)
        pp = (1.0 if p >= 0.1 else 0.0) if hard else p_precip_soft(p)
        ps[i] = pp * pc
        pp_[i] = pp
        snow_cm = p * pc * snow_ratio(t) / 10.0
        melt = max(0.0, t) * 0.017 + p * (1.0 - pc) * 0.3
        d = max(0.0, d + snow_cm - melt)
        cm[i] = snow_cm
        depth[i] = d
    return {"ps": ps, "cm": cm, "depth": depth, "tw": tw, "pp": pp_}


def lead_factor(kind, lead):
    if kind == "det":
        return 1.0 if lead <= 48 else (0.8 if lead <= 120 else 0.5)
    return 0.8 if lead <= 48 else 1.0


# ----------------------------------------------------------------------------
# DB
# ----------------------------------------------------------------------------
@contextmanager
def db():
    """コミット/ロールバックして必ず close する（標準の with sqlite3.connect は close しない）。"""
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        yield con
        con.commit()
    except Exception:
        con.rollback()
        raise
    finally:
        con.close()


def init_db():
    with _db_lock, db() as con:
        con.execute("PRAGMA journal_mode=WAL")     # 読み書きの同時実行でロックしにくくする
        con.executescript("""
        CREATE TABLE IF NOT EXISTS kv(key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE IF NOT EXISTS fc_snap(
            issue TEXT, target TEXT, model TEXT, lead INTEGER,
            temp REAL, rh REAL, precip REAL, t850 REAL, tw REAL, p_snow REAL,
            PRIMARY KEY(issue, target, model));
        CREATE TABLE IF NOT EXISTS final_snap(
            issue TEXT, target TEXT, lead INTEGER, p REAL, lo REAL, hi REAL, cm REAL,
            PRIMARY KEY(issue, target));
        CREATE TABLE IF NOT EXISTS obs(
            time TEXT PRIMARY KEY, temp REAL, rh REAL, precip REAL,
            snow_depth REAL, snow1h REAL, pressure REAL,
            snow_flag INTEGER, flag_src TEXT, wind REAL, sun1h REAL);
        CREATE TABLE IF NOT EXISTS params(key TEXT PRIMARY KEY, value REAL);
        CREATE TABLE IF NOT EXISTS weights(
            model TEXT PRIMARY KEY, w REAL, n INTEGER, brier REAL, updated TEXT);
        CREATE TABLE IF NOT EXISTS calib(
            bin TEXT PRIMARY KEY, a REAL, b REAL, n INTEGER, events INTEGER, updated TEXT);
        CREATE INDEX IF NOT EXISTS ix_fc_target ON fc_snap(target);
        CREATE INDEX IF NOT EXISTS ix_final_target ON final_snap(target);
        """)
        have = {x[1] for x in con.execute("PRAGMA table_info(obs)")}     # 既存DBに列を追加
        for col in ("wind", "sun1h"):
            if col not in have:
                con.execute("ALTER TABLE obs ADD COLUMN %s REAL" % col)


def get_params():
    p = dict(DEFAULT_PARAMS)
    try:
        with db() as con:
            for row in con.execute("SELECT key, value FROM params"):
                p[row["key"]] = row["value"]
    except Exception:
        pass
    return p


def kv_get(key):
    try:
        with db() as con:
            row = con.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
            return row["value"] if row else None
    except Exception:
        return None


def kv_set(key, value):
    with _db_lock, db() as con:
        con.execute("INSERT OR REPLACE INTO kv VALUES (?,?)", (key, value))


def load_persisted_forecast():
    """再起動/スリープ明けでも直近の予報をすぐ返せるよう、DBに保存した最後の予報を読み込む。"""
    raw = kv_get("last_forecast")
    if not raw:
        return
    try:
        js = json.loads(raw)
        _cache.update({"time": float(js["saved"]), "data": js["data"]})
        log.info("last forecast loaded from DB (age %d min)", (time.time() - _cache["time"]) / 60)
    except Exception as e:  # noqa
        log.warning("persisted forecast unreadable: %s", e)


def get_weights():
    try:
        with db() as con:
            return {row["model"]: row["w"] for row in con.execute("SELECT model, w FROM weights")}
    except Exception:
        return {}


def logit(p):
    p = min(1.0 - CAL_EPS, max(CAL_EPS, p))
    return math.log(p / (1.0 - p))


def get_calib():
    """リード時間帯ごとの確率補正係数 {bin: {a, b, n, events, updated}}"""
    try:
        with db() as con:
            return {row["bin"]: dict(row) for row in
                    con.execute("SELECT bin, a, b, n, events, updated FROM calib")}
    except Exception:
        return {}


def calibrate(p, lead, calib):
    """統合確率 p を実測ベースの Platt 補正で較正する（単調変換なので lo<=p<=hi は保たれる）。"""
    if p is None or not calib:
        return p
    c = calib.get(lead_bin(lead))
    if not c:
        return p

    def f(q):
        return sigmoid(c["a"] * logit(q) + c["b"])
    if p < CAL_EPS:     # 降水なし等の極小確率は連続的に比例縮小/拡大
        return min(1.0, p * f(CAL_EPS) / CAL_EPS)
    return f(p)


# ----------------------------------------------------------------------------
# DBバックアップ/復元（Render無料プランはディスクが再起動で消えるため、GitHubに退避）
#   専用ブランチに「親なし1コミット」を強制更新するので、リポジトリ履歴が肥大化しない。
# ----------------------------------------------------------------------------
_backup_lock = threading.Lock()
_last_backup = 0.0


def backup_enabled():
    return bool(BACKUP_REPO and BACKUP_TOKEN)


def _gh(method, path, body=None, accept="application/vnd.github+json", timeout=60):
    url = "https://api.github.com/repos/%s%s" % (BACKUP_REPO, path)
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Authorization": "Bearer " + BACKUP_TOKEN, "Accept": accept,
               "User-Agent": "SNOWCAST/1.0", "X-GitHub-Api-Version": "2022-11-28"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urlrequest.Request(url, data=data, method=method, headers=headers)
    with urlrequest.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def db_restore():
    """DBファイルが無いとき（=再起動直後）だけ、GitHubのバックアップから復元する。"""
    global _last_backup
    if not backup_enabled() or os.path.exists(DB_PATH):
        return False
    try:
        raw = _gh("GET", "/contents/%s?ref=%s" % (BACKUP_FILE, urlparse.quote(BACKUP_BRANCH)),
                  accept="application/vnd.github.raw+json", timeout=90)
        tmp = DB_PATH + ".restore"
        with open(tmp, "wb") as f:
            f.write(gzip.decompress(raw))
        chk = sqlite3.connect(tmp)
        try:
            chk.execute("SELECT COUNT(*) FROM obs").fetchone()
        finally:
            chk.close()
        for ext in ("-wal", "-shm"):
            try:
                os.remove(DB_PATH + ext)
            except OSError:
                pass
        os.replace(tmp, DB_PATH)
        _last_backup = time.time()
        log.info("DB restored from GitHub backup (%d bytes)", len(raw))
        return True
    except urlerror.HTTPError as e:
        if e.code == 404:
            log.info("no DB backup found yet (first run)")
        else:
            log.warning("DB restore failed: HTTP %s", e.code)
    except Exception as e:  # noqa
        log.warning("DB restore failed: %s", e)
    return False


def db_backup(force=False):
    """DBを一貫したコピーにして gzip し、GitHubの専用ブランチへ上書き保存する。"""
    global _last_backup
    if not backup_enabled() or not os.path.exists(DB_PATH):
        return False
    if not _backup_lock.acquire(blocking=False):
        return False
    tmp = DB_PATH + ".bak"
    try:
        if not force and time.time() - _last_backup < BACKUP_INTERVAL_H * 3600:
            return False
        src, dst = sqlite3.connect(DB_PATH, timeout=30), sqlite3.connect(tmp)
        try:
            src.backup(dst)
        finally:
            dst.close()
            src.close()
        with open(tmp, "rb") as f:
            payload = gzip.compress(f.read(), 6)
        blob = json.loads(_gh("POST", "/git/blobs",
                              {"content": base64.b64encode(payload).decode("ascii"), "encoding": "base64"}))
        del payload
        tree = json.loads(_gh("POST", "/git/trees", {"tree": [
            {"path": BACKUP_FILE, "mode": "100644", "type": "blob", "sha": blob["sha"]}]}))
        commit = json.loads(_gh("POST", "/git/commits", {
            "message": "snowcast db backup " + now_jst().strftime("%Y-%m-%d %H:%M"),
            "tree": tree["sha"], "parents": []}))
        ref = "refs/heads/" + BACKUP_BRANCH
        try:
            _gh("PATCH", "/git/" + ref, {"sha": commit["sha"], "force": True})
        except urlerror.HTTPError as e:
            if e.code in (404, 422):    # ブランチ未作成
                _gh("POST", "/git/refs", {"ref": ref, "sha": commit["sha"]})
            else:
                raise
        _last_backup = time.time()
        log.info("DB backup uploaded")
        return True
    except Exception as e:  # noqa
        log.warning("DB backup failed: %s", e)
        return False
    finally:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass
        _backup_lock.release()


def keepalive_loop(url):
    """Render無料プランのスリープ（15分無アクセス）対策。自分の /health を定期的に叩く。"""
    while True:
        time.sleep(600)
        try:
            http_get(url.rstrip("/") + "/health", timeout=15, retries=0)
        except Exception as e:  # noqa
            log.warning("keepalive failed: %s", e)


# ----------------------------------------------------------------------------
# 予報データ取得 (Open-Meteo)
# ----------------------------------------------------------------------------
def _base_params():
    p = {
        "latitude": LOCATION["lat"], "longitude": LOCATION["lon"],
        "elevation": LOCATION["elev"], "timezone": "Asia/Tokyo",
        "forecast_days": HORIZON_DAYS + 1, "wind_speed_unit": "ms",
    }
    if OM_KEY:
        p["apikey"] = OM_KEY
    return p


def _om_host(kind):
    pre = "customer-" if OM_KEY else ""
    return "https://%s%s.open-meteo.com/v1/%s" % (pre, "ensemble-api" if kind == "ens" else "api",
                                                  "ensemble" if kind == "ens" else "forecast")


def fetch_det(model):
    url = _om_host("det")
    last = None
    for vars_, minimal in ((DET_VARS_FULL + DET_VARS_EXTRA, False), (DET_VARS_FULL, False),
                           (DET_VARS_CORE, False), (DET_VARS_CORE, True)):
        try:
            p = _base_params()
            if minimal:
                p.pop("elevation", None)
                p["forecast_days"] = 7
            p.update({"models": model, "hourly": ",".join(vars_)})
            js = http_json(url, p, retries=3, timeout=12)
            h = js["hourly"]
            out = {"time": h["time"], "grid": {"lat": js.get("latitude"), "lon": js.get("longitude")}}
            for v in vars_:
                out[v] = h.get(v) or h.get(f"{v}_{model}")
            if not out.get("temperature_2m") or all(x is None for x in out["temperature_2m"]):
                raise ValueError("no data")
            return out
        except Exception as e:  # noqa
            last = e
            if not (isinstance(e, ValueError) or str(e).startswith("HTTP 400")):
                break
    raise last


def _parse_ens(js):
    h = js["hourly"]
    members = []
    for k in h:
        if k.startswith("temperature_2m"):
            suf = k[len("temperature_2m"):]
            t850 = h.get("temperature_850hPa" + suf)
            if t850 is not None and all(x is None for x in t850):
                t850 = None     # 未対応モデルは全欠測で返る場合がある
            m = {
                "temperature_2m": h[k],
                "relative_humidity_2m": h.get("relative_humidity_2m" + suf),
                "precipitation": h.get("precipitation" + suf),
                "pressure_msl": h.get("pressure_msl" + suf),
                "temperature_850hPa": t850,
            }
            if m["relative_humidity_2m"] and m["precipitation"]:
                members.append(m)
    if not members:
        raise ValueError("no members")
    return {"time": h["time"], "members": members, "grid": {"lat": js.get("latitude"), "lon": js.get("longitude")}}


def fetch_ens(model):
    """アンサンブル全メンバー取得。850hPa気温つき→失敗時は地上要素のみで再取得。"""
    url = _om_host("ens")
    last = None
    for vars_, retries in ((ENS_VARS_850, 1), (ENS_VARS, 2)):
        try:
            p = _base_params()
            p.update({"models": model, "hourly": ",".join(vars_)})
            return _parse_ens(http_json(url, p, timeout=40, retries=retries))
        except Exception as e:  # noqa
            last = e
            if str(e).startswith("HTTP 429"):
                break
    raise last


def _cached_fetch(kind, key, fn, fresh=False):
    """モデルごとに取得結果を SRC_TTL 秒再利用する。失敗しても前回結果が新しければそれを使う。"""
    now = time.time()
    with _src_lock:
        hit = _src_cache.get((kind, key))
    if hit and not fresh and now - hit[0] < SRC_TTL:
        return hit[1]
    try:
        data = fn(key)
    except Exception as e:  # noqa
        if hit and now - hit[0] < SRC_FALLBACK_MAX:
            log.warning("%s %s fetch failed (%s); using data from %d min ago", kind, key, e, (now - hit[0]) / 60)
            return hit[1]
        raise
    with _src_lock:
        _src_cache[(kind, key)] = (now, data)
    return data


def fetch_metno(_key=None):
    """MET Norway Locationforecast。Open-Meteo を経由しない独立した予報元（1時間値＋後半は6時間値を補間）。"""
    js = http_json("https://api.met.no/weatherapi/locationforecast/2.0/compact",
                   {"lat": round(LOCATION["lat"], 4), "lon": round(LOCATION["lon"], 4),
                    "altitude": int(LOCATION["elev"])}, ua=UA, timeout=25, retries=1)
    pts = []
    for e in js["properties"]["timeseries"]:
        t = datetime.fromisoformat(e["time"].replace("Z", "+00:00")).astimezone(JST).replace(minute=0, second=0, microsecond=0)
        d = e["data"]
        det = d["instant"]["details"]
        p1 = ((d.get("next_1_hours") or {}).get("details") or {}).get("precipitation_amount")
        p6 = ((d.get("next_6_hours") or {}).get("details") or {}).get("precipitation_amount")
        pts.append((t, det.get("air_temperature"), det.get("relative_humidity"), det.get("air_pressure_at_sea_level"),
                    det.get("wind_speed"), det.get("cloud_area_fraction"), p1, p6))
    if len(pts) < 2:
        raise ValueError("no data")
    out = {k: [] for k in ("time", "temperature_2m", "relative_humidity_2m", "pressure_msl",
                           "wind_speed_10m", "cloud_cover", "precipitation")}

    def lerp(a, b, f):
        return None if a is None or b is None else a + (b - a) * f

    for k in range(len(pts) - 1):
        a, b = pts[k], pts[k + 1]
        gap = max(1, int(round((b[0] - a[0]).total_seconds() / 3600)))
        for j in range(gap):
            f = j / gap
            if gap == 1 and a[6] is not None:
                pr = a[6]
            elif a[7] is not None:
                pr = a[7] / 6.0
            else:
                pr = a[6]
            out["time"].append((a[0] + timedelta(hours=j)).strftime("%Y-%m-%dT%H:00"))
            out["temperature_2m"].append(lerp(a[1], b[1], f))
            out["relative_humidity_2m"].append(lerp(a[2], b[2], f))
            out["pressure_msl"].append(lerp(a[3], b[3], f))
            out["wind_speed_10m"].append(lerp(a[4], b[4], f))
            out["cloud_cover"].append(lerp(a[5], b[5], f))
            out["precipitation"].append(pr)
    if all(x is None for x in out["temperature_2m"]):
        raise ValueError("no data")
    try:
        c = js["geometry"]["coordinates"]
        out["grid"] = {"lat": c[1], "lon": c[0]}
    except Exception:  # noqa
        pass
    return out


CUSTOM_DET = {"metno": fetch_metno}     # Open-Meteo以外から取る確定論モデル


# ----------------------------------------------------------------------------
# 公式予報・警報・周辺アメダス（雪判別の計算には使わず、実況・参考情報として表示）
# ----------------------------------------------------------------------------
JMA = "https://www.jma.go.jp/bosai"
WARN_NAMES = {"02": "暴風雪警報", "03": "大雨警報", "04": "洪水警報", "05": "暴風警報", "06": "大雪警報",
              "07": "波浪警報", "08": "高潮警報", "10": "大雨注意報", "12": "大雪注意報", "13": "風雪注意報",
              "14": "雷注意報", "15": "強風注意報", "16": "波浪注意報", "17": "融雪注意報", "18": "洪水注意報",
              "19": "高潮注意報", "20": "濃霧注意報", "21": "乾燥注意報", "22": "なだれ注意報", "23": "低温注意報",
              "24": "霜注意報", "25": "着氷注意報", "26": "着雪注意報", "27": "その他の注意報",
              "32": "暴風雪特別警報", "33": "大雨特別警報", "35": "暴風特別警報", "36": "大雪特別警報"}
SNOW_WARN = {"02", "06", "12", "13", "17", "22", "23", "25", "26", "32", "36"}


def _area(areas, code, strict=False):
    for a in areas or []:
        if str((a.get("area") or {}).get("code")) == str(code):
            return a
    return None if strict or not areas else areas[0]


def _parse_jma_forecast(data):
    res = {"report": (data[0].get("reportDatetime") or "")[:16]}
    ts = data[0]["timeSeries"]
    a0 = _area(ts[0]["areas"], LOCATION["jma_area"])
    res["area_name"] = (a0.get("area") or {}).get("name", "")
    short = {"weather": [{"date": t[:10], "text": (w or "").replace("\u3000", " ")}
                         for t, w in zip(ts[0]["timeDefines"], a0.get("weathers", []))], "pops": [], "temps": []}
    if len(ts) > 1:
        a1 = _area(ts[1]["areas"], LOCATION["jma_area"])
        short["pops"] = [{"time": t[:16], "pop": p} for t, p in zip(ts[1]["timeDefines"], (a1 or {}).get("pops", []))]
    if len(ts) > 2:
        a2 = _area(ts[2]["areas"], LOCATION["amedas"], strict=True)
        short["temps"] = [{"time": t[:16], "temp": v} for t, v in zip(ts[2]["timeDefines"], (a2 or {}).get("temps", []))]
    res["short"] = short
    week = []
    if len(data) > 1:
        wts = data[1]["timeSeries"]
        wa = _area(wts[0]["areas"], LOCATION["jma_office"])
        ta = _area(wts[1]["areas"], LOCATION["amedas"], strict=True) if len(wts) > 1 else None
        for i, t in enumerate(wts[0]["timeDefines"]):
            def at(src, key):
                v = (src or {}).get(key) or []
                return v[i] if i < len(v) else ""
            week.append({"date": t[:10], "pop": at(wa, "pops"), "rel": at(wa, "reliabilities"),
                         "tmin": at(ta, "tempsMin"), "tmax": at(ta, "tempsMax")})
    res["week"] = week
    return res


def _parse_jma_warning(js):
    items, seen, found = [], set(), False
    for code in (LOCATION["jma_city"], LOCATION["jma_area"]):
        for at in js.get("areaTypes", []):
            for a in at.get("areas", []):
                if str(a.get("code")) != code:
                    continue
                found = True
                for w in a.get("warnings", []):
                    c = str(w.get("code", ""))
                    if not c or w.get("status", "") in ("解除", "発表警報・注意報はなし") or c in seen:
                        continue
                    seen.add(c)
                    items.append({"code": c, "name": WARN_NAMES.get(c, "警報・注意報(コード%s)" % c),
                                  "status": w.get("status", ""), "snow": c in SNOW_WARN})
        if found:
            break
    return {"report": (js.get("reportDatetime") or "")[:16], "items": items, "found": found}


def fetch_official():
    """気象庁の公式 府県予報 と 警報・注意報。片方が失敗してももう片方は返す。"""
    out = {"fetched": now_jst().strftime("%Y-%m-%d %H:%M")}
    off = LOCATION["jma_office"]
    try:
        out.update(_parse_jma_forecast(http_json("%s/forecast/data/forecast/%s.json" % (JMA, off), timeout=15, retries=1)))
    except Exception as e:  # noqa
        out["forecast_error"] = str(e)[:160]
    try:
        out["warnings"] = _parse_jma_warning(http_json("%s/warning/data/warning/%s.json" % (JMA, off), timeout=15, retries=1))
    except Exception as e:  # noqa
        out["warning_error"] = str(e)[:160]
    return out


def _hav(lat1, lon1, lat2, lon2):
    p = math.pi / 180
    a = (math.sin((lat2 - lat1) * p / 2) ** 2
         + math.cos(lat1 * p) * math.cos(lat2 * p) * math.sin((lon2 - lon1) * p / 2) ** 2)
    return 12742 * math.asin(math.sqrt(a))


def amedas_neighbors(radius=50, k=10):
    """周辺アメダス地点（観測所一覧から距離で選ぶ。7日キャッシュ）。"""
    if _amedas_sel["sel"] is not None and time.time() - _amedas_sel["time"] < 7 * 86400:
        return _amedas_sel["sel"]
    tbl = http_json(JMA + "/amedas/const/amedastable.json", timeout=20, retries=1)
    sel = []
    for code, st in tbl.items():
        if code == LOCATION["amedas"]:
            continue
        try:
            d = _hav(LOCATION["lat"], LOCATION["lon"], st["lat"][0] + st["lat"][1] / 60, st["lon"][0] + st["lon"][1] / 60)
        except Exception:  # noqa
            continue
        if d <= radius:
            sel.append({"code": code, "name": st.get("kjName") or st.get("enName") or code,
                        "dist": round(d, 1), "alt": st.get("alt"),
                        "lat": round(st["lat"][0] + st["lat"][1] / 60, 5), "lon": round(st["lon"][0] + st["lon"][1] / 60, 5)})
    sel.sort(key=lambda x: x["dist"])
    sel = sel[:k]
    _amedas_sel.update(time=time.time(), sel=sel)
    return sel


def _amedas_row(code, name, dist, alt, rec, self_=False, lat=None, lon=None, params=None, t850=None):
    temp, rh = _v(rec, "temp"), _v(rec, "humidity")
    p10, p1 = _v(rec, "precipitation10m"), _v(rec, "precipitation1h")
    depth, s1 = _v(rec, "snow"), _v(rec, "snow1h")
    pr = p10 if p10 is not None else p1
    if s1 is not None:
        snow, basis = (1 if s1 > 0 else 0), "実測"
    elif pr is not None and temp is not None:
        snow, basis = (1 if (pr > 0 and temp <= 0.5) else 0), "推定"
    else:
        snow, basis = None, ""
    phase, p_snow, tw = classify_phase(temp, rh, params or get_params(), t850)
    if pr is not None and pr > 0 and s1 is not None and s1 > 0 and phase in ("雨", "雨まじりのみぞれ"):
        phase = "雪まじりのみぞれ"          # 実測で降雪があれば、雨と判定しない
    return {"code": code, "name": name, "dist": dist, "alt": alt, "lat": lat, "lon": lon, "self": self_, "temp": temp, "rh": rh,
            "phase": phase, "p_snow": p_snow, "tw": tw, "raining": (None if pr is None else pr > 0),
            "precip1h": p1, "snow_depth": depth, "snow1h": s1, "wind": _v(rec, "wind"),
            "sun1h": _v(rec, "sun1h"), "snow": snow, "basis": basis}


def fetch_nearby():
    """甲府と周辺アメダスの最新10分値（全国1ファイルの一括データから抜き出す）。"""
    base = JMA + "/amedas/data"
    latest = http_get(base + "/latest_time.txt", timeout=15, retries=1).strip()
    dt = datetime.fromisoformat(latest)
    snap = http_json("%s/map/%s.json" % (base, dt.strftime("%Y%m%d%H%M%S")), timeout=25, retries=1)
    rows = []
    prm = get_params()
    t850, t850_n = current_t850()
    me = snap.get(LOCATION["amedas"])
    if me:
        rows.append(_amedas_row(LOCATION["amedas"], LOCATION["name"] + "（自地点）", 0, LOCATION["elev"], me, True, LOCATION["lat"], LOCATION["lon"], prm, t850))
    for st in amedas_neighbors():
        rec = snap.get(st["code"])
        if rec:
            rows.append(_amedas_row(st["code"], st["name"], st["dist"], st["alt"], rec, False, st.get("lat"), st.get("lon"), prm, t850))
    nb = [x for x in rows if not x["self"]]
    return {"time": dt.strftime("%Y-%m-%dT%H:%M"), "rows": rows, "t850": t850, "t850_n": t850_n,
            "summary": {"stations": len(nb), "snowing": sum(1 for x in nb if x["snow"] == 1),
                        "with_depth": sum(1 for x in nb if (x["snow_depth"] or 0) > 0),
                        "max_depth": max([x["snow_depth"] or 0 for x in nb], default=0)}}


def get_live(force=False):
    """公式予報・警報・周辺アメダスをまとめて返す（LIVE_TTL秒キャッシュ。失敗時は前回分を古い印つきで返す）。"""
    with _live_lock:
        if _live["data"] and not force and time.time() - _live["time"] < LIVE_TTL:
            return _live["data"]
        prev = _live["data"] or {}
        out = {"generated_at": now_jst().strftime("%Y-%m-%d %H:%M")}
        for key, fn in (("official", fetch_official), ("nearby", fetch_nearby)):
            try:
                out[key] = fn()
            except Exception as e:  # noqa
                log.warning("live %s failed: %s", key, e)
                out[key] = dict(prev[key], stale=True) if isinstance(prev.get(key), dict) and "error" not in prev[key] \
                    else {"error": str(e)[:200]}
        _live.update(time=time.time(), data=out)
        return out


def fetch_all(fresh=False):
    det, ens, errors = {}, {}, {}
    jobs = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        for key, _ in DET_MODELS:
            jobs.append(("det", key, ex.submit(_cached_fetch, "det", key, CUSTOM_DET.get(key, fetch_det), fresh)))
        for key, _ in ENS_MODELS:
            jobs.append(("ens", key, ex.submit(_cached_fetch, "ens", key, fetch_ens, fresh)))
        for kind, key, fut in jobs:
            try:
                (det if kind == "det" else ens)[key] = fut.result()
            except Exception as e:  # noqa
                errors[("ens_" if kind == "ens" else "") + key] = str(e)[:200]
                log.warning("fetch %s %s failed: %s", kind, key, e)
    # 接続/TLS握手のタイムアウトで落ちたものは、混雑が引いた後に1本ずつ再取得する
    for kind, key, _f in jobs:
        ek = ("ens_" if kind == "ens" else "") + key
        if "timed out" not in errors.get(ek, ""):
            continue
        try:
            time.sleep(1.5)
            fn = fetch_ens if kind == "ens" else CUSTOM_DET.get(key, fetch_det)
            (det if kind == "det" else ens)[key] = _cached_fetch(kind, key, fn, True)
            errors.pop(ek, None)
        except Exception as e:  # noqa
            errors[ek] = str(e)[:200]
            log.warning("retry %s %s failed: %s", kind, key, e)
    return det, ens, errors


# ----------------------------------------------------------------------------
# 統合
# ----------------------------------------------------------------------------
# ----------------------------------------------------------------------------
# 計算パターン（雪判別の方法 × データソースの組み合わせ）
# ----------------------------------------------------------------------------
VARIANT_METHODS = [   # (key, 名前, 短い名前, 説明)
    ("tw", "湿球温度（学習済み）", "湿球", "現行の判別。湿球温度と850hPa気温、地上気温のロジスティック判別"),
    ("tw0", "湿球温度のみ", "湿球(850なし)", "850hPa気温を使わず、湿球温度と地上気温だけで判別"),
    ("tw_lo", "湿球温度（雨寄り）", "湿球(雨寄り)", "湿球温度のしきい値を0.5℃下げる（雨・みぞれになりやすい側）"),
    ("tw_hi", "湿球温度（雪寄り）", "湿球(雪寄り)", "湿球温度のしきい値を0.5℃上げる（雪になりやすい側）"),
    ("t2", "地上気温のみ", "地上気温", "地上気温1℃付近を境に雨・雪を判別する単純な方法"),
    ("t850", "850hPa気温主体", "850hPa", "上空の気温で判別。850hPaが無いモデルは湿球温度で代用"),
    ("frz", "0℃高度", "0℃高度", "0℃高度が低いほど雪。確定論モデルのみ、他は湿球温度で代用"),
    ("msnow", "モデル降雪量", "モデル降雪", "モデル自身が出す降雪量で判別。確定論モデルのみ、他は湿球温度で代用"),
]
VARIANT_SETS = [      # (key, 名前, 短い名前, 説明, 対象モデルの条件, 学習重みを使うか)
    ("all_w", "全モデル（学習重み）", "全(重み)", "すべての予報モデルを、実測で学習した重みで統合（現行）",
     lambda s: True, True),
    ("all_eq", "全モデル（等重み）", "全(等)", "すべての予報モデルを同じ重みで統合", lambda s: True, False),
    ("det", "確定論のみ", "確定論", "確定論モデル（1本の予報）だけで統合", lambda s: s["kind"] == "det", True),
    ("ens", "アンサンブルのみ", "アンサンブル", "アンサンブル（多数メンバー）だけで統合", lambda s: s["kind"] == "ens", True),
    ("jma", "気象庁のみ", "気象庁", "気象庁 MSM・GSM だけ", lambda s: s["key"] in ("jma_msm", "jma_gsm"), False),
    ("ecmwf", "ECMWF系のみ", "ECMWF", "ECMWF の確定論・ENS・AIFS だけ",
     lambda s: s["key"] in ("ecmwf_ifs025", "ecmwf_aifs025_single", "ens_ecmwf_ifs025", "ens_ecmwf_aifs025"), False),
    ("noaa", "NOAA系のみ", "NOAA", "GFS・GraphCast・AIGFS・GEFS だけ",
     lambda s: s["key"] in ("gfs_seamless", "gfs_graphcast025", "ncep_aigfs025", "ens_gfs025"), False),
]


def p_snow_method(method, w, t2, t850, params, fsnow, frz):
    """降水があるとき雪である確率を、方法ごとに求める。必要なデータが無ければ現行方式(tw)で代用。"""
    thr, scale = params["thr"], params["scale"]
    if method == "tw0":
        return p_snow_given_precip(w, t2, None, thr, scale)
    if method == "tw_lo":
        return p_snow_given_precip(w, t2, t850, thr - 0.5, scale)
    if method == "tw_hi":
        return p_snow_given_precip(w, t2, t850, thr + 0.5, scale)
    if method == "t2":
        return sigmoid((1.0 - t2) / 0.7)
    if method == "t850" and t850 is not None:
        z = (-2.5 - t850) / 1.5
        if t2 > 4.0:
            z -= 0.8 * (t2 - 4.0)
        return sigmoid(z)
    if method == "frz" and frz is not None:
        z = (LOCATION["elev"] + 400.0 - frz) / 250.0
        if t2 > 4.0:
            z -= 0.8 * (t2 - 4.0)
        return sigmoid(z)
    if method == "msnow" and fsnow is not None:
        return 1.0 - math.exp(-max(0.0, fsnow) / 0.15)
    return p_snow_given_precip(w, t2, t850, thr, scale)


def run_variant(n, mem, method, params, hard):
    """1メンバーを指定の方法で判別し、(降雪確率, 降雪量cm) を返す。"""
    tw = mem.get("_tw")
    if tw is None:
        tw = mem["_tw"] = [wet_bulb(t, h) if t is not None and h is not None else None
                           for t, h in zip(mem["temp"], mem["rh"])]
    a850, fs, fz = mem.get("t850"), mem.get("fsnow"), mem.get("frz")
    ps, cm = [None] * n, [None] * n
    for i in range(n):
        t, p, w = mem["temp"][i], mem["precip"][i], tw[i]
        if t is None or p is None or w is None:
            continue
        pc = p_snow_method(method, w, t, a850[i] if a850 else None, params,
                           fs[i] if fs else None, fz[i] if fz else None)
        pp = (1.0 if p >= 0.1 else 0.0) if hard else p_precip_soft(p)
        ps[i] = pp * pc
        cm[i] = p * pc * snow_ratio(t) / 10.0
    return ps, cm


def _has_data(method, s):
    m0 = s["members"][0]
    if method in ("tw0", "t850"):
        return any(m.get("t850") for m in s["members"])
    if method == "frz":
        return any(x is not None for x in m0.get("frz") or [])
    if method == "msnow":
        return any(x is not None for x in m0.get("fsnow") or [])
    return True


def build_variants(srcs, n, T, day_idx, params, calib, hourly, daily):
    """方法(8) × データソース(7) の組み合わせごとに降雪確率を計算する。"""
    sel3 = list(range(0, n, 3))
    days = list(day_idx.keys())
    cache = {}
    for mk, _, _, _ in VARIANT_METHODS:
        for s in srcs:
            if mk != "tw" and not _has_data(mk, s):
                cache[(mk, s["key"])] = cache[("tw", s["key"])]     # 差が出ないので使い回す
                continue
            hard = s["kind"] == "ens"
            runs = [run_variant(n, m, mk, params, hard) for m in s["members"]]
            ps = [mean([rn[0][i] for rn in runs]) for i in range(n)]
            dd = {}
            for d, idxs in day_idx.items():
                tot = []
                for _, cm in runs:
                    cms = [cm[i] for i in idxs if cm[i] is not None]
                    if len(cms) >= max(6, len(idxs) // 2):
                        tot.append(sum(cms))
                if tot:
                    dd[d] = (mean([1.0 if x >= 0.5 else 0.0 for x in tot]) if hard else min(1.0, tot[0] / 0.5), mean(tot))
            cache[(mk, s["key"])] = (ps, dd)
    out = {"issue": tstr(hour_floor()), "t": [T[i] for i in sel3], "days": days,
           "methods": [{"key": k, "label": a, "short": b, "desc": c} for k, a, b, c in VARIANT_METHODS],
           "sets": [{"key": k, "label": a, "short": b, "desc": c} for k, a, b, c, _, _ in VARIANT_SETS],
           "variants": [],
           "base": {"p": [hourly[i].get("p") for i in sel3],
                    "d": [next((x["p"] for x in daily if x["date"] == d), None) for d in days]}}
    for mi, (mk, _, _, _) in enumerate(VARIANT_METHODS):
        for si, (_, _, _, _, pred, use_w) in enumerate(VARIANT_SETS):
            items = [s for s in srcs if pred(s)]
            if not items:
                continue
            p_h = []
            for i in sel3:
                num = den = 0.0
                for s in items:
                    v = cache[(mk, s["key"])][0][i]
                    if v is not None:
                        w = (s["w"] * lead_factor(s["kind"], i)) if use_w else 1.0
                        num += w * v
                        den += w
                p_h.append(r(calibrate(num / den, i, calib), 3) if den else None)
            p_d, c_d = [], []
            for d in days:
                num = den = cs = 0.0
                for s in items:
                    x = cache[(mk, s["key"])][1].get(d)
                    if x:
                        w = s["w"] if use_w else 1.0
                        num += w * x[0]
                        cs += w * x[1]
                        den += w
                p_d.append(r(num / den, 3) if den else None)
                c_d.append(r(cs / den, 1) if den else None)
            out["variants"].append({"m": mi, "s": si, "p": p_h, "d": p_d, "c": c_d})
    return out


def build_forecast(det=None, ens=None, errors=None, start=None, fresh=False):
    """予報を取得し、モデル毎に雪判別→統合。(公開JSON, 検証用行, 最終行) を返す。"""
    if det is None and ens is None:
        det, ens, errors = fetch_all(fresh)
    errors = errors or {}
    if not det and not ens:
        raise RuntimeError("予報データを取得できませんでした: " + json.dumps(errors, ensure_ascii=False))

    start = start or hour_floor()
    n = HORIZON_H
    T = [tstr(start + timedelta(hours=i)) for i in range(n)]
    tidx = {t: i for i, t in enumerate(T)}
    params = get_params()
    wts = get_weights()
    calib = get_calib()

    def al(times, arr):
        out = [None] * n
        if not arr:
            return out
        for j, t in enumerate(times):
            i = tidx.get(t)
            if i is not None and j < len(arr):
                out[i] = arr[j]
        return out

    # 実測の最新積雪深を初期値に
    depth0 = 0.0
    try:
        with db() as con:
            row = con.execute("SELECT snow_depth FROM obs WHERE snow_depth IS NOT NULL "
                              "ORDER BY time DESC LIMIT 1").fetchone()
            if row and row["snow_depth"]:
                depth0 = float(row["snow_depth"])
    except Exception:
        pass

    srcs = []
    for key, label in DET_MODELS:
        r_ = det.get(key)
        if not r_:
            continue
        tm = r_["time"]
        mem = {
            "temp": al(tm, r_.get("temperature_2m")), "rh": al(tm, r_.get("relative_humidity_2m")),
            "precip": al(tm, r_.get("precipitation")), "pres": al(tm, r_.get("pressure_msl")),
            "t850": al(tm, r_.get("temperature_850hPa")) if r_.get("temperature_850hPa") else None,
            "wind": al(tm, r_.get("wind_speed_10m")), "cloud": al(tm, r_.get("cloud_cover")),
            "fsnow": al(tm, r_.get("snowfall")), "frz": al(tm, r_.get("freezing_level_height")),
        }
        srcs.append({"key": key, "label": label, "kind": "det", "members": [mem], "grid": r_.get("grid")})
    for key, label in ENS_MODELS:
        r_ = ens.get(key)
        if not r_:
            continue
        tm = r_["time"]
        mems = []
        for m in r_["members"]:
            mems.append({
                "temp": al(tm, m["temperature_2m"]), "rh": al(tm, m["relative_humidity_2m"]),
                "precip": al(tm, m["precipitation"]), "pres": al(tm, m.get("pressure_msl")),
                "t850": al(tm, m["temperature_850hPa"]) if m.get("temperature_850hPa") else None,
                "wind": [None] * n, "cloud": [None] * n, "fsnow": [None] * n, "frz": [None] * n,
            })
        srcs.append({"key": "ens_" + key, "label": label, "kind": "ens", "members": mems, "grid": r_.get("grid")})

    # 日付グループ
    day_idx = {}
    for i, t in enumerate(T):
        day_idx.setdefault(t[:10], []).append(i)

    for s in srcs:
        hard = s["kind"] == "ens"
        runs = [run_member(n, m, params, hard, depth0) for m in s["members"]]
        s["runs"] = runs
        s["w"] = DEFAULT_W.get(s["key"], 1.0) * wts.get(s["key"], 1.0)

        def avg(field, runs=runs):
            return [mean([rn[field][i] for rn in runs]) for i in range(n)]

        def pdep(th, runs=runs):
            return [mean([1.0 if (rn["depth"][i] or 0.0) >= th else 0.0 for rn in runs]) for i in range(n)]

        s["m"] = {"ps": avg("ps"), "pp": avg("pp"), "cm": avg("cm"), "depth": avg("depth"), "tw": avg("tw"),
                  "pd1": pdep(1.0), "pd5": pdep(5.0),
                  "temp": [mean([m["temp"][i] for m in s["members"]]) for i in range(n)],
                  "rh": [mean([m["rh"][i] for m in s["members"]]) for i in range(n)],
                  "precip": [mean([m["precip"][i] for m in s["members"]]) for i in range(n)],
                  "pres": [mean([m["pres"][i] for m in s["members"]]) for i in range(n)],
                  "t850": [mean([m["t850"][i] for m in s["members"] if m["t850"]]) for i in range(n)],
                  "wind": [mean([m["wind"][i] for m in s["members"]]) for i in range(n)],
                  "cloud": [mean([m["cloud"][i] for m in s["members"]]) for i in range(n)],
                  "fsnow": [mean([m["fsnow"][i] for m in s["members"]]) for i in range(n)],
                  "frz": [mean([m["frz"][i] for m in s["members"]]) for i in range(n)]}
        # 日別
        s["days"] = {}
        for d, idxs in day_idx.items():
            tot, dmax = [], []
            for rn in runs:
                cms = [rn["cm"][i] for i in idxs if rn["cm"][i] is not None]
                dps = [rn["depth"][i] for i in idxs if rn["depth"][i] is not None]
                if len(cms) < max(6, len(idxs) // 2):
                    continue
                tot.append(sum(cms))
                dmax.append(max(dps))
            if not tot:
                continue
            if s["kind"] == "ens":
                ex = mean([1.0 if x >= 0.5 else 0.0 for x in tot])
            else:
                ex = min(1.0, tot[0] / 0.5)
            s["days"][d] = {
                "ex": ex, "cm": mean(tot), "dmax": mean(dmax),
                "d1": mean([1.0 if x >= 1 else 0.0 for x in dmax]),
                "d5": mean([1.0 if x >= 5 else 0.0 for x in dmax]),
                "d10": mean([1.0 if x >= 10 else 0.0 for x in dmax]),
            }

    # メンバー別の結果（「メンバー」タブ用）。3時間ごとに間引いて軽くする
    sel3 = list(range(0, n, 3))
    mem_out = {"issue": tstr(start), "t": [T[i] for i in sel3], "days": list(day_idx.keys()), "ps_n": 40, "models": []}
    for s in srcs:
        dep, cum, dcm, psl = [], [], [], []
        for rn in s["runs"]:
            c, acc = [], 0.0
            for k in range(n):
                acc += rn["cm"][k] or 0.0
                c.append(acc)
            dep.append([r(rn["depth"][k], 1) for k in sel3])
            cum.append([r(c[k], 1) for k in sel3])
            dcm.append([r(sum((rn["cm"][k] or 0.0) for k in idxs), 1) for idxs in day_idx.values()])
            psl.append([None if rn["ps"][k] is None else int(round(rn["ps"][k] * 100)) for k in sel3[:40]])
        mem_out["models"].append({"key": s["key"], "label": s["label"], "kind": s["kind"],
                                  "depth": dep, "cum": cum, "dcm": dcm, "ps": psl})
    _members["data"] = mem_out

    # 時間別の統合
    hourly = []
    pres_series = []
    raw_hourly = [None] * n     # 検証用に補正前の (p, lo, hi) を保持
    for i in range(n):
        items = [(s, s["m"]["ps"][i]) for s in srcs if s["m"]["ps"][i] is not None]
        if not items:
            hourly.append({"time": T[i], "p": None})
            pres_series.append(None)
            continue
        ws = [s["w"] * lead_factor(s["kind"], i) for s, _ in items]
        W = sum(ws) or 1.0
        pv = [v for _, v in items]
        p = sum(w * v for w, v in zip(ws, pv)) / W

        def wavg(field):
            num = den = 0.0
            for (s, _), w in zip(items, ws):
                v = s["m"][field][i]
                if v is not None:
                    num += w * v
                    den += w
            return num / den if den else None

        std = 0.0
        if len(pv) > 1:
            mu = sum(pv) / len(pv)
            std = math.sqrt(sum((x - mu) ** 2 for x in pv) / len(pv))
        pres = wavg("pres")
        pres_series.append(pres)
        dp6 = (pres - pres_series[i - 6]) if (i >= 6 and pres is not None and pres_series[i - 6] is not None) else None
        raw_hourly[i] = (p, min(pv), max(pv))
        hourly.append({
            "time": T[i], "p": r(calibrate(p, i, calib), 3),
            "lo": r(calibrate(min(pv), i, calib), 3), "hi": r(calibrate(max(pv), i, calib), 3),
            "agree": r(1.0 - min(1.0, std / 0.5), 2),
            "temp": r(wavg("temp"), 1), "tw": r(wavg("tw"), 1), "precip": r(wavg("precip"), 2),
            "cm": r(wavg("cm"), 2), "depth": r(wavg("depth"), 1),
            "pd1": r(wavg("pd1"), 3), "pd5": r(wavg("pd5"), 3),
            "pres": r(pres, 1), "dp6": r(dp6, 1),
            "wind": r(wavg("wind"), 1), "cloud": r(wavg("cloud"), 0), "frz": r(wavg("frz"), 0),
            "msnow": r(wavg("fsnow"), 2),
            "by": {s["key"]: r(s["m"]["ps"][i], 3) for s, _ in items},
        })

    # 日別の統合
    daily = []
    for d, idxs in day_idx.items():
        items = [(s, s["days"][d]) for s in srcs if d in s["days"]]
        if not items:
            continue
        ws = [s["w"] for s, _ in items]
        W = sum(ws) or 1.0

        def wd(field):
            return sum(w * x[field] for w, (_, x) in zip(ws, items)) / W

        exs = [x["ex"] for _, x in items]
        std = 0.0
        if len(exs) > 1:
            mu = sum(exs) / len(exs)
            std = math.sqrt(sum((e - mu) ** 2 for e in exs) / len(exs))
        temps = [hourly[i].get("temp") for i in idxs if hourly[i].get("p") is not None and hourly[i].get("temp") is not None]
        ps_ = [hourly[i]["p"] for i in idxs if hourly[i].get("p") is not None]
        daily.append({
            "date": d, "p": r(wd("ex"), 3), "pmax_hour": r(max(ps_), 3) if ps_ else None,
            "cm": r(wd("cm"), 1), "dmax": r(wd("dmax"), 1),
            "d1": r(wd("d1"), 3), "d5": r(wd("d5"), 3), "d10": r(wd("d10"), 3),
            "tmin": r(min(temps), 1) if temps else None, "tmax": r(max(temps), 1) if temps else None,
            "agree": r(1.0 - min(1.0, std / 0.5), 2),
            "by": {s["key"]: r(x["ex"], 3) for s, x in items},
        })

    if VARIANTS_ON:
        try:
            _variants["data"] = build_variants(srcs, n, T, day_idx, params, calib, hourly, daily)
        except Exception:  # noqa
            log.exception("variants failed")      # 計算パターンが失敗しても本体の予報は返す
    models = []
    for s in srcs:
        models.append({
            "key": s["key"], "label": s["label"], "kind": s["kind"], "members": len(s["members"]),
            "weight": r(s["w"], 2), "grid": s.get("grid"), "hours": sum(1 for v in s["m"]["ps"] if v is not None),
        })
    for k, msg in errors.items():
        models.append({"key": k, "label": k, "kind": "error", "error": msg})
    # 予報ソース別の時系列（画面の「予報ソース別」用。補正前の各ソース単体の予想）
    sources = []
    for s in srcs:
        m = s["m"]
        sources.append({
            "key": s["key"], "label": s["label"], "kind": s["kind"], "n": len(s["members"]),
            "ps": [r(x, 2) for x in m["ps"]], "pp": [r(x, 2) for x in m["pp"]],
            "temp": [r(x, 1) for x in m["temp"]], "precip": [r(x, 2) for x in m["precip"]],
            "cm": [r(x, 2) for x in m["cm"]], "depth": [r(x, 1) for x in m["depth"]],
        })

    now_h = [h for h in hourly[:24] if h.get("p") is not None]
    out = {
        "location": LOCATION, "generated_at": now_jst().strftime("%Y-%m-%d %H:%M"),
        "start": T[0], "params": params, "models": models,
        "calib": {k: {"a": r(v["a"], 3), "b": r(v["b"], 3), "n": v["n"]} for k, v in calib.items()},
        "hourly": hourly, "daily": daily, "sources": sources,
        "summary": {
            "max_p_24h": max((h["p"] for h in now_h), default=None),
            "snow_days": [d["date"] for d in daily if d["p"] is not None and d["p"] >= 0.3],
        },
    }

    issue = tstr(start)
    snap_rows, final_rows = [], []
    for s in srcs:
        m = s["m"]
        for i in range(min(SNAPSHOT_MAX_LEAD, n)):
            if m["ps"][i] is None:
                continue
            snap_rows.append((issue, T[i], s["key"], i, m["temp"][i], m["rh"][i], m["precip"][i],
                              m["t850"][i], m["tw"][i], m["ps"][i]))
    for i in range(min(SNAPSHOT_MAX_LEAD, n)):
        h = hourly[i]
        if raw_hourly[i] is not None:   # 補正前の値を保存（補正の再学習が自己参照にならないように）
            pr, lo_r, hi_r = raw_hourly[i]
            final_rows.append((issue, T[i], i, r(pr, 3), r(lo_r, 3), r(hi_r, 3), h["cm"]))
    return out, snap_rows, final_rows


def save_snapshot(snap_rows, final_rows):
    with _db_lock, db() as con:
        con.executemany("INSERT OR REPLACE INTO fc_snap VALUES (?,?,?,?,?,?,?,?,?,?)", snap_rows)
        con.executemany("INSERT OR REPLACE INTO final_snap VALUES (?,?,?,?,?,?,?)", final_rows)
        cutoff = tstr(hour_floor() - timedelta(days=KEEP_DAYS))
        con.execute("DELETE FROM fc_snap WHERE target < ?", (cutoff,))
        con.execute("DELETE FROM final_snap WHERE target < ?", (cutoff,))


def last_issue():
    try:
        with db() as con:
            row = con.execute("SELECT MAX(issue) AS m FROM final_snap").fetchone()
            return row["m"] if row else None
    except Exception:
        return None


def _stale_copy():
    """古い予報を返すとき、過ぎた時刻の時間別データは落として『いま』が先頭になるようにする。"""
    age = time.time() - _cache["time"]
    now_t = tstr(hour_floor())
    d = dict(_cache["data"], stale=True, age_min=int(age // 60))
    d["hourly"] = [h for h in d["hourly"] if h["time"] >= now_t]
    return d


def _refresh_async():
    """古いキャッシュを返しつつ、裏で1本だけ更新を走らせる。"""
    if _refreshing.is_set():
        return
    _refreshing.set()

    def run():
        try:
            get_forecast(force=True)
        except Exception as e:  # noqa
            log.warning("async refresh failed: %s", e)
        finally:
            _refreshing.clear()
    threading.Thread(target=run, daemon=True, name="snowcast-refresh").start()


def get_forecast(force=False, fresh=False):
    t0 = time.time()
    if not force and _cache["data"]:
        age = time.time() - _cache["time"]
        if age < CACHE_TTL:
            return _cache["data"]
        if age < STALE_MAX:             # 待たせず古いデータを返し、裏で更新
            _refresh_async()
            return _stale_copy()
    with _fc_lock:
        # 待っている間に別スレッドが更新済みなら、二重に取得しない
        if _cache["data"] and (_cache["time"] >= t0 or (not force and time.time() - _cache["time"] < CACHE_TTL)):
            return _cache["data"]
        try:
            out, snap_rows, final_rows = build_forecast(fresh=fresh)
        except Exception:
            if _cache["data"] and time.time() - _cache["time"] < STALE_MAX:
                log.warning("forecast refresh failed; serving stale cache")
                return _stale_copy()
            raise
        _cache.update({"time": time.time(), "data": out})
        try:
            kv_set("last_forecast", json.dumps({"saved": _cache["time"], "data": out}, ensure_ascii=False))
        except Exception as e:  # noqa
            log.warning("persist forecast failed: %s", e)
        li = last_issue()
        due = True
        if li:
            try:
                due = (hour_floor() - datetime.strptime(li, "%Y-%m-%dT%H:%M")) >= timedelta(hours=SNAPSHOT_INTERVAL_H)
            except Exception:
                due = True
        if due:
            try:
                save_snapshot(snap_rows, final_rows)
                log.info("snapshot saved: %d model rows", len(snap_rows))
            except Exception as e:  # noqa
                log.warning("snapshot failed: %s", e)
        return out


# ----------------------------------------------------------------------------
# アメダス実測
# ----------------------------------------------------------------------------
def _v(rec, key):
    x = rec.get(key)
    if isinstance(x, list) and x:
        return x[0]
    return None


def ingest_obs(hours=72):
    base = "https://www.jma.go.jp/bosai/amedas/data"
    latest = http_get(base + "/latest_time.txt").strip()
    end = datetime.fromisoformat(latest)
    begin = end - timedelta(hours=hours)
    b = begin.replace(minute=0, second=0, microsecond=0)
    b = b.replace(hour=b.hour - b.hour % 3)
    urls = []
    while b <= end:
        urls.append(f"{base}/point/{LOCATION['amedas']}/{b.strftime('%Y%m%d')}_{b.strftime('%H')}.json")
        b += timedelta(hours=3)

    def get(u):
        try:
            return json.loads(http_get(u, timeout=15, retries=1))
        except Exception:
            return {}

    rows = {}
    with ThreadPoolExecutor(max_workers=6) as ex:
        for js in ex.map(get, urls):
            for k, rec in js.items():
                if not k.endswith("0000") or len(k) != 14:
                    continue
                t = f"{k[0:4]}-{k[4:6]}-{k[6:8]}T{k[8:10]}:00"
                temp, rh = _v(rec, "temp"), _v(rec, "humidity")
                pr = _v(rec, "precipitation1h")
                depth, s1 = _v(rec, "snow"), _v(rec, "snow1h")
                pres = _v(rec, "pressure")
                wind, sun = _v(rec, "wind"), _v(rec, "sun1h")
                if s1 is not None:
                    flag, src = (1 if s1 > 0 else 0), "amedas_snow"
                elif pr is not None and temp is not None:
                    # 積雪観測が無い場合の代理指標（雨雪の独立判定: 降水あり かつ 気温<=0.5℃）
                    flag, src = (1 if (pr > 0 and temp <= 0.5) else 0), "proxy"
                else:
                    flag, src = None, None
                rows[t] = (t, temp, rh, pr, depth, s1, pres, flag, src, wind, sun)
    n = 0
    with _db_lock, db() as con:
        for t, temp, rh, pr, depth, s1, pres, flag, src, wind, sun in rows.values():
            old = con.execute("SELECT flag_src FROM obs WHERE time=?", (t,)).fetchone()
            if old and old["flag_src"] == "manual":
                con.execute("UPDATE obs SET temp=?, rh=?, precip=?, snow_depth=?, snow1h=?, pressure=?, wind=?, sun1h=? WHERE time=?",
                            (temp, rh, pr, depth, s1, pres, wind, sun, t))
            else:
                con.execute("INSERT OR REPLACE INTO obs(time,temp,rh,precip,snow_depth,snow1h,pressure,snow_flag,flag_src,wind,sun1h) "
                            "VALUES (?,?,?,?,?,?,?,?,?,?,?)", (t, temp, rh, pr, depth, s1, pres, flag, src, wind, sun))
            n += 1
    return n


# ----------------------------------------------------------------------------
# 検証・学習
# ----------------------------------------------------------------------------
def lead_bin(lead):
    if lead < 24:
        return "0-24h"
    if lead < 72:
        return "24-72h"
    return "72-168h"


def metrics(pairs):
    """pairs: [(p, obs_flag)]"""
    n = len(pairs)
    if n == 0:
        return None
    brier = sum((p - o) ** 2 for p, o in pairs) / n
    base = sum(o for _, o in pairs) / n
    clim = base * (1 - base)
    hit = sum(1 for p, o in pairs if p >= 0.5 and o == 1)
    fa = sum(1 for p, o in pairs if p >= 0.5 and o == 0)
    miss = sum(1 for p, o in pairs if p < 0.5 and o == 1)
    return {
        "n": n, "events": int(sum(o for _, o in pairs)), "brier": r(brier, 4),
        "bss": r(1 - brier / clim, 3) if clim > 0 else None,
        "pod": r(hit / (hit + miss), 3) if (hit + miss) else None,
        "far": r(fa / (hit + fa), 3) if (hit + fa) else None,
    }


def verification(days=30):
    since = tstr(hour_floor() - timedelta(days=days))
    out = {"days": days, "since": since, "by_model": {}, "final": {}, "reliability": []}
    with db() as con:
        rows = con.execute(
            "SELECT f.model, f.lead, f.p_snow AS p, o.snow_flag AS o FROM fc_snap f "
            "JOIN obs o ON o.time=f.target WHERE o.snow_flag IS NOT NULL AND f.target>=?", (since,)).fetchall()
        frows = con.execute(
            "SELECT f.lead, f.p AS p, o.snow_flag AS o FROM final_snap f "
            "JOIN obs o ON o.time=f.target WHERE o.snow_flag IS NOT NULL AND f.target>=?", (since,)).fetchall()
        src = con.execute("SELECT flag_src, COUNT(*) c FROM obs WHERE time>=? GROUP BY flag_src", (since,)).fetchall()
    out["obs_source"] = {(x["flag_src"] or "none"): x["c"] for x in src}
    groups = {}
    for x in rows:
        groups.setdefault(x["model"], {}).setdefault(lead_bin(x["lead"]), []).append((x["p"], x["o"]))
    for model, bins in groups.items():
        out["by_model"][model] = {b: metrics(v) for b, v in sorted(bins.items())}
    # final_snap.p は補正前の統合確率。現在の補正を当てた値（補正後）と並べて比較する
    # （補正は同じ期間で学習しているため補正後は学習期間内の成績＝やや楽観的）
    calib = get_calib()
    fb, fc = {}, {}
    for x in frows:
        b = lead_bin(x["lead"])
        fb.setdefault(b, []).append((x["p"], x["o"]))
        fc.setdefault(b, []).append((calibrate(x["p"], x["lead"], calib), x["o"]))
    out["final"] = {b: metrics(v) for b, v in sorted(fb.items())}
    out["final_cal"] = {b: metrics(v) for b, v in sorted(fc.items())} if calib else {}
    out["calib"] = {k: {"a": r(v["a"], 3), "b": r(v["b"], 3), "n": v["n"], "events": v["events"],
                        "updated": v["updated"]} for k, v in calib.items()}
    # 信頼度曲線（統合予報: 補正後 / 補正前）
    out["reliability_raw"] = []
    for key, getp in (("reliability", lambda x: calibrate(x["p"], x["lead"], calib)),
                      ("reliability_raw", lambda x: x["p"])):
        bins = [[] for _ in range(10)]
        for x in frows:
            bins[min(9, int(getp(x) * 10))].append(x["o"])
        for i, b in enumerate(bins):
            if b:
                out[key].append({"bin": f"{i*10}-{i*10+10}%", "n": len(b), "obs_rate": r(sum(b) / len(b), 3)})
    return out


def fit_platt(pairs, lam=5.0, iters=40):
    """p_cal = sigmoid(a*logit(p)+b) をログ損失＋(1,0)への弱い正則化でニュートン法により推定。"""
    xs = [logit(p) for p, _ in pairs]
    ys = [o for _, o in pairs]
    a, b = 1.0, 0.0
    for _ in range(iters):
        ga, gb = 2 * lam * (a - 1.0), 2 * lam * b
        haa, hbb, hab = 2 * lam, 2 * lam, 0.0
        for x, y in zip(xs, ys):
            q = sigmoid(a * x + b)
            e = q - y
            w = q * (1.0 - q)
            ga += e * x
            gb += e
            haa += w * x * x
            hbb += w
            hab += w * x
        det = haa * hbb - hab * hab
        if det <= 1e-12:
            break
        da = (hbb * ga - hab * gb) / det
        db_ = (haa * gb - hab * ga) / det
        a = min(3.0, max(0.2, a - da))      # a>0 で単調性を保証
        b = min(4.0, max(-4.0, b - db_))
        if abs(da) + abs(db_) < 1e-7:
            break
    return a, b


def fit_calibration():
    """統合確率（補正前）と実測の対応から、リード時間帯ごとの補正係数を学習して保存する。"""
    with db() as con:
        rows = con.execute(
            "SELECT f.lead, f.p AS p, o.snow_flag AS o FROM final_snap f "
            "JOIN obs o ON o.time=f.target WHERE o.snow_flag IS NOT NULL AND f.p IS NOT NULL").fetchall()
    groups = {}
    for x in rows:
        groups.setdefault(lead_bin(x["lead"]), []).append((x["p"], x["o"]))
    out = {}
    stamp = now_jst().strftime("%Y-%m-%d %H:%M")
    for b, pairs in sorted(groups.items()):
        ev = int(sum(o for _, o in pairs))
        if len(pairs) >= CAL_MIN_N and ev >= CAL_MIN_EVENTS:
            a, bb = fit_platt(pairs)
            with _db_lock, db() as con:
                con.execute("INSERT OR REPLACE INTO calib VALUES (?,?,?,?,?,?)", (b, a, bb, len(pairs), ev, stamp))
            out[b] = {"a": r(a, 3), "b": r(bb, 3), "n": len(pairs), "events": ev}
        else:
            out[b] = {"status": f"データ不足（{CAL_MIN_N}サンプル・雪{CAL_MIN_EVENTS}件以上で学習）",
                      "n": len(pairs), "events": ev}
    return out


def _retrain():
    """実測に基づき 湿球温度しきい値・遷移幅 を再推定し、モデル重み・確率補正を更新する。"""
    res = {"params": None, "weights": {}}
    with db() as con:
        rows = con.execute(
            "SELECT f.temp, f.precip, f.t850, f.tw, o.snow_flag AS o FROM fc_snap f "
            "JOIN obs o ON o.time=f.target WHERE o.snow_flag IS NOT NULL AND f.lead<=72 "
            "AND f.model NOT LIKE 'ens_%' AND f.tw IS NOT NULL AND f.precip IS NOT NULL").fetchall()
        events = sum(x["o"] for x in rows)
        if len(rows) >= 200 and events >= 15:
            # 降水0なら p=0 でパラメータに依存しない → 降水ありの行だけ探索し、残りは定数として加算
            se0 = sum(x["o"] for x in rows if not x["precip"] > 0)
            wet = [(p_precip_soft(x["precip"]), x["tw"], x["temp"], x["t850"], x["o"])
                   for x in rows if x["precip"] > 0]
            best = None
            for thr10 in range(-10, 26):
                thr = thr10 / 10.0
                for scale in (0.4, 0.6, 0.9):
                    se = se0
                    for pp, tw_, t2_, t850_, o_ in wet:
                        se += (pp * p_snow_given_precip(tw_, t2_, t850_, thr, scale) - o_) ** 2
                    if best is None or se < best[0]:
                        best = (se, thr, scale)
            res["params"] = {"thr": best[1], "scale": best[2], "brier": r(best[0] / len(rows), 4), "n": len(rows), "events": events}
            with _db_lock, db() as c2:
                c2.execute("INSERT OR REPLACE INTO params VALUES ('thr', ?)", (best[1],))
                c2.execute("INSERT OR REPLACE INTO params VALUES ('scale', ?)", (best[2],))
        else:
            res["params"] = {"status": "データ不足（雪イベント15件・200サンプル以上で再学習）", "n": len(rows), "events": int(events)}
        mrows = con.execute(
            "SELECT f.model, f.p_snow AS p, o.snow_flag AS o FROM fc_snap f JOIN obs o ON o.time=f.target "
            "WHERE o.snow_flag IS NOT NULL AND f.lead<=72").fetchall()
    per = {}
    for x in mrows:
        per.setdefault(x["model"], []).append((x["p"] - x["o"]) ** 2)
    scores = {m: sum(v) / len(v) for m, v in per.items() if len(v) >= 50}
    if len(scores) >= 2:
        ref = sum(scores.values()) / len(scores)
        with _db_lock, db() as c2:
            for m, b in scores.items():
                w = max(0.3, min(2.0, (ref + 1e-4) / (b + 1e-4)))
                c2.execute("INSERT OR REPLACE INTO weights VALUES (?,?,?,?,?)",
                           (m, w, len(per[m]), b, now_jst().strftime("%Y-%m-%d %H:%M")))
                res["weights"][m] = r(w, 2)
    res["calib"] = fit_calibration()
    _refresh_async()    # 新しいパラメータで予報を作り直す（古い予報は作り直し完了まで返し続ける）
    return res


def retrain():
    if not _train_lock.acquire(blocking=False):
        return {"status": "busy"}
    try:
        return _retrain()
    finally:
        _train_lock.release()


# ----------------------------------------------------------------------------
# バックグラウンド処理
# ----------------------------------------------------------------------------
def bg_loop():
    last_train_day = None
    while True:
        try:
            get_forecast(force=True)
        except Exception as e:  # noqa
            log.warning("forecast refresh failed: %s", e)
        try:
            ingest_obs()
        except Exception as e:  # noqa
            log.warning("ingest_obs failed: %s", e)
        try:
            today = now_jst().strftime("%Y-%m-%d")
            if last_train_day != today and now_jst().hour >= 4:
                retrain()
                last_train_day = today
        except Exception as e:  # noqa
            log.warning("retrain failed: %s", e)
        db_backup()     # 6時間ごと（SNOWCAST_BACKUP_H）。未設定なら何もしない
        time.sleep(1800)


# ----------------------------------------------------------------------------
# API
# ----------------------------------------------------------------------------
def qint(name, default, lo, hi):
    try:
        v = int(request.args.get(name, default))
    except (TypeError, ValueError):
        v = default
    return max(lo, min(hi, v))


def authorized():
    if not ADMIN_TOKEN:
        return True
    tok = request.headers.get("X-Admin-Token") or request.args.get("token", "")
    return hmac.compare_digest(tok.encode("utf-8"), ADMIN_TOKEN.encode("utf-8"))


@app.route("/health")
def health():
    age = int((time.time() - _cache["time"]) // 60) if _cache["data"] else None
    return jsonify({"ok": True, "time": now_jst().isoformat(), "forecast_age_min": age})


@app.route("/api/forecast")
def api_forecast():
    try:
        want = request.args.get("refresh") == "1"
        fresh = want and time.time() - _last_fresh[0] > FRESH_MIN_INTERVAL    # 連打でAPI上限を消費しない
        if fresh:
            _last_fresh[0] = time.time()
        return jsonify(get_forecast(force=want, fresh=fresh))
    except Exception as e:  # noqa
        log.exception("forecast failed")
        return jsonify({"error": str(e)}), 502


def forecast_trend(max_days=5, n_issues=40):
    """「予報は時間とともにどう変わってきたか」。対象日ごとに、過去の各発表時点での最大降雪確率と降雪量を返す。
    その日の大部分(18時間以上)が予報対象になっている発表だけを使う。"""
    base = now_jst().replace(hour=0, minute=0, second=0, microsecond=0)
    dates = [(base + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(max_days)]
    since = tstr(hour_floor() - timedelta(hours=SNAPSHOT_INTERVAL_H * n_issues))
    q = ",".join("?" * len(dates))
    with db() as con:
        rows = con.execute(
            "SELECT issue, substr(target,1,10) d, MAX(p) pmax, SUM(cm) cm, COUNT(*) n FROM final_snap "
            "WHERE issue>=? AND substr(target,1,10) IN (%s) GROUP BY issue, d HAVING n>=18 ORDER BY issue" % q,
            [since] + dates).fetchall()
    days = {d: [] for d in dates}
    for row in rows:
        days[row["d"]].append({"issue": row["issue"], "p": None if row["pmax"] is None else round(row["pmax"], 3),
                               "cm": None if row["cm"] is None else round(row["cm"], 1)})
    return {"issues": sorted({row["issue"] for row in rows}), "days": days}


@app.route("/api/trend")
def api_trend():
    return jsonify(forecast_trend())


@app.route("/api/observations")
def api_observations():
    hours = qint("hours", 48, 1, 720)
    since = tstr(hour_floor() - timedelta(hours=hours))
    with db() as con:
        n = con.execute("SELECT COUNT(*) c FROM obs").fetchone()["c"]
    if n == 0:
        try:
            ingest_obs()
        except Exception as e:  # noqa
            return jsonify({"error": str(e), "rows": []}), 502
    with db() as con:
        rows = [dict(x) for x in con.execute("SELECT * FROM obs WHERE time>=? ORDER BY time", (since,))]
    return jsonify({"rows": rows})


@app.route("/api/observe", methods=["POST"])
def api_observe():
    """目視などの雪の有無を手動登録。{"time":"2026-12-01T09:00","snow":true}"""
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    js = request.get_json(force=True, silent=True) or {}
    t = str(js.get("time", ""))[:13] + ":00"
    try:
        datetime.strptime(t, "%Y-%m-%dT%H:%M")
    except Exception:
        return jsonify({"error": "time は YYYY-MM-DDTHH:00 形式で指定してください"}), 400
    flag = 1 if js.get("snow") else 0
    with _db_lock, db() as con:
        if con.execute("SELECT 1 FROM obs WHERE time=?", (t,)).fetchone():
            con.execute("UPDATE obs SET snow_flag=?, flag_src='manual' WHERE time=?", (flag, t))
        else:
            con.execute("INSERT INTO obs(time, snow_flag, flag_src) VALUES (?,?,'manual')", (t, flag))
    return jsonify({"ok": True, "time": t, "snow": flag})


@app.route("/api/verification")
def api_verification():
    return jsonify(verification(qint("days", 30, 1, 365)))


@app.route("/api/retrain", methods=["GET", "POST"])
def api_retrain():
    if not authorized():
        return jsonify({"error": "unauthorized"}), 401
    return jsonify(retrain())


@app.route("/api/members")
def api_members():
    if not _members["data"]:
        _refresh_async()      # 再起動直後など。裏で予報を作り直す
        return jsonify({"error": "メンバー別の結果を計算中です。しばらくしてから開き直してください。"})
    return jsonify(_members["data"])


@app.route("/api/variants")
def api_variants():
    if not _variants["data"]:
        _refresh_async()
        return jsonify({"error": "計算パターンを計算中です。しばらくしてから開き直してください。"})
    return jsonify(_variants["data"])


@app.route("/api/live")
def api_live():
    return jsonify(get_live(force=request.args.get("refresh") == "1"))


RAW_DET_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "pressure_msl", "temperature_850hPa",
                "wind_speed_10m", "cloud_cover", "snowfall", "freezing_level_height"]
RAW_ENS_VARS = ["temperature_2m", "relative_humidity_2m", "precipitation", "pressure_msl", "temperature_850hPa"]


def _rl(arr, nd):
    return [None if x is None else round(x, nd) for x in arr]


def build_raw(live=None, obs_hours=72):
    """各データ源の『加工前』のデータをそのまま並べる（データ確認ページ用）。雪判別・統合の結果は含めない。"""
    fc = _cache["data"] or {}
    errs = {m["key"]: m.get("error") for m in fc.get("models", []) if m.get("kind") == "error"}
    info = {m["key"]: m for m in fc.get("models", []) if m.get("kind") != "error"}

    def head(kind, key, label):
        with _src_lock:
            hit = _src_cache.get((kind, key))
        ek = ("ens_" if kind == "ens" else "") + key
        o = {"key": ek, "label": label, "kind": kind, "ok": bool(hit), "weight": (info.get(ek) or {}).get("weight")}
        if hit:
            o["fetched"] = datetime.fromtimestamp(hit[0], JST).strftime("%Y-%m-%d %H:%M")
        else:
            o["error"] = errs.get(ek) or "このプロセスではまだ取得していません"
        return o, (hit[1] if hit else None)

    det, ens = [], []
    for key, label in DET_MODELS:
        o, d = head("det", key, label)
        if d:
            o["time"] = d["time"]
            o["grid"] = d.get("grid")
            o["vars"] = {v: _rl(d[v], 2) for v in RAW_DET_VARS if d.get(v) and any(x is not None for x in d[v])}
        det.append(o)
    for key, label in ENS_MODELS:
        o, d = head("ens", key, label)
        if d:
            o["time"] = d["time"]
            o["grid"] = d.get("grid")
            o["n"] = len(d["members"])
            o["vars"] = {}
            for v in RAW_ENS_VARS:
                ms = [m.get(v) for m in d["members"]]
                if ms and all(x is not None for x in ms) and any(x is not None for m in ms for x in m):
                    o["vars"][v] = [_rl(m, 2 if v == "precipitation" else 1) for m in ms]
        ens.append(o)
    since = tstr(hour_floor() - timedelta(hours=obs_hours))
    try:
        with db() as con:
            obs = [dict(x) for x in con.execute("SELECT * FROM obs WHERE time>=? ORDER BY time", (since,))]
    except Exception:  # noqa
        obs = []
    return {"generated_at": now_jst().strftime("%Y-%m-%d %H:%M"), "location": LOCATION,
            "det": det, "ens": ens, "obs": obs, "live": live or {}}


@app.route("/api/raw")
def api_raw():
    if not _src_cache:      # 再起動直後など、まだ取得していないときは一度取りに行く
        try:
            get_forecast(force=True)
        except Exception as e:  # noqa
            return jsonify({"error": str(e)}), 502
    raw = build_raw(live=get_live())
    if not raw["obs"]:      # 実測がまだ空なら一度取り込む（/api/observations と同じ扱い）
        try:
            ingest_obs()
            raw = build_raw(live=get_live())
        except Exception as e:  # noqa
            log.warning("raw: ingest_obs failed: %s", e)
    return jsonify(raw)


@app.route("/api/params")
def api_params():
    return jsonify({"params": get_params(), "weights": get_weights(), "calib": get_calib()})


# ----------------------------------------------------------------------------
# 画面
# ----------------------------------------------------------------------------
INDEX_HTML = r"""<!doctype html>
<html lang="ja">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="theme-color" content="#0b1424">
<title>SNOW CAST - 甲府の降雪確率</title>
<link rel="preconnect" href="https://cdn.jsdelivr.net" crossorigin>
<style>
:root{--bg:#0b1424;--bg2:#101d33;--ln:#1f3350;--tx:#f2f7ff;--sub:#8ea3c0;--ice:#9fd3ff;--warm:#ffc27a;--ok:#7be0a1;
--r:16px}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}
html{scroll-padding-top:120px}
body{margin:0;background:var(--bg);color:var(--tx);font:15px/1.6 -apple-system,BlinkMacSystemFont,"Hiragino Sans","Noto Sans JP",sans-serif;
padding:env(safe-area-inset-top) 0 env(safe-area-inset-bottom)}
.wrap{max-width:960px;margin:auto;padding:0 14px}
.top{display:flex;justify-content:space-between;align-items:center;padding:14px 0 6px}
.brand{font-weight:800;font-size:17px;letter-spacing:.14em}
.brand small{display:block;font-weight:400;font-size:12px;letter-spacing:0;color:var(--sub)}
.iconbtn{border:1px solid var(--ln);background:var(--bg2);color:var(--tx);border-radius:999px;padding:8px 14px;font-size:13px;cursor:pointer}
.iconbtn:disabled{opacity:.5;cursor:wait}
.iconbtn:focus-visible,.tab:focus-visible,.chip:focus-visible{outline:2px solid var(--ice);outline-offset:2px}

/* ヒーロー: 結論の一文 + 24時間の帯 */
.hero{padding:18px 0 6px}
.hero h1{margin:0;font-size:clamp(24px,6.4vw,38px);line-height:1.25;font-weight:800}
.hero p{margin:8px 0 0;color:var(--sub);font-size:14px}
.strip{display:grid;grid-template-columns:repeat(24,1fr);gap:2px;margin-top:18px;height:64px;align-items:end}
.cell{border-radius:4px 4px 2px 2px;min-height:6px;background:var(--ice);cursor:pointer;border:0;padding:0;transition:opacity .15s}
.cell.sel{outline:2px solid var(--tx);outline-offset:1px}
.ticks{display:grid;grid-template-columns:repeat(24,1fr);gap:2px;font-size:11px;color:var(--sub);margin-top:4px}
.ticks span{white-space:nowrap;overflow:visible}
#pick{min-height:24px;margin-top:8px;font-size:13px;color:var(--tx)}
#pick b{color:var(--ice)}

.notice{margin:10px 0 0;padding:8px 12px;border-radius:10px;background:#3a2a12;color:var(--warm);font-size:13px}
.notice:empty{display:none}

/* タブ */
.tabs{position:sticky;top:0;z-index:5;margin:14px -14px 0;padding:8px 14px;background:rgba(11,20,36,.92);backdrop-filter:blur(8px);
display:flex;gap:6px;overflow-x:auto;border-bottom:1px solid var(--ln)}
.tab{flex:1;min-width:76px;border:0;background:transparent;color:var(--sub);font-size:14px;font-weight:600;padding:9px 10px;border-radius:10px;cursor:pointer}
.tab[aria-selected=true]{background:var(--ice);color:#06223a}
.mapctl{background:var(--bg2);border:1px solid var(--ln);border-radius:12px;padding:8px 12px}
.mapctl summary{cursor:pointer;font-weight:600;font-size:14px}
.mapgrp{font-size:12px;color:var(--sub);margin:10px 0 4px}
.mapopts{display:flex;flex-wrap:wrap;gap:6px 14px}
.mapopts label{display:inline-flex;align-items:center;gap:5px;font-size:13.5px;cursor:pointer;min-height:28px}
.mapopts input{width:16px;height:16px;accent-color:var(--ice)}
.mapopts .sub{margin-left:4px;color:var(--sub)}
.leaflet-tooltip.mt{background:#0b1424;color:#f2f7ff;border:1px solid #1f3350;font-size:11px;padding:1px 4px;box-shadow:none}
.leaflet-tooltip.mt:before{display:none}
.subtabs{margin:10px 0 0;display:flex;gap:6px;overflow-x:auto}
.subtabs[hidden]{display:none}
.subtab{border:1px solid var(--ln);background:var(--bg2);color:var(--sub);border-radius:999px;padding:6px 14px;font-size:13px;font-weight:600;cursor:pointer;white-space:nowrap}
.subtab[aria-selected=true]{background:var(--ice);color:#06223a;border-color:var(--ice)}
.subtab:focus-visible{outline:2px solid var(--ice);outline-offset:2px}
section{display:none;padding:14px 0 40px}
section.on{display:block}
h2{font-size:16px;margin:22px 0 10px}
h2:first-child{margin-top:0}
.note{font-size:12.5px;color:var(--sub);margin:8px 0}
.seg{display:inline-flex;background:var(--bg2);border:1px solid var(--ln);border-radius:999px;padding:3px;margin-bottom:10px}
.chip{border:0;background:transparent;color:var(--sub);padding:5px 14px;border-radius:999px;font-size:13px;cursor:pointer}
.chip.on{background:var(--tx);color:#0b1424;font-weight:700}
.canvas{position:relative;height:280px}

/* 日別 */
.days{display:flex;gap:8px;overflow-x:auto;scroll-snap-type:x proximity;padding-bottom:8px;margin:0 -14px;padding:0 14px 8px}
.day{flex:0 0 108px;scroll-snap-align:start;background:var(--bg2);border-radius:14px;padding:10px;border:1px solid var(--ln)}
.day.today{border-color:var(--ice)}
.day .d{font-size:12px;color:var(--sub)}
.day .i{font-size:22px;height:30px;line-height:30px}
.day .p{font-size:24px;font-weight:800;line-height:1.1}
.bar{height:4px;border-radius:2px;background:var(--ln);margin:6px 0}
.bar i{display:block;height:100%;border-radius:2px;background:var(--ice)}
.day .s{font-size:12px;color:var(--sub)}
.day .z{font-size:12px;color:var(--tx);margin-top:2px}

table{border-collapse:collapse;width:100%;font-size:13px}
th,td{padding:7px 6px;text-align:center;border-bottom:1px solid var(--ln)}
th{color:var(--sub);font-weight:600}
th:first-child,td:first-child{text-align:left;position:sticky;left:0;background:var(--bg);white-space:nowrap}
.scroll{overflow-x:auto;margin:0 -14px;padding:0 14px}
.tag{display:inline-block;font-size:11px;padding:0 6px;border-radius:6px;background:var(--bg2);color:var(--sub);margin-left:4px}
.err{color:var(--warm)}
.skel{height:30px;border-radius:8px;background:linear-gradient(90deg,var(--bg2),#17284a,var(--bg2));background-size:200% 100%;animation:sk 1.4s linear infinite}
@keyframes sk{to{background-position:-200% 0}}
@media (prefers-reduced-motion:reduce){.skel{animation:none}.cell{transition:none}}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap}
.sortable{cursor:pointer;user-select:none}
.foot{font-size:12px;color:var(--sub);padding:0 0 30px}
.foot a{color:var(--ice)}
.hero{position:relative;overflow:hidden;margin-top:10px;padding:18px 16px 14px;border-radius:18px;background:linear-gradient(160deg,#16305a,#0b1424 72%);border:1px solid var(--ln)}
.hero>*:not(canvas){position:relative}
#snowfx{position:absolute;inset:0;width:100%;height:100%;pointer-events:none}
.big{font-size:36px;font-weight:800;color:var(--ice);margin-right:8px;vertical-align:-3px}
.nowcard{background:linear-gradient(160deg,#16305a,#101d33);border:1px solid var(--ln);border-radius:18px;padding:18px}
.nowmain{display:flex;align-items:center;gap:14px}
.nowico{font-size:54px;line-height:1}
.nowhead{font-size:24px;font-weight:800;line-height:1.25}
.nowsub{color:var(--sub);font-size:13.5px;margin-top:3px}
.kv{display:grid;grid-template-columns:repeat(2,1fr);gap:10px;margin-top:16px}
.kv div{background:rgba(255,255,255,.06);border-radius:12px;padding:10px 12px}
.kv small{display:block;color:var(--sub);font-size:12px}
.kv b{font-size:22px}
.wtag{display:inline-block;margin:0 6px 8px 0;padding:4px 12px;border-radius:999px;background:#ffc27a;color:#3a2200;font-weight:700;font-size:13px}
.wtag.n{background:var(--bg2);color:var(--sub);font-weight:600}
.days{display:block;margin:0;padding:0;overflow:visible}
.drow{display:grid;grid-template-columns:64px 34px 1fr 58px;gap:10px;align-items:center;padding:12px 4px;border-bottom:1px solid var(--ln)}
.drow.today{background:rgba(159,211,255,.07);border-radius:12px;border-bottom-color:transparent}
.drow .dd{font-weight:700;font-size:15px}
.drow .dd small{display:block;color:var(--sub);font-weight:400;font-size:12px}
.drow .ic{font-size:24px;text-align:center}
.drow .w{font-size:14px;font-weight:600}
.drow .sub{color:var(--sub);font-size:12px;margin-top:2px}
.drow .pp{font-size:22px;font-weight:800;text-align:right}
.drow .bar{margin:5px 0 0}
h3{font-size:14px;margin:20px 0 8px;color:var(--sub);font-weight:600}
select.sel{background:#0b1424;color:#fff;border:1px solid var(--ln);border-radius:10px;padding:10px 12px;font-size:15px;width:100%}
td small{display:block;font-size:11px;color:var(--tx);opacity:.8}
tr.srow{cursor:pointer}
.ph{display:inline-block;min-width:3.2em;text-align:center;padding:2px 10px;border-radius:999px;font-weight:700;font-size:13px;color:#06223a;margin-right:8px}
.sg{padding:9px 0;border-bottom:1px solid var(--ln);font-size:14px}
.sg small{display:block;color:var(--sub);font-size:12px;margin:3px 0 0 0}
.cal{display:grid;grid-template-columns:62px repeat(24,1fr);gap:2px;align-items:center}
.cal .lb{font-size:11.5px;color:var(--sub);white-space:nowrap}
.cal .hd{font-size:10px;color:var(--sub);text-align:left;white-space:nowrap}
.cal button{height:18px;border:0;border-radius:3px;padding:0;cursor:pointer}
.cal button.sel{outline:2px solid #fff;outline-offset:1px}
.cal .em{height:18px}
.leg{display:flex;gap:12px;flex-wrap:wrap;margin:10px 0;font-size:12.5px;color:var(--sub)}
.leg i{display:inline-block;width:12px;height:12px;border-radius:3px;margin-right:5px;vertical-align:-1px}
.fmf{width:100%;height:520px;border:0;border-radius:12px;background:var(--bg2)}
</style>
</head>
<body>
<div class="wrap">
<div class="top"><div class="brand">SNOW CAST<small>甲府市の降雪確率</small></div>
<div style="display:flex;gap:8px"><button class="iconbtn" id="btnRefresh">更新</button></div></div>

<div class="hero">
<canvas id="snowfx"></canvas>
<h1 id="headline"><span class="skel" style="display:block;width:70%">&nbsp;</span></h1>
<p id="subline"></p>
<div class="strip" id="strip" role="list" aria-label="今後24時間の降雪確率"></div>
<div class="ticks" id="ticks"></div>
<div id="pick"></div>
<div class="notice" id="notice"></div>
<div class="note" id="gen">読み込み中…</div>
</div>

<nav class="tabs" role="tablist">
<button class="tab" role="tab" data-tab="now" aria-selected="true">いま</button>
<button class="tab" role="tab" data-tab="fcast" aria-selected="false">予報</button>
<button class="tab" role="tab" data-tab="more" aria-selected="false">詳細</button>
</nav>
<div class="subtabs" id="subtabs" role="tablist" hidden></div>

<section id="s-fc" class="on">
<h2>これから11日間の雪予報</h2><div class="days" id="days"></div>
</section>

<section id="s-hour">
<h2>1時間ごとの降雪確率</h2>
<div class="seg" role="group"><button class="chip on" data-r="48">48時間</button><button class="chip" data-r="120">5日</button><button class="chip" data-r="264">11日</button></div>
<div class="canvas"><canvas id="cHour"></canvas></div>
<div class="note">棒: 降雪確率 / 薄い帯: モデル間の最小〜最大 / 線: 気温・湿球温度 / 白線と▲: 過去24時間の実況（気温・雪の判定）。凡例の「気圧」をタップで表示。</div>
<h2>積雪（時間別）</h2>
<div class="canvas"><canvas id="cHourSnow"></canvas></div>
<div class="note">面: 積雪1cm以上の確率 / 点線: 5cm以上の確率 / 緑線: 予想積雪深 / 棒: 時間降雪量 / 白線: 過去の実況の積雪深。確率は各モデル・メンバーの積雪深がしきい値を超える割合を重み付けして統合した値です。</div>
</section>

<section id="s-src">
<h2>予報ソース別の予想</h2>
<div class="note">気象庁・ECMWF・NOAAなど、予報モデルごとの「単体の予想」です。行をタップすると、その予報元の詳細が下に出ます。</div>
<div class="scroll"><table id="tSrc"></table></div>
<h2 id="srcDetail">くわしく見る</h2>
<select id="srcSel" class="sel"></select>
<div id="srcSum" class="kv"></div>
<h3>雪・雨の時間帯</h3>
<div id="srcSeg"></div>
<h3>日×時間の色分け（タップで詳細）</h3>
<div id="srcCal" class="cal"></div>
<div class="leg"><span><i style="background:#eaf6ff"></i>雪</span><span><i style="background:#c9a6ff"></i>みぞれ</span><span><i style="background:#4f8cff"></i>雨</span><span><i style="background:#1b2c47"></i>降水なし</span></div>
<div id="srcPick" class="note" style="min-height:22px"></div>
<h3>グラフ</h3>
<div class="seg" role="group"><button class="chip on" data-sr="48">48時間</button><button class="chip" data-sr="120">5日</button><button class="chip" data-sr="264">11日</button></div>
<div class="canvas" style="height:230px"><canvas id="cSrcA"></canvas></div>
<div class="note">棒: 降雪確率（色は雪／みぞれ／雨） ／ 線: 気温（右軸）</div>
<div class="canvas" style="height:230px"><canvas id="cSrcB"></canvas></div>
<div class="note">棒: 降水量（mm） ／ 線: 予想積雪深（cm・右軸）。各ソース単体の値で、統合結果とは補正の分だけ異なります。</div>
</section>

<section id="s-fmap">
<h2>予報マップ（気温・降水域など）</h2>
<div class="seg" role="group" id="fmOv"><button class="chip on" data-fo="temp">気温</button><button class="chip" data-fo="rain">雨・雪</button><button class="chip" data-fo="snowAccu">積雪の予想</button><button class="chip" data-fo="clouds">雲</button><button class="chip" data-fo="wind">風</button></div><br>
<div class="seg" role="group" id="fmPr"><button class="chip on" data-fp="ecmwf">ECMWF</button><button class="chip" data-fp="gfs">GFS</button><button class="chip" data-fp="icon">ICON</button></div>
<iframe id="fmFrame" class="fmf" title="予報マップ" loading="lazy"></iframe>
<div class="note">Windy.com の地図を埋め込んでいます（予報モデルを切り替えて比べられます）。時刻は地図下の再生バーで動かせます。<a href="https://www.windy.com/35.664/138.568?35.664,138.568,8" target="_blank" rel="noopener" style="color:var(--ice)">Windyで大きく開く</a></div>
</section>

<section id="s-snow">
<h2>予想降雪量と積雪</h2>
<div class="canvas"><canvas id="cSnow"></canvas></div>
<h2>積雪が出る確率</h2>
<div class="scroll"><table id="tSnow"></table></div>
<div class="note">降雪量は雪水比×降水量、積雪は融雪を考慮した簡易推定です。確率は各モデル・アンサンブルメンバーの比率を重み付けして統合しています。</div>
</section>

<section id="s-model">
<h2>日ごとの降雪確率（モデル別）</h2>
<div class="scroll"><table id="tModel"></table></div>
<h2>直近72時間のモデル別</h2>
<div class="canvas"><canvas id="cModel"></canvas></div>
<div class="note">モデルの色が揃っているほど予報の信頼度が高く、ばらけているほど不確実です。</div>
</section>

<section id="s-var">
<h2>計算パターン別の降雪確率</h2>
<div class="note">雪判別の方法とデータソースの組み合わせを変えて、同じ予報データから別々に計算した結果です（1本が1パターン）。ばらつきは「計算方法やデータの選び方による不確実さ」を表します。</div>
<div class="row" style="gap:8px;flex-wrap:wrap"><select id="varM" style="background:#0b1424;color:#fff;border:1px solid var(--ln);border-radius:8px;padding:7px"></select>
<select id="varS" style="background:#0b1424;color:#fff;border:1px solid var(--ln);border-radius:8px;padding:7px"></select></div>
<div class="seg" role="group" style="margin-top:8px"><button class="chip" data-vr="48">48時間</button><button class="chip on" data-vr="120">5日</button><button class="chip" data-vr="264">11日</button>
<button class="chip on" data-vc="m">色: 計算方法</button><button class="chip" data-vc="s">色: データ</button></div>
<div class="canvas"><canvas id="cVar"></canvas></div>
<div class="note">細い線: 各パターン ／ 白い太線: 全パターンの平均 ／ 橙の点線: 現行の統合結果</div>
<h2>日ごとのばらつき</h2><div class="scroll"><table id="tVarSum"></table></div>
<h2>パターン × 日別の降雪確率</h2><div class="scroll"><canvas id="varHeat"></canvas></div>
<div id="varDesc"></div>
<div class="note" id="varNote">読み込み中…</div>
</section>

<section id="s-mem">
<h2>メンバー別の計算結果</h2>
<div class="row"><select id="memModel" style="background:#0b1424;color:#fff;border:1px solid var(--ln);border-radius:8px;padding:7px"></select></div>
<div class="seg" role="group" style="margin-top:8px"><button class="chip on" data-mm="depth">積雪深</button><button class="chip" data-mm="cum">累積降雪</button><button class="chip" data-mm="ps">降雪確率(時間別)</button><button class="chip" data-mm="dcm">日別降雪量</button></div>
<div id="cMemWrap" class="canvas"><canvas id="cMem"></canvas></div>
<div id="memHeatWrap" style="display:none;margin-top:10px"><canvas id="memHeat"></canvas><div class="scroll"><table id="memRatio"></table></div></div>
<div class="note" id="memNote">読み込み中…</div>
</section>

<section id="s-off">
<h2>気象庁 公式予報</h2><div id="liveOff"></div><div class="scroll"><table id="tWeek"></table></div>
<div class="note">公式予報・警報・周辺観測は参考表示で、SNOW CAST の降雪確率の計算には使っていません。</div>
</section>

<section id="s-nbr">
<h2>周辺アメダス（最新10分値）</h2><div class="note">直前の様子を、甲府の周辺の観測点から確認できます。</div>
<div id="liveNote" class="note"></div><div class="scroll"><table id="tNear"></table></div>
</section>

<section id="s-rad">
<h2>雨雲レーダー（気象庁・5分更新）</h2>

<div class="row"><button class="iconbtn" id="radPlay">再生</button><span class="note" id="radTime">読み込み中…</span></div>
<div id="radMap" style="height:340px;border-radius:12px;overflow:hidden;margin-top:8px"></div>
<div class="note">出典: 気象庁 高解像度降水ナウキャスト（実況＋1時間先まで）／国土地理院タイル。色は降水の強さ（薄い青→赤で強い）。ブラウザが直接取得し、表示中は5分ごとに更新します。</div>
</section>

<section id="s-up">
<h2>上空の気温（850hPa・約1500m）</h2>
<div id="upBox" class="note">読み込み中…</div>
</section>

<section id="s-kofu">
<div id="kofuBox">読み込み中…</div>
</section>

<section id="s-phase">
<h2>いま降るなら、何で降る？（甲府）</h2><div id="livePhase" class="note">読み込み中…</div>
</section>

<section id="s-obs">
<h2>直近のアメダス実測（甲府）</h2>
<div class="scroll"><table id="tObs"></table></div>
</section>

<section id="s-warn">
<h2>警報・注意報（甲府市）</h2><div id="liveWarn" class="note">読み込み中…</div>
</section>

<section id="s-ver">
<h2>予報は当たっているか</h2>
<div id="ver" class="note">集計中…</div>
<div class="scroll"><table id="tVer"></table></div>
<h2>確率ごとの実際の雪の割合</h2>
<div class="note">予報確率に近いほど良好です。</div>
<div class="scroll"><table id="tRel"></table></div>
<div class="row" style="margin-top:12px"><button class="iconbtn" id="btnTrain">実測から再学習</button><span class="note" id="trainRes"></span></div>
</section>

<section id="s-map">
<h2>マップ</h2>
<details class="mapctl" id="mapCtl" open><summary>表示する情報</summary>
<div class="mapgrp">背景</div>
<div class="mapopts" id="mapBase"></div>
<div class="mapgrp">重ねる情報（チェックで表示）</div>
<div class="mapopts" id="mapOv"></div>
</details>
<div id="mapMain" style="height:460px;border-radius:12px;overflow:hidden;margin-top:8px"></div>
<div class="row" id="mapRadRow" style="margin-top:8px" hidden><button class="iconbtn" id="mapRadPlay">再生</button><span class="note" id="mapRadTime"></span></div>
<div class="note" id="mapNote"></div>
</section>

<section id="s-trend">
<h2>予報の推移（いつから、どう変わってきたか）</h2>
<div class="seg" role="group"><button class="chip on" data-tm="p">最大降雪確率</button><button class="chip" data-tm="cm">日降雪量</button></div>
<div class="canvas"><canvas id="cTrend"></canvas></div>
<div class="note" id="trendNote">横軸は予報を出した時刻、線は対象の日です。右に向かって線が安定していれば予報が固まっています。大きく上下するときは不確実です。</div>
</section>

<section id="s-data">
<h2>時間別データ</h2>
<div class="row" style="margin-bottom:8px">
<div class="seg" role="group"><button class="chip on" data-dr="48">48時間</button><button class="chip" data-dr="120">5日</button><button class="chip" data-dr="999">全て</button></div>
<label class="note" style="margin:0"><input type="checkbox" id="onlySnow"> 雪の可能性10%以上だけ</label>
<button class="iconbtn" id="csvH">CSV（時間別）</button><button class="iconbtn" id="csvD">CSV（日別）</button>
</div>
<div class="note" id="dCount"></div>
<div class="scroll"><table id="tData"></table></div>
<div class="note">見出しをタップすると並べ替えできます。CSVにはモデル別の確率も入っています。</div>
</section>

<div class="foot">予報データ: Open-Meteo（気象庁MSM/GSM・ECMWF・NOAA・DWD・GEPS等）、実測: 気象庁アメダス。実験的な独自モデルです。防災判断は気象庁の情報を優先してください。<br><a href="/inspect">データ確認ページ</a></div>
</div>

<script>
const $=s=>document.querySelector(s);
const WD='日月火水木金土', charts={}, GRID='rgba(255,255,255,.07)', TICK='#8ea3c0';
const COLORS=['#9fd3ff','#ffc27a','#7be0a1','#ff8fa8','#c9a6ff','#f5e663','#7fdbda','#ff9f6b','#6fa8ff','#e6a1ff','#b6e36b','#ff7a7a','#5fd0b0','#d9c27a','#a0a8ff','#ffb3d9','#9aa5b1'];
const esc=s=>String(s).replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const pct=p=>p==null?'-':Math.round(p*100)+'%';
const hh=t=>t.slice(5,10).replace('-','/')+' '+t.slice(11,13)+'時';
const dl=d=>{const x=new Date(d+'T00:00:00');return (x.getMonth()+1)+'/'+x.getDate()+'('+WD[x.getDay()]+')'};
const heat=p=>`rgba(159,211,255,${(0.10+0.85*p).toFixed(2)})`;
const ico=p=>p>=.6?'❄️':p>=.3?'🌨️':p>=.1?'🌥️':'';
const word=p=>p>=.6?'雪の可能性が高い':p>=.3?'雪になりそう':p>=.1?'わずかに可能性':'雪なし';
let FC=null, OBS=[], TREND=null, RANGE=48, TAB='kofu', VERLOADED=false, TM='p', DR=48, SORT={k:'time',d:1};
(()=>{const s=document.createElement('script');s.src='https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js';
  s.onload=()=>{Chart.defaults.color=TICK;Chart.defaults.font.family='inherit';draw();};document.head.appendChild(s);})();

function mk(id,cfg){ if(!window.Chart) return; if(charts[id]) charts[id].destroy(); charts[id]=new Chart($(id),cfg); }
function showErr(m){const g=$('#gen');g.textContent='';const e=document.createElement('span');e.className='err';e.textContent=m;g.appendChild(e);$('#headline').textContent='予報を読み込み中です…';}

/* ---------- 降雪エフェクト（確率が高いほど雪が多い） ---------- */
const FX={on:false,p:0,fl:[]};
function snowFx(p){
  FX.p=p; const cv=$('#snowfx'); if(!cv||matchMedia('(prefers-reduced-motion:reduce)').matches) return;
  const n=p<.1?0:Math.round(14+p*70), w=cv.width=cv.clientWidth, h=cv.height=cv.clientHeight;
  FX.fl=Array.from({length:n},()=>({x:Math.random()*w,y:Math.random()*h,r:1+Math.random()*2.2,v:.4+Math.random()*1.1,d:Math.random()*6}));
  if(!FX.on&&n){FX.on=true;requestAnimationFrame(fxLoop);}
}
function fxLoop(){
  const cv=$('#snowfx'),c=cv.getContext('2d');
  if(!FX.fl.length){FX.on=false;c.clearRect(0,0,cv.width,cv.height);return;}
  if(!document.hidden){
    c.clearRect(0,0,cv.width,cv.height);c.fillStyle='rgba(255,255,255,.75)';
    for(const f of FX.fl){f.y+=f.v;f.d+=.02;f.x+=Math.sin(f.d)*.4;if(f.y>cv.height){f.y=-4;f.x=Math.random()*cv.width;}
      c.beginPath();c.arc(f.x,f.y,f.r,0,6.283);c.fill();}
  }
  requestAnimationFrame(fxLoop);
}
window.addEventListener('resize',()=>{if(FC)snowFx(FX.p);});

/* ---------- ヒーロー ---------- */
function drawHero(){
  const f=FC, H=f.hourly.filter(h=>h.p!=null);
  const next=H.find(h=>h.p>=0.3), m24=Math.max(...H.slice(0,24).map(h=>h.p));
  const dayLabel=t=>{const d=new Date(t.slice(0,10)+'T00:00:00'),n=new Date(H[0].time.slice(0,10)+'T00:00:00');
    const k=Math.round((d-n)/864e5);return (k==0?'今日':k==1?'明日':k==2?'明後日':dl(t.slice(0,10)))+' '+(+t.slice(11,13))+'時ごろ'};
  $('#headline').textContent = next ? (dayLabel(next.time)+'から雪の可能性') : '当面、雪の心配はなさそうです';
  $('#subline').innerHTML = '<span class="big">'+pct(m24)+'</span>今後24時間の最大降雪確率';
  const S=H.slice(0,24);
  $('#strip').innerHTML=S.map((h,i)=>`<button class="cell" role="listitem" data-i="${i}" aria-label="${hh(h.time)} ${pct(h.p)}" style="height:${Math.max(10,h.p*100)}%;background:${heat(h.p)}"></button>`).join('');
  $('#ticks').innerHTML=S.map((h,i)=>`<span>${i%6==0?(+h.time.slice(11,13))+'時':''}</span>`).join('');
  const pick=i=>{const h=S[i];document.querySelectorAll('.cell').forEach((c,k)=>c.classList.toggle('sel',k==i));
    $('#pick').innerHTML=`<b>${hh(h.time)}</b>　降雪確率 <b>${pct(h.p)}</b>　気温 ${h.temp??'-'}℃　降水 ${h.precip??'-'}mm`;};
  document.querySelectorAll('.cell').forEach(c=>c.onclick=()=>pick(+c.dataset.i));
  const k=S.findIndex(h=>h.p>=0.3); pick(k>=0?k:0);
  $('#gen').textContent='更新 '+f.generated_at+'（JST）';
  const bad=f.models.filter(m=>m.kind=='error').length;
  $('#notice').textContent=(f.stale?'最新の取得に失敗、または更新中のため、約'+f.age_min+'分前のデータを表示しています。':'')+
    (bad&&f.models.some(m=>m.kind=='error'&&/429|上限/.test(m.error||''))?' 予報元（Open-Meteo）の1日の取得上限に達しています。日本時間9時ごろに回復します。':'');
  snowFx(m24);
}

/* ---------- 各タブ ---------- */
const nowLine={id:'nowLine',afterDatasetsDraw(c,_a,o){
  if(o.i==null) return;
  const x=c.scales.x.getPixelForValue(o.i-0.5), a=c.chartArea, g=c.ctx;
  g.save();g.strokeStyle='rgba(255,255,255,.5)';g.setLineDash([4,3]);g.beginPath();g.moveTo(x,a.top);g.lineTo(x,a.bottom);g.stroke();
  g.setLineDash([]);g.fillStyle='rgba(255,255,255,.75)';g.font='11px sans-serif';g.fillText('いま',x+4,a.top+12);g.restore();}};
function drawHour(){
  const H=FC.hourly.filter(h=>h.p!=null).slice(0,RANGE);
  const past=(OBS||[]).filter(r=>r.time<H[0].time).slice(-24), np=past.length;
  const pad=a=>Array(np).fill(null).concat(a), tail=Array(H.length).fill(null);
  mk('#cHour',{plugins:[nowLine],data:{labels:past.map(r=>hh(r.time)).concat(H.map(h=>hh(h.time))),datasets:[
    {type:'bar',label:'降雪確率(%)',data:pad(H.map(h=>h.p*100)),backgroundColor:pad(H.map(h=>heat(h.p))),yAxisID:'y',order:3},
    {type:'line',label:'最大モデル',data:pad(H.map(h=>h.hi*100)),borderColor:'rgba(255,255,255,.2)',pointRadius:0,borderWidth:1,yAxisID:'y',order:2},
    {type:'line',label:'最小モデル',data:pad(H.map(h=>h.lo*100)),borderColor:'rgba(255,255,255,.2)',pointRadius:0,borderWidth:1,yAxisID:'y',fill:'-1',backgroundColor:'rgba(255,255,255,.06)',order:2},
    {type:'line',label:'気温(℃)',data:pad(H.map(h=>h.temp)),borderColor:COLORS[1],pointRadius:0,borderWidth:2,yAxisID:'y2',order:1},
    {type:'line',label:'湿球温度(℃)',data:pad(H.map(h=>h.tw)),borderColor:COLORS[2],pointRadius:0,borderWidth:2,borderDash:[4,3],yAxisID:'y2',order:1},
    {type:'line',label:'実況の気温(℃)',data:past.map(r=>r.temp).concat(tail),borderColor:'#fff',pointRadius:0,borderWidth:2,yAxisID:'y2',order:1},
    {type:'line',label:'実況: 雪あり',data:past.map(r=>r.snow_flag?100:null).concat(tail),showLine:false,pointStyle:'triangle',pointRadius:6,borderColor:'#fff',backgroundColor:'#fff',yAxisID:'y',order:0},
    {type:'line',label:'気圧(hPa)',data:pad(H.map(h=>h.pres)),borderColor:COLORS[4],pointRadius:0,borderWidth:1.5,yAxisID:'y3',hidden:true,order:1}]},
    options:{maintainAspectRatio:false,interaction:{mode:'index',intersect:false},
      scales:{y:{min:0,max:100,grid:{color:GRID},ticks:{callback:v=>v+'%'}},y2:{position:'right',grid:{display:false},ticks:{callback:v=>v+'℃'}},y3:{position:'right',display:'auto',grid:{display:false}},x:{grid:{display:false},ticks:{maxTicksLimit:6}}},
      plugins:{legend:{labels:{boxWidth:10,usePointStyle:true}},nowLine:{i:np?np:null}}}});
  drawHourSnow(H,past,np,pad,tail);
}
function drawHourSnow(H,past,np,pad,tail){
  const f=(h,k)=>h[k]==null?null:h[k]*100;
  mk('#cHourSnow',{plugins:[nowLine],data:{labels:past.map(r=>hh(r.time)).concat(H.map(h=>hh(h.time))),datasets:[
    {type:'bar',label:'降雪量(cm/h)',data:pad(H.map(h=>h.cm)),backgroundColor:'rgba(159,211,255,.45)',yAxisID:'y2',order:3},
    {type:'line',label:'積雪1cm以上の確率(%)',data:pad(H.map(h=>f(h,'pd1'))),borderColor:'#f2f7ff',backgroundColor:'rgba(242,247,255,.12)',fill:true,pointRadius:0,borderWidth:2,yAxisID:'y',order:2},
    {type:'line',label:'5cm以上の確率(%)',data:pad(H.map(h=>f(h,'pd5'))),borderColor:COLORS[3],pointRadius:0,borderWidth:1.5,borderDash:[4,3],yAxisID:'y',order:2},
    {type:'line',label:'予想積雪深(cm)',data:pad(H.map(h=>h.depth)),borderColor:COLORS[2],pointRadius:0,borderWidth:2,yAxisID:'y2',order:1},
    {type:'line',label:'実況の積雪深(cm)',data:past.map(r=>r.snow_depth).concat(tail),borderColor:'#fff',pointRadius:0,borderWidth:2,yAxisID:'y2',order:1}]},
    options:{maintainAspectRatio:false,interaction:{mode:'index',intersect:false},
      scales:{y:{min:0,max:100,grid:{color:GRID},ticks:{callback:v=>v+'%'}},y2:{position:'right',beginAtZero:true,grid:{display:false},ticks:{callback:v=>v+'cm'}},x:{grid:{display:false},ticks:{maxTicksLimit:6}}},
      plugins:{legend:{labels:{boxWidth:10,usePointStyle:true}},nowLine:{i:np?np:null}}}});
}
function drawFc(){
  $('#days').innerHTML=FC.daily.map((d,i)=>{const p=d.p||0;
    return `<div class="drow${i==0?' today':''}"><div class="dd">${i==0?'今日':i==1?'明日':dl(d.date)}${i<2?'<small>'+dl(d.date)+'</small>':''}</div><div class="ic">${ico(p)||'☁️'}</div>
    <div><div class="w">${word(p)}</div><div class="bar"><i style="width:${p*100}%"></i></div>
    <div class="sub">${d.tmin!=null?Math.round(d.tmin)+'〜'+Math.round(d.tmax)+'℃':''}${d.cm>0?'　降雪 '+d.cm+'cm':''}${(d.d1||0)>=0.1?'　積雪の可能性 '+pct(d.d1):''}</div></div>
    <div class="pp">${pct(d.p)}</div></div>`;}).join('');
}
function drawSnow(){
  const D=FC.daily;
  mk('#cSnow',{type:'bar',data:{labels:D.map(d=>dl(d.date)),datasets:[
    {label:'降雪量(cm/日)',data:D.map(d=>d.cm),backgroundColor:'rgba(159,211,255,.75)',borderRadius:4},
    {label:'最大積雪(cm)',data:D.map(d=>d.dmax),backgroundColor:'rgba(242,247,255,.6)',borderRadius:4}]},
    options:{maintainAspectRatio:false,scales:{y:{beginAtZero:true,grid:{color:GRID}},x:{grid:{display:false},ticks:{maxTicksLimit:6}}},plugins:{legend:{labels:{boxWidth:10,usePointStyle:true}}}}});
  $('#tSnow').innerHTML='<tr><th>日付</th><th>降雪0.5cm以上</th><th>積雪1cm以上</th><th>5cm以上</th><th>10cm以上</th></tr>'+
    D.map(d=>`<tr><td>${dl(d.date)}</td><td>${pct(d.p)}</td><td>${pct(d.d1)}</td><td>${pct(d.d5)}</td><td>${pct(d.d10)}</td></tr>`).join('');
}
function drawModel(){
  const D=FC.daily, M=FC.models.filter(m=>m.kind!='error'), H72=FC.hourly.filter(h=>h.p!=null).slice(0,72);
  $('#tModel').innerHTML='<tr><th>モデル</th><th>重み</th>'+D.map(d=>`<th>${dl(d.date).replace(/\(.*/,'')}</th>`).join('')+'</tr>'+
    '<tr><td><b>SNOW CAST 統合</b></td><td>-</td>'+D.map(d=>`<td style="background:${heat(d.p||0)};color:#fff">${pct(d.p)}</td>`).join('')+'</tr>'+
    M.map(m=>`<tr><td>${m.label}<span class="tag">${m.kind=='ens'?m.members+'メンバー':'確定論'}</span></td><td>${m.weight}</td>`+
      D.map(d=>{const v=d.by[m.key];return `<td style="background:${v==null?'transparent':heat(v)}">${v==null?'':pct(v)}</td>`}).join('')+'</tr>').join('')+
    FC.models.filter(m=>m.kind=='error').map(m=>`<tr><td class="err" colspan="${D.length+2}">取得失敗: ${esc(m.label)}　${esc(m.error||'')}</td></tr>`).join('');
  mk('#cModel',{type:'line',data:{labels:H72.map(h=>hh(h.time)),datasets:[
    ...M.map((m,i)=>({label:m.label,data:H72.map(h=>h.by[m.key]==null?null:h.by[m.key]*100),borderColor:COLORS[i%COLORS.length],pointRadius:0,borderWidth:1.5,tension:.2})),
    {label:'統合',data:H72.map(h=>h.p*100),borderColor:'#fff',borderWidth:3,pointRadius:0}]},
    options:{maintainAspectRatio:false,scales:{y:{min:0,max:100,grid:{color:GRID},ticks:{callback:v=>v+'%'}},x:{grid:{display:false},ticks:{maxTicksLimit:6}}},plugins:{legend:{labels:{boxWidth:10,usePointStyle:true}}}}});
}
async function loadVer(){
  const v=await fetch('/api/verification?days=30').then(r=>r.json());
  const src=Object.entries(v.obs_source||{}).map(([k,c])=>k+':'+c).join(' / ')||'実測なし';
  $('#ver').textContent='過去30日。実測の雪判定: '+src+'（proxy=気温・降水からの代理判定、目視の登録は /api/observe）。BSSが0より大きいほど、平年並みの予想より良好です。';
  const rows=[], add=(name,o)=>{for(const [b,m] of Object.entries(o||{})) if(m) rows.push(`<tr><td>${name}</td><td>${b}</td><td>${m.n}</td><td>${m.events}</td><td>${m.brier}</td><td>${m.bss??'-'}</td><td>${pct(m.pod)}</td><td>${pct(m.far)}</td></tr>`)};
  const hasCal=Object.keys(v.final_cal||{}).length>0;
  if(hasCal) add('<b>統合（補正後）</b>',v.final_cal);
  add(hasCal?'統合（補正前）':'<b>統合</b>',v.final);
  for(const [k,o] of Object.entries(v.by_model||{})) add(k,o);
  const rel=v.reliability||[], raw=Object.fromEntries((v.reliability_raw||[]).map(x=>[x.bin,x]));
  $('#tRel').innerHTML=rel.length?'<tr><th>予報確率</th><th>件数</th><th>実際の雪</th>'+(hasCal?'<th>補正前:件数</th><th>補正前:雪</th>':'')+'</tr>'+
    rel.map(x=>`<tr><td>${x.bin}</td><td>${x.n}</td><td>${pct(x.obs_rate)}</td>`+(hasCal?`<td>${raw[x.bin]?raw[x.bin].n:'-'}</td><td>${raw[x.bin]?pct(raw[x.bin].obs_rate):'-'}</td>`:'')+'</tr>').join(''):'';
  $('#tVer').innerHTML=rows.length?'<tr><th>系統</th><th>先の時間</th><th>件数</th><th>雪の回数</th><th>Brier</th><th>BSS</th><th>検出率</th><th>空振り率</th></tr>'+rows.join(''):
    '<tr><td>照合できる記録がまだありません。予報は6時間ごとに自動記録され、実測と突き合わせて蓄積されます。</td></tr>';
}
async function loadObs(){
  const o=await fetch('/api/observations?hours=36').then(r=>r.json());
  OBS=o.rows||[]; const R=OBS.slice(-24).reverse();
  $('#tObs').innerHTML='<tr><th>時刻</th><th>気温</th><th>湿度</th><th>降水1h</th><th>積雪深</th><th>風m/s</th><th>日照h</th><th>雪判定</th></tr>'+
   R.map(x=>`<tr><td>${hh(x.time)}</td><td>${x.temp??'-'}</td><td>${x.rh??'-'}</td><td>${x.precip??'-'}</td><td>${x.snow_depth??'-'}</td><td>${x.wind??'-'}</td><td>${x.sun1h??'-'}</td><td>${x.snow_flag==null?'-':(x.snow_flag?'雪':'なし')}<span class="tag">${x.flag_src||''}</span></td></tr>`).join('');
}

/* ---------- 計算パターン ---------- */
let VAR=null; const VP={m:'all',s:'all',range:120,color:'m'};
const vSel=()=>VAR.variants.filter(v=>(VP.m=='all'||String(v.m)==VP.m)&&(VP.s=='all'||String(v.s)==VP.s));
const vShort=v=>VAR.methods[v.m].short+'×'+VAR.sets[v.s].short;
const vMed=a=>{const b=a.filter(x=>x!=null).sort((x,y)=>x-y); return b.length?b[Math.floor(b.length/2)]:null;};
function drawVarHeat(list){
  const cv=$('#varHeat'), dpr=window.devicePixelRatio||1, nd=VAR.days.length, LW=118, RH=12, LH=16;
  const W=Math.max(cv.parentElement.clientWidth||320, LW+nd*22), H=list.length*RH+LH, cw=(W-LW)/nd;
  cv.width=W*dpr; cv.height=H*dpr; cv.style.width=W+'px'; cv.style.height=H+'px';
  const g=cv.getContext('2d'); g.setTransform(dpr,0,0,dpr,0,0); g.clearRect(0,0,W,H);
  g.font='10px sans-serif'; g.textBaseline='middle';
  list.forEach((v,ri)=>{
    g.fillStyle=TICK; g.textAlign='left'; g.fillText(vShort(v),0,ri*RH+RH/2);
    v.d.forEach((p,ci)=>{
      g.fillStyle=p==null?'rgba(255,255,255,.04)':`rgba(159,211,255,${(0.10+0.90*p).toFixed(2)})`;
      g.fillRect(LW+ci*cw,ri*RH,cw-1,RH-1);
      if(p!=null && cw>=26){ g.fillStyle=p>.55?'#06223a':'#cfe3ff'; g.textAlign='center'; g.fillText(Math.round(p*100),LW+ci*cw+cw/2,ri*RH+RH/2); }
    });
  });
  g.fillStyle=TICK; g.textAlign='center'; g.textBaseline='top';
  VAR.days.forEach((d,ci)=>{ if(cw>=26||ci%2==0) g.fillText(dl(d).replace(/\(.*/,''),LW+ci*cw+cw/2,list.length*RH+3); });
}
async function drawVar(){
  if(!VAR){
    try{ VAR=await fetch('/api/variants').then(r=>r.json()); }catch(e){ VAR={error:'取得できませんでした。しばらくしてから開き直してください。'}; }
    if(VAR.error){ $('#varNote').innerHTML='<span class="err">'+esc(VAR.error)+'</span>'; VAR=null; return; }
  }
  const sm=$('#varM'), ss=$('#varS');
  if(!sm.options.length){
    sm.innerHTML='<option value="all">計算方法: すべて</option>'+VAR.methods.map((m,i)=>`<option value="${i}">${esc(m.label)}</option>`).join('');
    ss.innerHTML='<option value="all">データ: すべて</option>'+VAR.sets.map((m,i)=>`<option value="${i}">${esc(m.label)}</option>`).join('');
    sm.onchange=()=>{VP.m=sm.value; drawVar();}; ss.onchange=()=>{VP.s=ss.value; drawVar();};
    document.querySelectorAll('[data-vr]').forEach(b=>b.onclick=()=>{document.querySelectorAll('[data-vr]').forEach(x=>x.classList.remove('on'));b.classList.add('on');VP.range=+b.dataset.vr;drawVar();});
    document.querySelectorAll('[data-vc]').forEach(b=>b.onclick=()=>{document.querySelectorAll('[data-vc]').forEach(x=>x.classList.remove('on'));b.classList.add('on');VP.color=b.dataset.vc;drawVar();});
  }
  const list=vSel(), npt=Math.min(VAR.t.length,Math.ceil(VP.range/3)), labels=VAR.t.slice(0,npt).map(hh);
  $('#varNote').textContent=list.length+'パターン（'+VAR.issue.replace('T',' ')+' 発表分）。気象庁の公式予報や実況は計算に使っていません。';
  const pc=x=>x==null?null:x*100, ds=list.map(v=>({label:vShort(v),data:v.p.slice(0,npt).map(pc),
    borderColor:COLORS[(VP.color=='m'?v.m:v.s)%COLORS.length]+'88',borderWidth:1,pointRadius:0,tension:.15}));
  ds.push({label:'平均',data:labels.map((_,j)=>{const a=list.map(v=>v.p[j]).filter(x=>x!=null); return a.length?100*a.reduce((x,y)=>x+y,0)/a.length:null;}),borderColor:'#fff',borderWidth:3,pointRadius:0});
  ds.push({label:'現行',data:VAR.base.p.slice(0,npt).map(pc),borderColor:'#ffc27a',borderWidth:2,borderDash:[5,4],pointRadius:0});
  mk('#cVar',{type:'line',data:{labels,datasets:ds},options:{animation:false,maintainAspectRatio:false,
    scales:{y:{min:0,max:100,grid:{color:GRID},ticks:{callback:v=>v+'%'}},x:{grid:{display:false},ticks:{maxTicksLimit:6}}},plugins:{legend:{display:false},tooltip:{enabled:false}}}});
  $('#tVarSum').innerHTML='<tr><th>日付</th><th>現行</th><th>最小</th><th>中央</th><th>最大</th><th>雪(30%以上)</th></tr>'+VAR.days.map((d,j)=>{
    const a=list.map(v=>v.d[j]).filter(x=>x!=null), b=VAR.base.d[j]; if(!a.length) return '';
    const mn=Math.min(...a), mx=Math.max(...a);
    return `<tr><td>${dl(d)}</td><td style="background:${heat(b||0)};color:#fff">${pct(b)}</td><td>${pct(mn)}</td><td>${pct(vMed(a))}</td><td>${pct(mx)}</td><td>${Math.round(100*a.filter(x=>x>=.3).length/a.length)}%</td></tr>`;}).join('');
  drawVarHeat(list);
  $('#varDesc').innerHTML=VAR.methods.map(m=>`<div class="note"><b>${esc(m.label)}</b>: ${esc(m.desc)}</div>`).join('')+VAR.sets.map(m=>`<div class="note"><b>${esc(m.label)}</b>: ${esc(m.desc)}</div>`).join('');
}

/* ---------- メンバー別 ---------- */
let MEM=null; const MM={model:'ens',metric:'depth'};
const MEMTXT={depth:'各線が1メンバー（その予報モデルの1通りの未来）に同じ雪判別と融雪計算を当てた積雪深です。白い太線は平均。線がばらつくほど不確実です。',
  cum:'各線が1メンバーの累積降雪量です。白い太線は平均。',
  ps:'縦が1メンバー、横が時間（先頭から約5日、3時間ごと）。濃いほどそのメンバーで雪になる確率が高い時間帯です。',
  dcm:'縦が1メンバー、横が日付。濃いほどその日の降雪量が多いメンバーです（10cmで最も濃く）。下の表は1cm以上の雪になったメンバーの割合です。'};
function memHeat(list,metric){
  const cv=$('#memHeat'), dpr=window.devicePixelRatio||1, W=cv.parentElement.clientWidth||320;
  const rows=[]; list.forEach(m=>m[metric].forEach(a=>rows.push(a)));
  const nc=rows.length?rows[0].length:0; if(!nc) return;
  const RH=rows.length>80?2:rows.length>30?4:10, LH=18, H=rows.length*RH+LH, cw=W/nc;
  cv.width=W*dpr; cv.height=H*dpr; cv.style.width=W+'px'; cv.style.height=H+'px';
  const g=cv.getContext('2d'); g.setTransform(dpr,0,0,dpr,0,0); g.clearRect(0,0,W,H);
  rows.forEach((a,ri)=>a.forEach((v,ci)=>{
    const p=v==null?0:(metric=='ps'?v/100:Math.min(1,v/10));
    g.fillStyle=p<=0?'rgba(255,255,255,.04)':`rgba(159,211,255,${(0.15+0.85*p).toFixed(2)})`;
    g.fillRect(ci*cw,ri*RH,cw+0.5,RH>3?RH-1:RH);
  }));
  g.fillStyle=TICK; g.font='10px sans-serif'; g.textBaseline='top';
  const step=metric=='ps'?8:2;
  for(let ci=0;ci<nc;ci+=step){
    const t=metric=='ps'?MEM.t[ci].slice(5,10).replace('-','/')+' '+MEM.t[ci].slice(11,13)+'時':dl(MEM.days[ci]).replace(/\(.*/,'');
    g.fillText(t,ci*cw+1,rows.length*RH+4);
  }
  if(metric=='dcm'){
    $('#memRatio').innerHTML='<tr><th>日付</th>'+MEM.days.map(d=>`<th>${dl(d).replace(/\(.*/,'')}</th>`).join('')+'</tr><tr><td>雪(1cm以上)</td>'
      +MEM.days.map((d,j)=>`<td>${Math.round(100*rows.filter(a=>(a[j]||0)>=1).length/rows.length)}%</td>`).join('')+'</tr>';
  } else $('#memRatio').innerHTML='';
}
async function drawMem(){
  if(!MEM){
    try{ MEM=await fetch('/api/members').then(r=>r.json()); }catch(e){ MEM={error:'取得できませんでした。しばらくしてから開き直してください。'}; }
    if(MEM.error){ $('#memNote').innerHTML='<span class="err">'+esc(MEM.error)+'</span>'; MEM=null; return; }
  }
  const ms=MEM.models, sl=$('#memModel');
  if(!sl.options.length){
    sl.innerHTML='<option value="ens">全アンサンブル（'+ms.filter(m=>m.kind=='ens').reduce((a,m)=>a+m.depth.length,0)+'メンバー）</option>'
      +ms.map(m=>`<option value="${esc(m.key)}">${esc(m.label)}（${m.depth.length}${m.kind=='ens'?'メンバー':'・確定論'}）</option>`).join('');
    sl.onchange=()=>{MM.model=sl.value; drawMem();};
    document.querySelectorAll('[data-mm]').forEach(b=>b.onclick=()=>{
      document.querySelectorAll('[data-mm]').forEach(x=>x.classList.remove('on')); b.classList.add('on'); MM.metric=b.dataset.mm; drawMem();});
  }
  const list=MM.model=='ens'?ms.filter(m=>m.kind=='ens'):ms.filter(m=>m.key==MM.model), metric=MM.metric, heatMode=metric=='ps'||metric=='dcm';
  $('#cMemWrap').style.display=heatMode?'none':'block'; $('#memHeatWrap').style.display=heatMode?'block':'none';
  $('#memNote').textContent=MEMTXT[metric]+'（'+list.reduce((a,m)=>a+m.depth.length,0)+'メンバー、'+MEM.issue.replace('T',' ')+' 発表分）';
  if(heatMode){ memHeat(list,metric); return; }
  const labels=MEM.t.map(hh), ds=[], all=[];
  list.forEach(m=>{ const ci=ms.indexOf(m); m[metric].forEach(a=>{ all.push(a); ds.push({label:m.label,data:a,borderColor:COLORS[ci%COLORS.length]+'55',borderWidth:1,pointRadius:0,tension:.15}); }); });
  ds.push({label:'平均',data:labels.map((_,j)=>{const v=all.map(a=>a[j]).filter(x=>x!=null); return v.length?v.reduce((a,b)=>a+b,0)/v.length:null;}),borderColor:'#fff',borderWidth:3,pointRadius:0});
  mk('#cMem',{type:'line',data:{labels,datasets:ds},options:{animation:false,maintainAspectRatio:false,
    scales:{y:{min:0,grid:{color:GRID},ticks:{callback:v=>v+'cm'}},x:{grid:{display:false},ticks:{maxTicksLimit:6}}},plugins:{legend:{display:false},tooltip:{enabled:false}}}});
}

/* ---------- 雨雲レーダー ---------- */
const RAD={map:null,layer:null,frames:[],i:0,timer:null,loading:false};
function loadLeaflet(){
  return new Promise((res,rej)=>{
    if(window.L) return res();
    const l=document.createElement('link'); l.rel='stylesheet'; l.href='https://cdn.jsdelivr.net/npm/leaflet@1.9.4/dist/leaflet.css'; document.head.appendChild(l);
    const sc=document.createElement('script'); sc.src='https://cdn.jsdelivr.net/npm/leaflet@1.9.4/dist/leaflet.js'; sc.onload=res; sc.onerror=rej; document.head.appendChild(sc);
  });
}
const jt=t=>t.slice(4,6)+'/'+t.slice(6,8)+' '+t.slice(8,10)+':'+t.slice(10,12);
async function radarFrames(){
  const J='https://www.jma.go.jp/bosai/jmatile/data/nowc/';
  const [a,b]=await Promise.all(['targetTimes_N1.json','targetTimes_N2.json'].map(f=>fetch(J+f).then(r=>r.json())));
  const ok=x=>(x.elements||[]).includes('hrpns');
  const past=a.filter(ok).sort((p,q)=>p.validtime<q.validtime?-1:1).slice(-7).map(x=>({b:x.basetime,v:x.validtime,fc:false}));
  const last=past.length?past[past.length-1].v:'';
  const seen={}, fut=[];
  b.filter(ok).sort((p,q)=>p.validtime<q.validtime?-1:1).forEach(x=>{ if(x.validtime>last && !seen[x.validtime]){seen[x.validtime]=1; fut.push({b:x.basetime,v:x.validtime,fc:true});} });
  return past.concat(fut);
}
function radarShow(i){
  const f=RAD.frames[i]; if(!f||!RAD.map) return;
  RAD.i=i;
  const url='https://www.jma.go.jp/bosai/jmatile/data/nowc/'+f.b+'/none/'+f.v+'/surf/hrpns/{z}/{x}/{y}.png';
  if(RAD.layer) RAD.map.removeLayer(RAD.layer);
  RAD.layer=L.tileLayer(url,{opacity:.75,minZoom:4,maxZoom:12,maxNativeZoom:10}).addTo(RAD.map);
  $('#radTime').textContent=jt(f.v)+(f.fc?'（予測）':'（実況）')+'　'+(i+1)+'/'+RAD.frames.length;
}
async function radarRefresh(){
  if(RAD.loading) return; RAD.loading=true;
  try{
    RAD.frames=await radarFrames();
    if(!RAD.frames.length) throw new Error('no frames');
    const now=RAD.frames.findIndex(f=>f.fc); radarShow(now>0?now-1:RAD.frames.length-1);
  }catch(e){ $('#radTime').innerHTML='<span class="err">レーダー画像を取得できませんでした。気象庁のサイトで確認してください。</span>'; }
  finally{ RAD.loading=false; }
}
async function initRadar(){
  if(RAD.map){ RAD.map.invalidateSize(); return; }
  try{ await loadLeaflet(); }catch(e){ $('#radTime').textContent='地図ライブラリを読み込めませんでした。'; return; }
  const loc=(FC&&FC.location)||{lat:35.6642,lon:138.5683};
  RAD.map=L.map('radMap',{zoomControl:true,attributionControl:true}).setView([loc.lat,loc.lon],8);
  L.tileLayer('https://cyberjapandata.gsi.go.jp/xyz/pale/{z}/{x}/{y}.png',{minZoom:4,maxZoom:14,attribution:'地理院タイル'}).addTo(RAD.map);
  L.circleMarker([loc.lat,loc.lon],{radius:6,color:'#fff',weight:2,fillColor:'#ff5a5a',fillOpacity:1}).addTo(RAD.map);
  $('#radPlay').onclick=()=>{
    if(RAD.timer){ clearInterval(RAD.timer); RAD.timer=null; $('#radPlay').textContent='再生'; return; }
    $('#radPlay').textContent='停止';
    RAD.timer=setInterval(()=>radarShow((RAD.i+1)%Math.max(1,RAD.frames.length)),700);
  };
  await radarRefresh();
  setInterval(()=>{ if(TAB=='rad' && !document.hidden) radarRefresh(); },300000);
}

/* ---------- マップ ---------- */
const MAPV={map:null,base:null,layers:{},radar:null,frames:[],i:0,timer:null,sel:{}};
const MAP_BASES=[['pale','淡色地図','https://cyberjapandata.gsi.go.jp/xyz/pale/{z}/{x}/{y}.png'],
  ['std','標準地図','https://cyberjapandata.gsi.go.jp/xyz/std/{z}/{x}/{y}.png'],
  ['photo','航空写真','https://cyberjapandata.gsi.go.jp/xyz/seamlessphoto/{z}/{x}/{y}.jpg'],
  ['relief','陰影起伏','https://cyberjapandata.gsi.go.jp/xyz/hillshademap/{z}/{x}/{y}.png']];
const MAP_OVS=[
  ['radar','雨雲レーダー（実況＋1時間先）',true],
  ['ame_snow','アメダス: 雪の有無',true],
  ['ame_temp','アメダス: 気温',false],
  ['ame_depth','アメダス: 積雪深',false],
  ['point','予報地点（甲府）',true],
  ['grid','予報モデルの格子点',false]];
function mapLoad(){ try{ return JSON.parse(localStorage.getItem('mapsel')||'null'); }catch(e){ return null; } }
function mapSave(){ try{ localStorage.setItem('mapsel',JSON.stringify(MAPV.sel)); }catch(e){} }
function mapBuildUi(){
  const saved=mapLoad()||{};
  MAPV.sel={base:MAP_BASES.some(b=>b[0]==saved.base)?saved.base:'pale'};
  MAP_OVS.forEach(o=>MAPV.sel[o[0]]=saved[o[0]]!=null?!!saved[o[0]]:o[2]);
  $('#mapBase').innerHTML=MAP_BASES.map(b=>`<label><input type="radio" name="mapbase" value="${b[0]}"${MAPV.sel.base==b[0]?' checked':''}>${b[1]}</label>`).join('');
  $('#mapOv').innerHTML=MAP_OVS.map(o=>`<label><input type="checkbox" data-ov="${o[0]}"${MAPV.sel[o[0]]?' checked':''}>${o[1]}</label>`).join('');
  $('#mapBase').onchange=e=>{ if(e.target.name=='mapbase'){ MAPV.sel.base=e.target.value; mapSave(); mapApplyBase(); } };
  $('#mapOv').onchange=e=>{ const k=e.target.dataset.ov; if(!k) return; MAPV.sel[k]=e.target.checked; mapSave(); mapApplyOv(k); };
  $('#mapRadPlay').onclick=()=>{
    if(MAPV.timer){ clearInterval(MAPV.timer); MAPV.timer=null; $('#mapRadPlay').textContent='再生'; return; }
    $('#mapRadPlay').textContent='停止';
    MAPV.timer=setInterval(()=>mapRadarShow((MAPV.i+1)%Math.max(1,MAPV.frames.length)),700);
  };
}
function mapApplyBase(){
  const b=MAP_BASES.find(x=>x[0]==MAPV.sel.base)||MAP_BASES[0];
  if(MAPV.base) MAPV.map.removeLayer(MAPV.base);
  MAPV.base=L.tileLayer(b[2],{minZoom:4,maxZoom:14,maxNativeZoom:b[0]=='relief'?13:(b[0]=='photo'?17:18),attribution:'地理院タイル'}).addTo(MAPV.map);
  MAPV.base.bringToBack();
}
function mapRadarShow(i){
  const f=MAPV.frames[i]; if(!f||!MAPV.map) return; MAPV.i=i;
  if(MAPV.radar) MAPV.map.removeLayer(MAPV.radar);
  MAPV.radar=L.tileLayer('https://www.jma.go.jp/bosai/jmatile/data/nowc/'+f.b+'/none/'+f.v+'/surf/hrpns/{z}/{x}/{y}.png',{opacity:.75,minZoom:4,maxZoom:12,maxNativeZoom:10}).addTo(MAPV.map);
  $('#mapRadTime').textContent=jt(f.v)+(f.fc?'（予測）':'（実況）')+'　'+(i+1)+'/'+MAPV.frames.length;
}
async function mapRadarOn(){
  $('#mapRadRow').hidden=false;
  try{
    if(!MAPV.frames.length) MAPV.frames=await radarFrames();
    if(!MAPV.frames.length) throw new Error('no frames');
    if(!MAPV.sel.radar) return;
    const now=MAPV.frames.findIndex(f=>f.fc); mapRadarShow(now>0?now-1:MAPV.frames.length-1);
  }catch(e){ $('#mapRadTime').innerHTML='<span class="err">レーダー画像を取得できませんでした。</span>'; }
}
function mapRadarOff(){
  if(MAPV.timer){ clearInterval(MAPV.timer); MAPV.timer=null; $('#mapRadPlay').textContent='再生'; }
  if(MAPV.radar){ MAPV.map.removeLayer(MAPV.radar); MAPV.radar=null; }
  $('#mapRadRow').hidden=true;
}
const MAPN=(v,u)=>v==null?'-':v+u;
function mapBuildLayer(k){
  const loc=(FC&&FC.location)||{lat:35.6642,lon:138.5683}, g=L.layerGroup();
  const rows=((LIVE&&LIVE.nearby&&LIVE.nearby.rows)||[]).filter(x=>x.lat!=null&&x.lon!=null);
  if(k=='point'){
    L.circleMarker([loc.lat,loc.lon],{radius:7,color:'#fff',weight:2,fillColor:'#ff5a5a',fillOpacity:1}).bindTooltip((loc.name||'予報地点')+'（予報地点）',{className:'mt'}).addTo(g);
  }else if(k=='ame_snow'){
    rows.forEach(x=>{ const c=x.snow==null?'#8896a8':(x.snow?'#9fd3ff':'#ffc27a');
      L.circleMarker([x.lat,x.lon],{radius:x.snow?7:5,color:'#0b1424',weight:1,fillColor:c,fillOpacity:.95})
       .bindPopup(`<b>${esc(x.name)}</b>　${x.dist}km・標高${MAPN(x.alt,'m')}<br>雪判定: ${x.snow==null?'-':(x.snow?'雪':'なし')}${x.basis?'（'+x.basis+'）':''}<br>気温 ${MAPN(x.temp,'℃')} ／ 降水1h ${MAPN(x.precip1h,'mm')} ／ 積雪深 ${MAPN(x.snow_depth,'cm')} ／ 風 ${MAPN(x.wind,'m/s')}`).addTo(g); });
  }else if(k=='ame_temp'||k=='ame_depth'){
    const key=k=='ame_temp'?'temp':'snow_depth', u=k=='ame_temp'?'':'cm';
    rows.filter(x=>x[key]!=null).forEach(x=>{
      L.circleMarker([x.lat,x.lon],{radius:1,opacity:0,fillOpacity:0,interactive:false}).bindTooltip(x[key]+u,{permanent:true,direction:k=='ame_temp'?'right':'bottom',offset:[k=='ame_temp'?5:0,k=='ame_temp'?0:5],className:'mt'}).addTo(g); });
  }else if(k=='grid'){
    const seen={};
    ((FC&&FC.models)||[]).filter(m=>m.grid&&m.grid.lat!=null).forEach(m=>{
      const id=m.grid.lat.toFixed(3)+','+m.grid.lon.toFixed(3); (seen[id]=seen[id]||{g:m.grid,n:[]}).n.push(m.label); });
    Object.values(seen).forEach(o=>{
      L.circleMarker([o.g.lat,o.g.lon],{radius:4,color:'#fff',weight:1,fillColor:'#c9a6ff',fillOpacity:.85})
       .bindPopup(`<b>格子点 ${o.g.lat.toFixed(2)}, ${o.g.lon.toFixed(2)}</b><br>${o.n.map(esc).join('<br>')}`).addTo(g); });
  }
  return g;
}
async function mapApplyOv(k){
  if(!MAPV.map) return;
  if(k=='radar'){ if(MAPV.sel.radar) mapRadarOn(); else mapRadarOff(); return; }
  if(MAPV.layers[k]){ MAPV.map.removeLayer(MAPV.layers[k]); delete MAPV.layers[k]; }
  if(!MAPV.sel[k]) return;
  if(k.startsWith('ame_')){ try{ await ensureLive(); }catch(e){ $('#mapNote').innerHTML='<span class="err">アメダスを取得できませんでした。</span>'; return; } }
  if(!MAPV.sel[k]||MAPV.layers[k]) return;
  MAPV.layers[k]=mapBuildLayer(k).addTo(MAPV.map);
  if(k!='ame_snow') MAPV.layers[k].eachLayer(l=>l.bringToFront&&l.bringToFront());
}
async function drawMap(){
  if(MAPV.map){ MAPV.map.invalidateSize(); return; }
  if(MAPV.starting) return; MAPV.starting=true;
  try{ await loadLeaflet(); }catch(e){ $('#mapNote').textContent='地図ライブラリを読み込めませんでした。'; MAPV.starting=false; return; }
  mapBuildUi();
  const loc=(FC&&FC.location)||{lat:35.6642,lon:138.5683};
  MAPV.map=L.map('mapMain').setView([loc.lat,loc.lon],8);
  mapApplyBase();
  MAP_OVS.forEach(o=>{ if(MAPV.sel[o[0]]) mapApplyOv(o[0]); });
  $('#mapNote').textContent='アメダスの点はタップすると詳細が出ます。雨雲レーダーは気象庁、背景は国土地理院のタイルです。公式予報・観測は参考表示で、降雪確率の計算には使っていません。';
  MAPV.starting=false;
}

/* ---------- 実況・公式 ---------- */
let LIVE=null;
async function ensureLive(){ if(!LIVE) LIVE=await fetch('/api/live').then(r=>r.json()); return LIVE; }
async function drawLive(){
  try{ await ensureLive(); }
  catch(e){ $('#liveWarn').textContent='取得できませんでした。しばらくしてから再度開いてください。'; return; }
  const O=LIVE.official||{}, N=LIVE.nearby||{}, W=O.warnings, S=O.short;
  $('#liveWarn').innerHTML = !W ? '<span class="err">'+esc(O.warning_error||'警報・注意報を取得できませんでした')+'</span>'
    : (W.items.length ? W.items.map(w=>`<span class="tag" style="font-size:13px;${w.snow?'background:#ffc27a;color:#3a2200':''}">${esc(w.name)}</span>`).join(' ')+`<div class="note">${esc(W.report.replace('T',' '))} 発表</div>`
    : '<div class="note">現在、発表中の警報・注意報はありません（'+esc(W.report.replace('T',' '))+'）</div>');
  $('#liveOff').innerHTML = !S ? '<span class="err">'+esc(O.forecast_error||'公式予報を取得できませんでした')+'</span>'
    : `<div class="note">${esc(O.area_name||'')}　${esc((O.report||'').replace('T',' '))} 発表</div>`
      +S.weather.map(x=>`<div style="margin:6px 0"><b>${dl(x.date)}</b>　${esc(x.text)}</div>`).join('')
      +(S.pops.length?'<div class="note">降水確率: '+S.pops.map(p=>`${p.time.slice(8,10)}日${p.time.slice(11,13)}時〜 ${esc(p.pop)}%`).join(' / ')+'</div>':'')
      +(S.temps.length?'<div class="note">気温(甲府): '+S.temps.map(p=>`${p.time.slice(8,10)}日${p.time.slice(11,13)}時 ${esc(p.temp)}℃`).join(' / ')+'</div>':'');
  const WK=O.week||[];
  $('#tWeek').innerHTML = WK.length ? '<tr><th>日付</th><th>降水確率</th><th>信頼度</th><th>最低℃</th><th>最高℃</th></tr>'
    +WK.map(d=>`<tr><td>${dl(d.date)}</td><td>${d.pop===''?'-':esc(d.pop)+'%'}</td><td>${esc(d.rel||'-')}</td><td>${esc(d.tmin||'-')}</td><td>${esc(d.tmax||'-')}</td></tr>`).join('') : '';
  const R=N.rows||[], v=x=>x==null?'-':x;
  const PHC={'雪':'#9fd3ff','雪まじりのみぞれ':'#b8c8ff','雨まじりのみぞれ':'#c9b8e8','雨':'#6fa8ff'};
  const me=R.find(x=>x.self);
  $('#livePhase').innerHTML = !me||!me.phase ? (N.error?'<span class="err">'+esc(N.error)+'</span>':'気温・湿度が取得できないため判別できません。')
    : `<div style="display:flex;align-items:center;gap:14px;flex-wrap:wrap"><span style="font-size:30px;font-weight:700;color:${PHC[me.phase]||'inherit'}">${esc(me.phase)}</span>`
      +`<span>${me.raining?'<b>いま降水を観測中</b>':'いまは降水なし（降った場合の判別）'}<br>雪の確率 <b>${me.p_snow}%</b>　気温 ${v(me.temp)}℃　湿度 ${v(me.rh)}%　湿球温度 ${v(me.tw)}℃<br>上空(850hPa約1500m) ${N.t850==null?'<span class="err">取得できず（地上のみで判別）</span>':'<b>'+N.t850+'℃</b>（予報'+N.t850_n+'モデルの中央値）'}</span></div>`
      +`<div class="note">${esc((N.time||'').replace('T',' '))} のアメダス値から、湿球温度などで判別（雪75%以上＝雪、50〜75%＝雪まじりのみぞれ、25〜50%＝雨まじりのみぞれ、25%未満＝雨）。上空の気温は予報モデルの現在値で代用しているため、目安です。</div>`;
  $('#upBox').innerHTML = N.t850==null ? '<span class="err">取得できませんでした（予報モデルの値がまだありません）</span>'
    : `<div style="font-size:30px;font-weight:700">${N.t850}℃</div><div class="note">予報${N.t850_n}モデルの現在時刻の中央値。アメダスに上空の観測はないため、モデルの値で代用した目安です。</div>`;
  $('#kofuBox').innerHTML = !me ? (N.error?'<span class="err">'+esc(N.error)+'</span>':'甲府のデータを取得できませんでした。')
    : (()=>{ const snowing=me.snow==1, rain=!snowing&&me.raining,
        head = snowing ? '雪が降っています' : (rain ? esc(me.phase||'雨')+'が降っています' : '降水はありません'),
        ic = snowing ? '❄️' : (rain ? (/雪/.test(me.phase||'')?'🌨️':'🌧️') : '☁️'),
        sub = (snowing||rain) ? '' : (me.phase ? '降るとしたら「'+esc(me.phase)+'」になりそう' : ''),
        dep = me.snow_depth==null ? '-' : (me.snow_depth>0 ? me.snow_depth+'cm' : 'なし'),
        wt = W&&W.items&&W.items.length ? '<div style="margin-bottom:10px">'+W.items.map(w=>`<span class="wtag${w.snow?'':' n'}">${esc(w.name)}</span>`).join('')+'</div>' : '',
        sm = N.summary ? `<div class="note" style="margin-top:12px">周辺${N.summary.stations}地点のうち 雪を観測 ${N.summary.snowing} ／ 積雪あり ${N.summary.with_depth}（最大${N.summary.max_depth}cm）</div>` : '';
      return wt+`<div class="nowcard"><div class="nowmain"><div class="nowico">${ic}</div><div><div class="nowhead">${head}</div><div class="nowsub">${sub}</div></div></div>`
      +`<div class="kv"><div><small>積雪深</small><b>${dep}</b></div><div><small>気温</small><b>${v(me.temp)}℃</b></div><div><small>降水（1時間）</small><b>${v(me.precip1h)}mm</b></div><div><small>風</small><b>${v(me.wind)}m/s</b></div></div></div>`
      +sm+`<div class="note">甲府アメダス ${esc((N.time||'').replace('T',' ').slice(5,16))} 観測${N.stale?' <span class="err">（古いデータ）</span>':''}</div>`; })();
  $('#liveNote').innerHTML = N.error ? '<span class="err">'+esc(N.error)+'</span>'
    : `${esc((N.time||'').replace('T',' '))} 観測　周辺${N.summary.stations}地点のうち、雪を観測: <b>${N.summary.snowing}</b>　積雪あり: <b>${N.summary.with_depth}</b>（最大${N.summary.max_depth}cm）`+(N.stale?' <span class="err">（古いデータ）</span>':'');
  $('#tNear').innerHTML = R.length ? '<tr><th>地点</th><th>距離km</th><th>標高m</th><th>気温</th><th>湿度</th><th>降水1h</th><th>積雪深</th><th>風m/s</th><th>雪判定</th><th>降るなら</th></tr>'
    +R.map(x=>`<tr><td>${esc(x.name)}</td><td>${x.dist}</td><td>${v(x.alt)}</td><td>${v(x.temp)}</td><td>${v(x.rh)}</td><td>${v(x.precip1h)}</td><td>${v(x.snow_depth)}</td><td>${v(x.wind)}</td><td>${x.snow==null?'-':(x.snow?'雪':'なし')}<span class="tag">${esc(x.basis||'')}</span></td><td>${x.phase?esc(x.phase)+' <span class="tag">'+x.p_snow+'%</span>':'-'}</td></tr>`).join('') : '';
}

/* ---------- 予報ソース別 ---------- */
let SRCSEL='_all', SRNG=48, SRCPICK=-1;
const SPN=['降水なし','雪','みぞれ','雨'], SPC=['#1b2c47','#eaf6ff','#c9a6ff','#4f8cff'];
function srcList(){
  const H=FC.hourly, all={key:'_all',label:'統合（SNOW CAST）',kind:'all',n:0,ps:H.map(h=>h.p),
    pp:H.map(h=>h.precip==null?null:1-Math.exp(-h.precip/.3)),temp:H.map(h=>h.temp),precip:H.map(h=>h.precip),cm:H.map(h=>h.cm),depth:H.map(h=>h.depth)};
  return [all].concat(FC.sources||[]);
}
function sph(S,i){
  const ps=S.ps[i], pp=S.pp[i]; if(ps==null||pp==null) return -1;
  if(pp<.5) return 0;
  const c=Math.min(1,ps/pp); return c>=.65?1:c>=.35?2:3;
}
const tm5=t=>dl(t.slice(0,10))+' '+(+t.slice(11,13))+'時';
function drawSrc(){
  const L=srcList(), H=FC.hourly;
  if(L.length<2){ $('#tSrc').innerHTML=''; $('#srcSum').innerHTML='<div class="note" style="grid-column:1/3">予報ソース別のデータは、次回の更新（「更新」ボタン）以降に表示されます。</div>'; return; }
  const sel=$('#srcSel');
  if(sel.options.length!=L.length){ sel.innerHTML=L.map(x=>`<option value="${x.key}">${esc(x.label)}${x.kind=='ens'?'（アンサンブル'+x.n+'）':''}</option>`).join(''); }
  if(!L.some(x=>x.key==SRCSEL)) SRCSEL='_all'; sel.value=SRCSEL;
  const DI={}; H.forEach((h,i)=>{(DI[h.time.slice(0,10)]=DI[h.time.slice(0,10)]||[]).push(i);});
  const D=FC.daily.slice(0,7);
  $('#tSrc').innerHTML='<tr><th>予報元</th>'+D.map(d=>`<th>${dl(d.date)}</th>`).join('')+'</tr>'
    +L.map(S=>'<tr class="srow" data-k="'+S.key+'"><td'+(S.key==SRCSEL?' style="color:var(--ice);font-weight:700"':'')+'>'+esc(S.label)+'</td>'+D.map(d=>{
      const p=S.key=='_all'?d.p:(d.by||{})[S.key], ix=DI[d.date]||[], dep=Math.max(0,...ix.map(i=>S.depth[i]||0));
      return `<td style="background:${p==null?'transparent':heat(p)}">${pct(p)}${dep>=1?'<small>積雪'+Math.round(dep)+'cm</small>':''}</td>`;}).join('')+'</tr>').join('');
  const S=L.find(x=>x.key==SRCSEL), N=H.length;
  // まとめカード
  let mp=-1,mpi=0,tot=0,md=0,mdi=0,first=-1;
  for(let i=0;i<N;i++){ const p=S.ps[i]; if(p==null) continue;
    if(p>mp){mp=p;mpi=i;} if(first<0&&p>=.3) first=i; tot+=S.cm[i]||0; const d=S.depth[i]||0; if(d>md){md=d;mdi=i;} }
  $('#srcSum').innerHTML=[['雪の開始（確率30%以上）',first>=0?tm5(H[first].time)+'ごろ':'予想なし'],['最大の降雪確率',mp<0?'-':pct(mp)+'<small>'+tm5(H[mpi].time)+'ごろ</small>'],
    ['降雪量の合計',tot>=0.05?tot.toFixed(1)+'cm':'ほぼなし'],['最大の積雪深',md>=0.5?Math.round(md)+'cm<small>'+tm5(H[mdi].time)+'ごろ</small>':'なし']]
    .map(([k,v])=>`<div><small>${k}</small><b style="font-size:${v.length>9&&!/small/.test(v)?'15px':'20px'}">${v}</b></div>`).join('');
  // 雪・雨の時間帯
  let seg=[], cur=null;
  for(let i=0;i<N;i++){ const p=sph(S,i);
    if(p>0){ if(cur&&cur.p==p&&i-cur.e<=2) cur.e=i; else { cur={p,s:i,e:i}; seg.push(cur); } } }
  seg.forEach(g=>{ g.mm=0; g.cm=0; for(let i=g.s;i<=g.e;i++){ g.mm+=S.precip[i]||0; g.cm+=S.cm[i]||0; } });
  const lbl=g=>{ const a=H[g.s].time, bi=g.e+1<N?g.e+1:g.e, b=H[bi].time;
    return tm5(a)+'〜'+(a.slice(0,10)==b.slice(0,10)?(+b.slice(11,13))+'時':tm5(b)); };
  $('#srcSeg').innerHTML = seg.length ? seg.slice(0,12).map(g=>`<div class="sg"><span class="ph" style="background:${SPC[g.p]}">${SPN[g.p]}</span>${lbl(g)}<small>降水 ${g.mm.toFixed(1)}mm${g.p==1||g.cm>=0.1?'　降雪 '+g.cm.toFixed(1)+'cm':''}</small></div>`).join('')+(seg.length>12?`<div class="note">ほか${seg.length-12}件</div>`:'')
    : '<div class="note">この予報元は、期間内に降水を予想していません。</div>';
  // 日×時間カレンダー
  const dates=Object.keys(DI); let ch='<div class="lb"></div>'+Array.from({length:24},(_,h)=>`<div class="hd">${h%6==0?h:''}</div>`).join('');
  dates.forEach(d=>{ ch+=`<div class="lb">${dl(d)}</div>`; const row=Array(24).fill(-1); DI[d].forEach(i=>{row[+H[i].time.slice(11,13)]=i;});
    ch+=row.map(i=>i<0?'<div class="em"></div>':`<button data-i="${i}" class="${i==SRCPICK?'sel':''}" style="background:${sph(S,i)<0?'transparent':SPC[sph(S,i)]}" aria-label="${hh(H[i].time)} ${SPN[Math.max(0,sph(S,i))]}"></button>`).join(''); });
  $('#srcCal').innerHTML=ch;
  const showPick=i=>{ SRCPICK=i; document.querySelectorAll('#srcCal button').forEach(b=>b.classList.toggle('sel',+b.dataset.i==i));
    const p=sph(S,i); $('#srcPick').innerHTML=`<b>${hh(H[i].time)}</b>　${p<0?'-':SPN[p]}　降雪確率 ${pct(S.ps[i])}　気温 ${S.temp[i]??'-'}℃　降水 ${S.precip[i]??'-'}mm　積雪 ${S.depth[i]!=null?Math.round(S.depth[i]*10)/10:'-'}cm`; };
  document.querySelectorAll('#srcCal button').forEach(b=>b.onclick=()=>showPick(+b.dataset.i));
  showPick(SRCPICK>=0?SRCPICK:(first>=0?first:0));
  // グラフ
  const R=Math.min(SRNG,N), ix=Array.from({length:R},(_,i)=>i), lab=ix.map(i=>hh(H[i].time));
  const xs={x:{grid:{display:false},ticks:{maxTicksLimit:7}}};
  mk('#cSrcA',{data:{labels:lab,datasets:[
    {type:'bar',label:'降雪確率',data:ix.map(i=>S.ps[i]==null?null:S.ps[i]*100),backgroundColor:ix.map(i=>sph(S,i)>0?SPC[sph(S,i)]:'#2a4066'),yAxisID:'y',order:2},
    {type:'line',label:'気温',data:ix.map(i=>S.temp[i]),borderColor:'#ffc27a',backgroundColor:'#ffc27a',pointRadius:0,borderWidth:2,yAxisID:'y2',order:1}]},
    options:{maintainAspectRatio:false,interaction:{mode:'index',intersect:false},scales:Object.assign({y:{min:0,max:100,grid:{color:GRID},ticks:{callback:v=>v+'%'}},y2:{position:'right',grid:{display:false},ticks:{callback:v=>v+'℃'}}},xs),plugins:{legend:{labels:{boxWidth:10}}}}});
  mk('#cSrcB',{data:{labels:lab,datasets:[
    {type:'bar',label:'降水量(mm)',data:ix.map(i=>S.precip[i]),backgroundColor:'#4f8cff',yAxisID:'y',order:2},
    {type:'line',label:'積雪深(cm)',data:ix.map(i=>S.depth[i]),borderColor:'#7be0a1',backgroundColor:'rgba(123,224,161,.18)',fill:true,pointRadius:0,borderWidth:2,yAxisID:'y2',order:1}]},
    options:{maintainAspectRatio:false,interaction:{mode:'index',intersect:false},scales:Object.assign({y:{beginAtZero:true,grid:{color:GRID},ticks:{callback:v=>v+'mm'}},y2:{position:'right',beginAtZero:true,grid:{display:false},ticks:{callback:v=>v+'cm'}}},xs),plugins:{legend:{labels:{boxWidth:10}}}}});
}
$('#srcSel').onchange=e=>{SRCSEL=e.target.value;SRCPICK=-1;if(FC)drawSrc();};
$('#tSrc').addEventListener('click',e=>{const tr=e.target.closest('tr.srow'); if(!tr||!FC) return; SRCSEL=tr.dataset.k; SRCPICK=-1; drawSrc(); $('#srcDetail').scrollIntoView({behavior:'smooth',block:'start'});});
document.querySelectorAll('[data-sr]').forEach(b=>b.onclick=()=>{document.querySelectorAll('[data-sr]').forEach(x=>x.classList.remove('on'));b.classList.add('on');SRNG=+b.dataset.sr;if(FC)drawSrc();});

/* ---------- 予報マップ（Windy埋め込み） ---------- */
const FM={ov:'temp',pr:'ecmwf'};
function drawFmap(){
  const u='https://embed.windy.com/embed2.html?lat=35.66&lon=138.57&detailLat=35.66&detailLon=138.57&zoom=8&level=surface&overlay='+FM.ov+'&product='+FM.pr
    +'&menu=&message=true&marker=true&calendar=now&type=map&location=coordinates&detail=&metricWind=m%2Fs&metricTemp=%C2%B0C&radarRange=-1';
  const f=$('#fmFrame'); if(f.dataset.u!==u){ f.dataset.u=u; f.src=u; }
}
document.querySelectorAll('[data-fo]').forEach(b=>b.onclick=()=>{document.querySelectorAll('[data-fo]').forEach(x=>x.classList.remove('on'));b.classList.add('on');FM.ov=b.dataset.fo;drawFmap();});
document.querySelectorAll('[data-fp]').forEach(b=>b.onclick=()=>{document.querySelectorAll('[data-fp]').forEach(x=>x.classList.remove('on'));b.classList.add('on');FM.pr=b.dataset.fp;drawFmap();});

/* ---------- タブ・操作 ---------- */
function draw(){
  if(!FC) return;
  if(TAB=='fc') drawFc(); else if(TAB=='src') drawSrc(); else if(TAB=='fmap') drawFmap(); else if(TAB=='hour') drawHour(); else if(TAB=='snow') drawSnow(); else if(TAB=='model') drawModel(); else if(TAB=='data') drawData(); else if(TAB=='trend') drawTrendTab(); else if(TAB=='map') drawMap(); else if(['off','nbr','up','kofu','phase','warn'].includes(TAB)) drawLive(); else if(TAB=='rad') initRadar(); else if(TAB=='obs') loadObs().catch(()=>{}); else if(TAB=='mem') drawMem(); else if(TAB=='var') drawVar();
  else if(TAB=='ver' && !VERLOADED){VERLOADED=true; loadVer().catch(()=>{$('#ver').textContent='検証データを取得できませんでした。しばらくしてから再度開いてください。';VERLOADED=false;}); loadObs().catch(()=>{});}
}
const COLS=[['time','時刻',h=>hh(h.time)],['p','降雪確率',h=>pct(h.p)],['lo','最小',h=>pct(h.lo)],['hi','最大',h=>pct(h.hi)],
  ['agree','一致度',h=>h.agree??'-'],['temp','気温℃',h=>h.temp??'-'],['tw','湿球℃',h=>h.tw??'-'],['precip','降水mm',h=>h.precip??'-'],
  ['cm','降雪cm',h=>h.cm??'-'],['depth','積雪cm',h=>h.depth??'-'],['pres','気圧hPa',h=>h.pres??'-'],['wind','風m/s',h=>h.wind??'-'],['cloud','雲量%',h=>h.cloud??'-'],['frz','0℃高度m',h=>h.frz??'-'],['msnow','モデル降雪cm',h=>h.msnow??'-']];
function dataRows(){
  let R=FC.hourly.filter(h=>h.p!=null);
  if(DR<999) R=R.slice(0,DR);
  if($('#onlySnow').checked) R=R.filter(h=>h.p>=0.1);
  const k=SORT.k, v=h=>h[k]==null?-1e9:h[k];
  return [...R].sort((a,b)=>(v(a)<v(b)?-1:v(a)>v(b)?1:0)*SORT.d);
}
function drawData(){
  const R=dataRows();
  $('#dCount').textContent=R.length+'件';
  $('#tData').innerHTML='<tr>'+COLS.map(c=>`<th class="sortable" data-k="${c[0]}">${c[1]}${SORT.k==c[0]?(SORT.d>0?' ▲':' ▼'):''}</th>`).join('')+'</tr>'+
    R.map(h=>'<tr>'+COLS.map((c,i)=>i==1?`<td style="background:${heat(h.p)}">${c[2](h)}</td>`:`<td>${c[2](h)}</td>`).join('')+'</tr>').join('');
}
function drawTrendTab(){ loadTrend().then(drawTrend).catch(()=>{$('#trendNote').textContent='予報の推移を取得できませんでした。';}); }
async function loadTrend(){ if(!TREND) TREND=await fetch('/api/trend').then(r=>r.json()); }
function drawTrend(){
  const T=TREND; if(!T||!T.issues.length){ $('#trendNote').textContent='予報の記録がまだ少ないため、数日たつと表示されます（6時間ごとに記録）。'; return; }
  const ds=Object.entries(T.days).filter(([,v])=>v.length).map(([d,v],i)=>{const m=Object.fromEntries(v.map(x=>[x.issue,TM=='p'&&x.p!=null?x.p*100:x.cm]));
    return {label:dl(d),data:T.issues.map(t=>m[t]??null),borderColor:COLORS[i%COLORS.length],backgroundColor:COLORS[i%COLORS.length],pointRadius:2,borderWidth:2,spanGaps:true,tension:.2};});
  mk('#cTrend',{type:'line',data:{labels:T.issues.map(hh),datasets:ds},options:{maintainAspectRatio:false,interaction:{mode:'index',intersect:false},
    scales:{y:TM=='p'?{min:0,max:100,grid:{color:GRID},ticks:{callback:v=>v+'%'}}:{beginAtZero:true,grid:{color:GRID},ticks:{callback:v=>v+'cm'}},x:{grid:{display:false},ticks:{maxTicksLimit:6}}},
    plugins:{legend:{labels:{boxWidth:10,usePointStyle:true}}}}});
}
function saveCsv(name,head,rows){
  const q=v=>{v=v==null?'':String(v);return /[",\n]/.test(v)?'"'+v.replace(/"/g,'""')+'"':v};
  const blob=new Blob(['\ufeff'+[head].concat(rows).map(r=>r.map(q).join(',')).join('\r\n')],{type:'text/csv;charset=utf-8'});
  const a=document.createElement('a'); a.href=URL.createObjectURL(blob); a.download=name; a.click(); setTimeout(()=>URL.revokeObjectURL(a.href),2000);
}
const MK=()=>FC.models.filter(m=>m.kind!='error');
$('#csvH').onclick=()=>{ if(!FC) return; const M=MK(), stamp=FC.generated_at.replace(/[^0-9]/g,'').slice(0,12);
  saveCsv('snowcast_hourly_'+stamp+'.csv',['time','p','lo','hi','agree','temp','tw','precip','cm','depth','pres'].concat(M.map(m=>'p_'+m.key)),
    FC.hourly.filter(h=>h.p!=null).map(h=>[h.time,h.p,h.lo,h.hi,h.agree,h.temp,h.tw,h.precip,h.cm,h.depth,h.pres].concat(M.map(m=>h.by[m.key])))); };
$('#csvD').onclick=()=>{ if(!FC) return; const M=MK(), stamp=FC.generated_at.replace(/[^0-9]/g,'').slice(0,12);
  saveCsv('snowcast_daily_'+stamp+'.csv',['date','p','pmax_hour','cm','depth_max','p_depth1','p_depth5','p_depth10','tmin','tmax','agree'].concat(M.map(m=>'p_'+m.key)),
    FC.daily.map(d=>[d.date,d.p,d.pmax_hour,d.cm,d.dmax,d.d1,d.d5,d.d10,d.tmin,d.tmax,d.agree].concat(M.map(m=>d.by[m.key])))); };
$('#tData').addEventListener('click',e=>{const th=e.target.closest('th[data-k]'); if(!th||!FC) return;
  SORT=SORT.k==th.dataset.k?{k:SORT.k,d:-SORT.d}:{k:th.dataset.k,d:1}; drawData();});
document.querySelectorAll('[data-dr]').forEach(b=>b.onclick=()=>{document.querySelectorAll('[data-dr]').forEach(x=>x.classList.remove('on'));b.classList.add('on');DR=+b.dataset.dr;if(FC)drawData();});
document.querySelectorAll('[data-tm]').forEach(b=>b.onclick=()=>{document.querySelectorAll('[data-tm]').forEach(x=>x.classList.remove('on'));b.classList.add('on');TM=b.dataset.tm;drawTrend();});
$('#onlySnow').onchange=()=>{if(FC)drawData();};

/* 画面（ページ）= TAB。上のタブは「グループ」、モデル／検証だけ下に小タブが出る */
const GROUPS={now:['kofu','rad','nbr','warn'],fcast:['fc','hour','src','fmap','snow'],more:['off','up','map','obs','model','mem','var','trend','data','ver']};
const ALIAS={live:'kofu',phase:'kofu'};
const SUBLABEL={fc:'日別予報',model:'モデル比較',mem:'メンバー別',var:'計算パターン',trend:'予報の推移',hour:'時間別予報',src:'予報ソース別',fmap:'予報マップ',snow:'積雪（日別）',data:'時間別データ',off:'公式予報',nbr:'周辺の観測',rad:'雨雲レーダー',up:'上空気温',map:'マップ',kofu:'いまの状況',phase:'いま降るなら',obs:'直近の実測',warn:'警報・注意報',ver:'精度（検証）'};
const GROUP_OF={}; Object.entries(GROUPS).forEach(([g,ps])=>ps.forEach(p=>GROUP_OF[p]=g));
const LASTSUB={};
function setTab(t){
  t=ALIAS[t]||t;
  if(!GROUP_OF[t]) t='kofu';
  TAB=t; const g=GROUP_OF[t]; LASTSUB[g]=t;
  document.querySelectorAll('.tab').forEach(b=>b.setAttribute('aria-selected',b.dataset.tab==g));
  const sub=$('#subtabs'), ps=GROUPS[g];
  sub.hidden=ps.length<2;
  sub.innerHTML=ps.length<2?'':ps.map(p=>`<button class="subtab" role="tab" data-sub="${p}" aria-selected="${p==t}">${SUBLABEL[p]}</button>`).join('');
  document.querySelectorAll('section').forEach(s=>s.classList.toggle('on',s.id=='s-'+t));
  history.replaceState(null,'','#'+t); draw();
}
document.querySelectorAll('.tab').forEach(b=>b.onclick=()=>setTab(LASTSUB[b.dataset.tab]||GROUPS[b.dataset.tab][0]));
$('#subtabs').addEventListener('click',e=>{const b=e.target.closest('.subtab'); if(b) setTab(b.dataset.sub);});
document.querySelectorAll('[data-r]').forEach(b=>b.onclick=()=>{
  document.querySelectorAll('[data-r]').forEach(x=>x.classList.remove('on'));b.classList.add('on');RANGE=+b.dataset.r;if(FC)drawHour();});

async function loadForecast(force){
  const b=$('#btnRefresh'); b.disabled=true; b.textContent=force?'更新中…':'更新';
  try{
    const j=await fetch('/api/forecast'+(force?'?refresh=1':'')).then(r=>r.json());
    if(j.error){ if(!FC){ showErr(j.error); setTimeout(()=>loadForecast(false),8000); } return; }
    FC=j; drawHero(); draw();
  }catch(e){ if(!FC) showErr(String(e)); }
  finally{ b.disabled=false; b.textContent='更新'; }
}
$('#btnRefresh').onclick=()=>loadForecast(true);

const tok=()=>sessionStorage.getItem('adm')||'';
async function trainReq(){
  const h={}; if(tok()) h['X-Admin-Token']=tok();
  let res=await fetch('/api/retrain',{method:'POST',headers:h});
  if(res.status===401){
    const t=prompt('管理トークンを入力してください'); if(!t) throw new Error('キャンセルしました');
    sessionStorage.setItem('adm',t);
    res=await fetch('/api/retrain',{method:'POST',headers:{'X-Admin-Token':t}});
    if(res.status===401){sessionStorage.removeItem('adm'); throw new Error('トークンが違います');}
  }
  if(!res.ok) throw new Error('HTTP '+res.status);
  return res.json();
}
function fmtTrain(r){
  if(r.status==='busy') return '別の学習が実行中です';
  const p=r.params||{}, out=[];
  out.push(p.status ? p.status+'（'+p.n+'件）' : '湿球しきい値 '+p.thr+'℃ / 遷移幅 '+p.scale+'（'+p.n+'件）');
  const c=Object.entries(r.calib||{}).map(([b,v])=>b+': '+(v.status?'データ不足('+v.n+'件)':'学習済(a='+v.a+', b='+v.b+')'));
  if(c.length) out.push('補正 '+c.join(' / '));
  return out.join(' ｜ ');
}
$('#btnTrain').onclick=async()=>{
  const b=$('#btnTrain'); b.disabled=true; $('#trainRes').textContent='実行中…';
  try{ $('#trainRes').textContent=fmtTrain(await trainReq()); VERLOADED=false; loadVer().catch(()=>{}); setTimeout(()=>loadForecast(false),30000); }
  catch(e){ $('#trainRes').textContent='失敗: '+e.message; }
  finally{ b.disabled=false; }
};

(async()=>{
  const h0=location.hash.slice(1), h=ALIAS[h0]||h0; if(GROUP_OF[h]) TAB=h;
  await loadForecast(false);
  setTab(TAB);
  loadObs().then(()=>{if(TAB=='hour'&&FC)drawHour();}).catch(()=>{});
  setInterval(()=>loadForecast(false), 30*60*1000);
})();
</script>
</body></html>
"""


@app.route("/")
def index():
    return Response(INDEX_HTML, mimetype="text/html")


@app.route("/inspect")
def inspect_page():
    from viewer import VIEWER_HTML
    return Response(VIEWER_HTML, mimetype="text/html")


# ----------------------------------------------------------------------------
# 起動
# ----------------------------------------------------------------------------
_BG = os.environ.get("SNOWCAST_BG", "1") != "0"
_ready = threading.Event()


def _startup():
    """DB復元(GitHubから最大90秒)などの重い準備はポートを開いたあとに行う。
    トップページ(HTML)は準備を待たずに返し、/api/* だけ準備完了まで待たせる。"""
    try:
        db_restore()
        init_db()
        load_persisted_forecast()
    except Exception:  # noqa
        log.exception("startup failed")
    finally:
        _ready.set()
    if _BG:
        bg_loop()


@app.before_request
def _wait_ready():
    if request.path.startswith("/api/") and not _ready.wait(90):
        return jsonify({"error": "起動中です。数秒後に自動で再試行します"}), 503


if _BG:
    threading.Thread(target=_startup, daemon=True, name="snowcast-bg").start()
else:
    _startup()
if _BG:
    _ka = os.environ.get("RENDER_EXTERNAL_URL") or os.environ.get("SNOWCAST_KEEPALIVE_URL")
    if _ka:
        threading.Thread(target=keepalive_loop, args=(_ka,), daemon=True, name="snowcast-keepalive").start()
    if backup_enabled():
        atexit.register(lambda: db_backup(force=True))   # デプロイ/停止時に最後の退避

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), debug=False)
