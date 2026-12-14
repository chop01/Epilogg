"""Epilogg — log of the games you finished: SQLite + JSON API + a single page (static/index.html).

Multi-user: each user has their own log, candidates and platform credentials. The first user (created from
the page on the first start) is an admin and creates the others. Cookie sessions; /api/stats also accepts a
token (for dashboard widgets).

Covers and metadata from IGDB (needs a Twitch app: IGDB_CLIENT_ID / IGDB_CLIENT_SECRET).
Covers are downloaded to /data/covers, so the page does not depend on external services.
"""
import csv
import io
import json
import os
import sqlite3
import threading
import time
from difflib import SequenceMatcher
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, field_validator

import connectors
from store import COVERS, DATA, assign_orphans, check_pw, db, hash_pw, init_db, norm, now, sha

STATIC = os.path.join(os.path.dirname(__file__), "static")
IGDB_ID = os.environ.get("IGDB_CLIENT_ID", "")
IGDB_SECRET = os.environ.get("IGDB_CLIENT_SECRET", "")


# --- IGDB ---------------------------------------------------------------------

_token = {"value": None, "exp": 0.0}


def igdb_enabled() -> bool:
    return bool(IGDB_ID and IGDB_SECRET)


def igdb_query(endpoint: str, body: str):
    if not igdb_enabled():
        raise HTTPException(503, "igdb_off")
    if not _token["value"] or time.time() > _token["exp"] - 300:
        r = httpx.post("https://id.twitch.tv/oauth2/token", params={
            "client_id": IGDB_ID, "client_secret": IGDB_SECRET, "grant_type": "client_credentials"}, timeout=15)
        r.raise_for_status()
        j = r.json()
        _token.update(value=j["access_token"], exp=time.time() + j["expires_in"])
    r = httpx.post(f"https://api.igdb.com/v4/{endpoint}", content=body, timeout=15, headers={
        "Client-ID": IGDB_ID, "Authorization": f"Bearer {_token['value']}"})
    if r.status_code == 429:  # limit: 4 requests/s
        time.sleep(1)
        return igdb_query(endpoint, body)
    r.raise_for_status()
    return r.json()


IGDB_FIELDS = "fields name,first_release_date,cover.image_id,platforms.abbreviation,parent_game,total_rating_count;"


def igdb_search(q: str, limit: int = 10, contains: bool = False):
    """IGDB text search plus a search by name (exact, or "contains" with contains=True): text search alone
    misses short titles with accented letters ("Öoo" -> only "Ooo" and "oOo: Ascension")."""
    q = q.replace('"', "").strip()
    by_name = f'*"{q}"*' if contains else f'"{q}"'
    rows = igdb_query("games", f'{IGDB_FIELDS} where name ~ {by_name} & version_parent = null; limit {limit};')
    rows += igdb_query("games", f'search "{q}"; {IGDB_FIELDS} where version_parent = null; limit {limit};')
    out, seen = [], set()
    for g in rows:
        if g["id"] in seen:
            continue
        seen.add(g["id"])
        ts = g.get("first_release_date")
        out.append({
            "id": g["id"],
            "name": g["name"],
            "year": datetime.fromtimestamp(ts, timezone.utc).year if ts else None,
            "cover_id": (g.get("cover") or {}).get("image_id"),
            "platforms": [p.get("abbreviation") for p in g.get("platforms", []) if p.get("abbreviation")],
            "platform_ids": [p["id"] for p in g.get("platforms", []) if p.get("id")],
            "dlc": bool(g.get("parent_game")),
            "pop": g.get("total_rating_count") or 0,
        })
    return out


def download_cover(image_id: str) -> str:
    fname = f"{image_id}.jpg"
    path = os.path.join(COVERS, fname)
    if not os.path.exists(path):
        r = httpx.get(f"https://images.igdb.com/igdb/image/upload/t_cover_big/{image_id}.jpg", timeout=30)
        r.raise_for_status()
        with open(path + ".tmp", "wb") as f:
            f.write(r.content)
        os.replace(path + ".tmp", path)
    return fname


def apply_match(game_id: int, m: dict, manual: bool = False, score: float | None = None):
    cover = download_cover(m["cover_id"]) if m.get("cover_id") else None
    with db() as con:
        con.execute("UPDATE games SET igdb_id=?, igdb_name=?, release_year=?, cover=?, match_score=?, match_manual=?,"
                    " updated_at=? WHERE id=?",
                    (m["id"], m["name"], m["year"], cover, 1.0 if manual else score, int(manual), now(), game_id))
    threading.Thread(target=fill_meta, daemon=True).start()   # genres, platforms… (busy: the next round has it)


# --- platforms: the names used in the log and IGDB's platforms ----------------------------------------------------
# The retro systems are written with IGDB's abbreviation (GBA, PS1, SNES, NGC…), so they are found in IGDB's list.
# Stores and services keep their name in the log and stand for the hardware they run on; a few consoles keep the
# name used here instead of IGDB's ("PS Vita", not "Vita"; "Xbox 360", not "X360").
PC_IDS = {6, 14, 3, 163, 161, 385}   # PC, Mac, Linux; PC VR headsets (SteamVR, Windows MR, Oculus Rift)
STORE_IDS = {"Steam": PC_IDS, "PC": PC_IDS, "GOG": PC_IDS, "Epic": PC_IDS, "Ubisoft": PC_IDS,
             "Game Pass": PC_IDS | {11, 12, 49, 169}, "Xbox": {11, 12, 49, 169}, "Xbox 360": {12},
             "PS Vita": {46}, "Switch": {130}, "Switch 2": {508}}
# a console also plays the games of these ones: logging such a game on it is not a mistake
# PSVR (165) on PS4 and PS5, PSVR2 (390) on PS5
PLAYS_ALSO = {167: {48, 165, 390}, 48: {165},
              169: {49, 12, 11}, 49: {12, 11}, 12: {11}, 508: {130}, 46: {38, 7}, 9: {7, 8}, 8: {7},
              24: {22, 33}, 22: {33}, 37: {20}, 41: {5}, 5: {21}}
# IGDB platform -> the name to propose in the log (otherwise IGDB's abbreviation)
OUR_NAME = {6: "PC", 14: "PC", 3: "PC", 11: "Xbox", 49: "Xbox", 169: "Xbox", 12: "Xbox 360", 46: "PS Vita",
            130: "Switch", 508: "Switch 2"}
_igdb_plats: list = []
_label_ids: dict = {}


def igdb_platforms() -> list:
    """IGDB's platform list (about 200), downloaded once per run."""
    if not _igdb_plats and igdb_enabled():
        try:
            _igdb_plats.extend(igdb_query("platforms", "fields id,name,abbreviation,alternative_name; limit 500;"))
        except Exception:   # noqa: BLE001 - without the list, only the names in STORE_IDS are known
            pass
    return _igdb_plats


def platform_ids(label: str) -> set | None:
    """IGDB platforms a name of the log stands for, with what those consoles also play. None: unknown name."""
    if label in _label_ids:
        return _label_ids[label]
    base, plats = STORE_IDS.get(label), igdb_platforms()
    if base is None:
        low = (label or "").strip().lower()
        for test in (lambda p: (p.get("abbreviation") or "").lower() == low, lambda p: (p.get("name") or "").lower() == low,
                     lambda p: low in [a.strip().lower() for a in (p.get("alternative_name") or "").split(",")]):
            base = {p["id"] for p in plats if test(p)}
            if base:
                break
    ids = set(base).union(*(PLAYS_ALSO.get(i, set()) for i in base)) if base else None
    if plats or label in STORE_IDS:   # not remembered while IGDB's list is missing
        _label_ids[label] = ids
    return ids


_plat_by_id: dict = {}


def platform_name(pid: int) -> str | None:
    if pid in OUR_NAME:
        return OUR_NAME[pid]
    if not _plat_by_id:
        _plat_by_id.update({p["id"]: p for p in igdb_platforms()})
    p = _plat_by_id.get(pid)
    return (p.get("abbreviation") or p.get("name")) if p else None


# --- IGDB details: genres, companies, series, release platforms, time to beat -----------------------------------
META_FIELDS = ("fields genres.name,themes.name,involved_companies.company.name,involved_companies.developer,"
               "involved_companies.publisher,franchises.name,collections.name,platforms,release_dates.platform,"
               "release_dates.date,total_rating,total_rating_count;")
META_REFRESH_DAYS = 90   # the time to beat keeps changing as people submit theirs
_meta_lock = threading.Lock()


def fetch_meta(ids):
    """Download the details of these IGDB games into igdb_meta: 500 games per request, the time to beat apart.
    Games IGDB no longer has get an empty row, so they are not asked again until the refresh."""
    ids = sorted({int(i) for i in ids if i})
    day = lambda ts: datetime.fromtimestamp(ts, timezone.utc).date().isoformat() if ts else None
    for i in range(0, len(ids), 500):
        chunk = ids[i:i + 500]
        where = ",".join(map(str, chunk))
        games = {g["id"]: g for g in igdb_query("games", f"{META_FIELDS} where id = ({where}); limit 500;")}
        time.sleep(0.3)   # IGDB: at most 4 requests per second
        ttb = {t["game_id"]: t for t in igdb_query(
            "game_time_to_beats", f"fields game_id,hastily,normally,completely; where game_id = ({where}); limit 500;")}
        time.sleep(0.3)
        rows = []
        for gid in chunk:
            g, t = games.get(gid, {}), ttb.get(gid, {})
            names = lambda *keys: json.dumps(sorted({x["name"] for k in keys for x in g.get(k) or [] if x.get("name")}))
            company = lambda role: json.dumps(sorted({(c.get("company") or {}).get("name") for c in g.get("involved_companies") or []
                                                      if c.get(role) and (c.get("company") or {}).get("name")}))
            first = {}
            for d in g.get("release_dates") or []:
                if d.get("platform") and d.get("date"):
                    first[d["platform"]] = min(first.get(d["platform"], d["date"]), d["date"])
            plats = sorted(([p, day(first.get(p))] for p in g.get("platforms") or []), key=lambda x: x[1] or "9999")
            rows.append((gid, names("genres"), names("themes"), company("developer"), company("publisher"),
                         names("franchises", "collections"), json.dumps(plats), g.get("total_rating"),
                         g.get("total_rating_count"), t.get("hastily"), t.get("normally"), t.get("completely"), now()))
        with db() as con:
            con.executemany("INSERT OR REPLACE INTO igdb_meta (igdb_id, genres, themes, developers, publishers, series,"
                            " platforms, rating, rating_count, ttb_hastily, ttb_normally, ttb_completely, fetched_at)"
                            " VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)


def fill_meta():
    """Details for every game in a log that has none yet, or older than META_REFRESH_DAYS. Runs in the background."""
    if not igdb_enabled() or not _meta_lock.acquire(blocking=False):
        return
    try:
        old = (datetime.now() - timedelta(days=META_REFRESH_DAYS)).isoformat(timespec="seconds")
        with db() as con:
            ids = [r[0] for r in con.execute(
                "SELECT DISTINCT g.igdb_id FROM games g LEFT JOIN igdb_meta m ON m.igdb_id = g.igdb_id"
                " WHERE g.igdb_id IS NOT NULL AND (m.igdb_id IS NULL OR m.fetched_at < ?)", (old,))]
        if ids:
            fetch_meta(ids)
    except Exception as e:   # noqa: BLE001 - tried again at the next round
        connectors.log.warning("IGDB details skipped: %s", type(e).__name__)
    finally:
        _meta_lock.release()


def meta_loop():
    while True:
        fill_meta()
        time.sleep(600)


def meta_for(con, igdb_ids) -> dict:
    ids = [int(i) for i in set(igdb_ids) if i]
    if not ids:
        return {}
    return {r["igdb_id"]: dict(r) for r in con.execute(
        f"SELECT * FROM igdb_meta WHERE igdb_id IN ({','.join('?' * len(ids))})", ids)}


def with_meta(g: dict, m: dict | None) -> dict:
    """Adds the IGDB details to a game, and plat_check: IGDB lists where the game came out and the platform of the
    log is none of those (nor what those consoles also play). Unknown platform names are never flagged."""
    lists = ("genres", "themes", "developers", "publishers", "series")
    g.update({k: json.loads(m[k]) if m and m[k] else [] for k in lists})
    plats = [p for p, _ in json.loads(m["platforms"])] if m and m["platforms"] else []
    g["igdb_platforms"] = list(dict.fromkeys(n for n in map(platform_name, plats) if n))
    mine = platform_ids(g["platform"]) if plats else None
    g["plat_check"] = bool(plats and mine is not None and not (mine & set(plats)))
    g["igdb_rating"] = round(m["rating"]) if m and m["rating"] is not None else None
    g["ttb"] = {k: round(m["ttb_" + k] / 3600, 1) if m and m["ttb_" + k] else None
                for k in ("hastily", "normally", "completely")}
    return g


def similarity(title: str, name: str) -> float:
    t = norm(title)
    nums = lambda x: {w for w in x.split() if w.isdigit()}
    # different numbers = another entry in the series (Spider-Man vs Spider-Man 2)
    penalty = 0.75 if nums(t) != nums(norm(name)) and not (nums(t) <= nums(norm(name.split(":")[0]))) else 1.0
    best = 0.0
    for n in {norm(name), norm(name.split(":")[0]), norm(name.split(" - ")[0])}:
        best = max(best, SequenceMatcher(None, t, n).ratio(),
                   SequenceMatcher(None, t.replace(" ", ""), n.replace(" ", "")).ratio())
    return best * penalty


def score(title: str, platform: str, r: dict) -> float:
    s = similarity(title, r["name"])
    if (platform_ids(platform) or set()) & set(r.get("platform_ids", [])):
        s += 0.08
    s += 0.1 * min(r["pop"], 300) / 300   # same name: prefer the better-known game
    if r["dlc"]:
        s -= 0.15
    if not r["cover_id"]:
        s -= 0.05
    return s


def find_match(title: str, platform: str):
    """Best IGDB result and its similarity to the title (0-1).
    If the direct search is not convincing (typos), retry dropping one word at a time."""
    # 50 results: for much-used titles ("Prince of Persia") the first 10 are all '90s versions
    cands = {r["id"]: r for r in igdb_search(title, 50)}
    best = max(cands.values(), key=lambda r: score(title, platform, r), default=None)
    words = title.split()
    if (not best or similarity(title, best["name"]) < 0.85) and len(words) >= 2:
        for i in range(min(len(words), 6)):
            time.sleep(0.25)   # IGDB: at most 4 requests per second
            for r in igdb_search(" ".join(words[:i] + words[i + 1:])):
                cands.setdefault(r["id"], r)
        best = max(cands.values(), key=lambda r: score(title, platform, r), default=None)
    if not best:
        return None, 0.0
    sim = similarity(title, best["name"])
    return (best, sim) if sim >= 0.6 else (None, sim)


# --- API ----------------------------------------------------------------------

class GameIn(BaseModel):
    title: str = Field(min_length=1, max_length=300)
    platform: str = Field(min_length=1, max_length=50)
    completed_on: date | None = None
    rating: float | None = Field(default=None, ge=0, le=10)
    notes: str | None = Field(default=None, max_length=5000)
    hours: float | None = Field(default=None, ge=0, le=100000)   # entered by hand: takes precedence over the platforms
    igdb_id: int | None = None   # new games only: the IGDB match picked in the dialog (otherwise automatic)

    @field_validator("rating")
    @classmethod
    def half_steps(cls, v):
        return None if v is None else round(v * 2) / 2


class MatchIn(BaseModel):
    igdb_id: int


@asynccontextmanager
async def lifespan(_app):
    init_db()
    connectors.start_scheduler()
    threading.Thread(target=meta_loop, daemon=True).start()
    yield


app = FastAPI(title="Epilogg", docs_url=None, redoc_url=None, lifespan=lifespan)
init_db()


# --- users and sessions -----------------------------------------------------------

COOKIE = "epilogg_session"
SESSION_DAYS = 180
OPEN_PATHS = ("/api/auth/", "/api/stats")   # the rest of /api and /covers needs a session
_fails: dict = {}   # ip -> [times of failed logins] (brute-force guard, in memory)


def session_user(request: Request):
    tok = request.cookies.get(COOKIE)
    if not tok:
        return None
    with db() as con:
        r = con.execute("SELECT u.* FROM sessions s JOIN users u ON u.id = s.user_id WHERE s.token=? AND s.expires_at > ?",
                        (sha(tok), now())).fetchone()
    return dict(r) if r else None


@app.middleware("http")
async def auth(request: Request, call_next):
    p = request.url.path
    if (p.startswith("/api/") or p.startswith("/covers/")) and not p.startswith(OPEN_PATHS):
        u = session_user(request)
        if not u:
            return JSONResponse({"detail": "auth_required"}, status_code=401)
        request.state.user = u
    return await call_next(request)


def uid(request: Request) -> int:
    return request.state.user["id"]


def need_admin(request: Request):
    if not request.state.user["is_admin"]:
        raise HTTPException(403, "admin_only")


def public_user(u: dict) -> dict:
    return {"id": u["id"], "username": u["username"], "is_admin": bool(u["is_admin"]), "lang": u["lang"],
            "has_token": bool(u.get("api_token"))}


def start_session(request: Request, response: Response, user_id: int):
    import secrets
    tok = secrets.token_urlsafe(32)
    exp = datetime.now() + timedelta(days=SESSION_DAYS)
    with db() as con:
        con.execute("DELETE FROM sessions WHERE expires_at < ?", (now(),))
        con.execute("INSERT INTO sessions (token, user_id, expires_at) VALUES (?,?,?)",
                    (sha(tok), user_id, exp.isoformat(timespec="seconds")))
    response.set_cookie(COOKIE, tok, max_age=SESSION_DAYS * 86400, httponly=True,
                        secure=request.url.scheme == "https", samesite="lax")   # https whenever the reverse proxy says so


LANGS = ("en", "it")


class Credentials(BaseModel):
    username: str = Field(min_length=1, max_length=40, pattern=r"^[\w.\-]+$")
    password: str = Field(min_length=1, max_length=200)


class NewUser(Credentials):
    password: str = Field(min_length=8, max_length=200)
    is_admin: bool = False
    lang: str = "en"


@app.get("/api/auth/state")
def auth_state(request: Request):
    with db() as con:
        setup = con.execute("SELECT COUNT(*) FROM users").fetchone()[0] == 0
    u = None if setup else session_user(request)
    return {"setup": setup, "user": public_user(u) if u else None}


@app.post("/api/auth/setup")
def setup(body: NewUser, request: Request, response: Response):
    """First start: create the admin and give it the existing data and the .env credentials."""
    with db() as con:
        if con.execute("SELECT COUNT(*) FROM users").fetchone()[0]:
            raise HTTPException(409, "setup_done")
        cur = con.execute("INSERT INTO users (username, pw_hash, is_admin, lang, created_at) VALUES (?,?,1,?,?)",
                          (body.username, hash_pw(body.password), body.lang if body.lang in LANGS else "en", now()))
        new = cur.lastrowid
        assign_orphans(con, new)
        for k, v in connectors.ENV_CREDS.items():
            if v:
                con.execute("INSERT OR IGNORE INTO credentials (user_id, key, value) VALUES (?,?,?)", (new, k, v))
    old = os.path.join(DATA, "psn_token.json")
    if os.path.exists(old):
        os.replace(old, connectors.psn_token_file(new))
    start_session(request, response, new)
    return {"ok": True}


@app.post("/api/auth/login")
def login(body: Credentials, request: Request, response: Response):
    ip = request.client.host if request.client else "?"
    recent = [t for t in _fails.get(ip, []) if t > time.time() - 900]
    if len(recent) >= 8:
        raise HTTPException(429, "too_many")
    with db() as con:
        u = con.execute("SELECT * FROM users WHERE username=?", (body.username,)).fetchone()
    if not u or not check_pw(body.password, u["pw_hash"]):
        _fails[ip] = recent + [time.time()]
        time.sleep(1)
        raise HTTPException(401, "bad_login")
    _fails.pop(ip, None)
    start_session(request, response, u["id"])
    return public_user(dict(u))


@app.post("/api/auth/logout")
def logout(request: Request, response: Response):
    tok = request.cookies.get(COOKIE)
    if tok:
        with db() as con:
            con.execute("DELETE FROM sessions WHERE token=?", (sha(tok),))
    response.delete_cookie(COOKIE)
    return {"ok": True}


class MeIn(BaseModel):
    lang: str


@app.put("/api/me")
def update_me(body: MeIn, request: Request):
    if body.lang not in LANGS:
        raise HTTPException(400, "bad_lang")
    with db() as con:
        con.execute("UPDATE users SET lang=? WHERE id=?", (body.lang, uid(request)))
    return {"ok": True}


class PasswordIn(BaseModel):
    old: str = ""
    new: str = Field(min_length=8, max_length=200)


@app.post("/api/me/password")
def change_password(body: PasswordIn, request: Request):
    if not check_pw(body.old, request.state.user["pw_hash"]):
        raise HTTPException(400, "bad_password")
    with db() as con:
        con.execute("UPDATE users SET pw_hash=? WHERE id=?", (hash_pw(body.new), uid(request)))
        # sign out the other sessions (other devices)
        con.execute("DELETE FROM sessions WHERE user_id=? AND token != ?", (uid(request), sha(request.cookies[COOKIE])))
    return {"ok": True}


@app.get("/api/me/credentials")
def get_credentials(request: Request):
    """Only which ones are set: values never go back to the page."""
    with db() as con:
        have = {r["key"] for r in con.execute("SELECT key FROM credentials WHERE user_id=?", (uid(request),))}
    return ({k: k in have for k in connectors.CRED_KEYS + connectors.LINKED}
            | {"env_steam_key": bool(connectors.ENV_STEAM_KEY)})


LINKS = {"gog": (connectors.gog_login_url, connectors.gog_link, "gog_token"),
         "epic": (lambda uid: connectors.EPIC_LOGIN, connectors.epic_link, "epic_token"),
         "nintendo": (connectors.nintendo_login_url, connectors.nintendo_link, "nintendo_token"),
         "ubisoft": (lambda uid: connectors.UBI_LOGIN, connectors.ubi_link, "ubisoft_token")}


class LinkIn(BaseModel):
    code: str = Field(min_length=4, max_length=20000)   # a Ubisoft session is a few KB


@app.get("/api/link/{source}")
def link_url(source: str, request: Request):
    """Sign-in page of a platform that has no API key: the user signs in there and pastes back what it shows."""
    if source not in LINKS:
        raise HTTPException(404, "not_found")
    return {"url": LINKS[source][0](uid(request))}


@app.post("/api/link/{source}")
def link(source: str, body: LinkIn, request: Request):
    if source not in LINKS:
        raise HTTPException(404, "not_found")
    try:
        LINKS[source][1](uid(request), body.code)
    except connectors.SyncError as e:
        raise HTTPException(400, e.key)
    connectors.run_async(uid(request), source)
    return get_credentials(request)


@app.delete("/api/link/{source}")
def unlink(source: str, request: Request):
    if source not in LINKS:
        raise HTTPException(404, "not_found")
    connectors.set_cred(uid(request), LINKS[source][2], None)   # Nintendo play history stays: relinking continues it
    return get_credentials(request)


@app.put("/api/me/credentials")
def set_credentials(body: dict[str, str | None], request: Request):
    """Key with a string = new value, null or "" = delete, missing key = unchanged."""
    with db() as con:
        for k, v in body.items():
            if k not in connectors.CRED_KEYS:
                raise HTTPException(400, "bad_key")
            v = (v or "").strip()
            if len(v) > 500:
                raise HTTPException(400, "too_long")
            if v:
                con.execute("INSERT INTO credentials (user_id, key, value) VALUES (?,?,?) ON CONFLICT(user_id, key)"
                            " DO UPDATE SET value=excluded.value", (uid(request), k, v))
            else:
                con.execute("DELETE FROM credentials WHERE user_id=? AND key=?", (uid(request), k))
    return get_credentials(request)


@app.post("/api/me/notify-test")
def notify_test(request: Request):
    err = connectors.notify(uid(request), "test")
    if err:
        raise HTTPException(400, "notify_off" if err == "not_configured" else f"Telegram: {err}")
    return {"ok": True}


@app.post("/api/me/token")
def new_token(request: Request):
    """Token for dashboards (reads /api/stats only). Shown once."""
    import secrets
    tok = "eg_" + secrets.token_urlsafe(24)
    with db() as con:
        con.execute("UPDATE users SET api_token=? WHERE id=?", (sha(tok), uid(request)))
    return {"token": tok}


@app.delete("/api/me/token")
def drop_token(request: Request):
    with db() as con:
        con.execute("UPDATE users SET api_token=NULL WHERE id=?", (uid(request),))
    return {"ok": True}


@app.get("/api/users")
def list_users(request: Request):
    need_admin(request)
    with db() as con:
        rows = con.execute("SELECT u.*, (SELECT COUNT(*) FROM games g WHERE g.user_id=u.id) games FROM users u"
                           " ORDER BY u.id").fetchall()
    return [public_user(dict(r)) | {"games": r["games"]} for r in rows]


@app.post("/api/users", status_code=201)
def add_user(body: NewUser, request: Request):
    need_admin(request)
    try:
        with db() as con:
            con.execute("INSERT INTO users (username, pw_hash, is_admin, lang, created_at) VALUES (?,?,?,?,?)",
                        (body.username, hash_pw(body.password), int(body.is_admin),
                         body.lang if body.lang in LANGS else "en", now()))
    except sqlite3.IntegrityError:
        raise HTTPException(409, "user_exists")
    return list_users(request)


class ResetIn(BaseModel):
    password: str = Field(min_length=8, max_length=200)


@app.post("/api/users/{user_id}/password")
def reset_password(user_id: int, body: ResetIn, request: Request):
    need_admin(request)
    with db() as con:
        con.execute("UPDATE users SET pw_hash=? WHERE id=?", (hash_pw(body.password), user_id))
        con.execute("DELETE FROM sessions WHERE user_id=?", (user_id,))
    return {"ok": True}


@app.delete("/api/users/{user_id}", status_code=204)
def delete_user(user_id: int, request: Request):
    """Delete the user with their log, candidates and credentials (the page asks for confirmation)."""
    need_admin(request)
    if user_id == uid(request):
        raise HTTPException(400, "self_delete")
    with db() as con:
        con.execute("DELETE FROM users WHERE id=?", (user_id,))
    tf = connectors.psn_token_file(user_id)
    if os.path.exists(tf):
        os.remove(tf)


@app.get("/api/stats")
def stats(request: Request):
    """Numbers for dashboards: a session or "Authorization: Bearer <token>" created in the settings."""
    u = session_user(request)
    if not u:
        h = request.headers.get("authorization", "")
        if h.lower().startswith("bearer ") and len(h) > 10:
            with db() as con:
                r = con.execute("SELECT * FROM users WHERE api_token=?", (sha(h[7:].strip()),)).fetchone()
            u = dict(r) if r else None
    if not u:
        return JSONResponse({"detail": "auth_required"}, status_code=401)
    y = str(date.today().year)
    with db() as con:
        g = con.execute("SELECT COUNT(*) total, SUM(substr(completed_on,1,4)=?) year, AVG(rating) avg"
                        " FROM games WHERE user_id=?", (y, u["id"])).fetchone()
        review = con.execute("SELECT COUNT(*) FROM candidates WHERE user_id=? AND status='new'"
                             " AND signal IN ('story', 'platinum', '100')", (u["id"],)).fetchone()[0]
    h = connectors.health(u["id"])
    failing = sorted(connectors.SRC_NAME.get(k, k) for k, v in h.items() if v != "ok")
    return {"total": g["total"], "year": g["year"] or 0, "avg_rating": round(g["avg"], 1) if g["avg"] else None,
            "to_review": review,
            # platforms: linked, syncing fine, failing (error or no success for 2 days) and which ones
            "platforms": len(h), "platforms_ok": len(h) - len(failing), "platforms_failing": len(failing),
            "failing": ", ".join(failing) or "-"}


def row(r: sqlite3.Row) -> dict:
    return dict(r)


def platform_stats(con, user_id: int) -> dict:
    """game_id -> data of the best linked candidate: same platform as the game, otherwise the one with the most
    hours (a game can be linked to Steam and Xbox at the same time)."""
    best = {}
    for c in con.execute("SELECT c.game_id, c.source, c.platform, c.hours, c.ach_done, c.ach_total, g.platform gp"
                         " FROM candidates c JOIN games g ON g.id = c.game_id WHERE g.user_id=?", (user_id,)):
        key = (c["platform"].lower() == c["gp"].lower(), c["hours"] or 0, c["ach_total"] or 0)
        if c["game_id"] not in best or key > best[c["game_id"]][0]:
            best[c["game_id"]] = (key, c)
    return {gid: {"plat_source": c["source"], "plat_hours": c["hours"], "ach_done": c["ach_done"],
                  "ach_total": c["ach_total"] or None}
            for gid, (_, c) in best.items()}


def with_stats(r: sqlite3.Row, stats: dict) -> dict:
    g = dict(r)
    g.update(stats.get(g["id"], {"plat_source": None, "plat_hours": None, "ach_done": None, "ach_total": None}))
    g["manual_hours"] = g["hours"]
    g["hours"] = g["hours"] if g["hours"] is not None else g["plat_hours"]
    return g


def games_of(user_id: int):
    with db() as con:
        rows = con.execute("SELECT * FROM games WHERE user_id=? ORDER BY completed_on DESC NULLS LAST, id DESC",
                           (user_id,)).fetchall()
        stats = platform_stats(con, user_id)
        meta = meta_for(con, [r["igdb_id"] for r in rows])
    return [with_meta(with_stats(r, stats), meta.get(r["igdb_id"])) for r in rows]


@app.get("/api/games")
def list_games(request: Request):
    return games_of(uid(request))


@app.get("/api/config")
def config(request: Request):
    return {"igdb": igdb_enabled(), "user": public_user(request.state.user)}


def create_game(user_id: int, g: GameIn, source: str = "manual") -> int:
    with db() as con:
        cur = con.execute(
            "INSERT INTO games (user_id, title, platform, completed_on, rating, notes, hours, source, created_at,"
            " updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            (user_id, g.title.strip(), g.platform.strip(), g.completed_on and g.completed_on.isoformat(),
             g.rating, g.notes, g.hours, source, now(), now()))
        gid = cur.lastrowid
    if g.igdb_id and igdb_enabled():   # picked in the dialog: apply it now, as a manual choice
        try:
            apply_match(gid, igdb_by_id(g.igdb_id), manual=True)
            connectors.link_existing(user_id)
            return gid
        except Exception:   # noqa: BLE001 - fall back to the automatic match
            pass
    if igdb_enabled():   # in the background: the response does not wait for IGDB, the cover shows up shortly after
        threading.Thread(target=match_new_game, args=(user_id, gid, g.title, g.platform), daemon=True).start()
    return gid


def igdb_by_id(igdb_id: int) -> dict:
    rows = igdb_query("games", f"fields name,first_release_date,cover.image_id; where id = {int(igdb_id)};")
    if not rows:
        raise HTTPException(404, "not_found")
    g = rows[0]
    ts = g.get("first_release_date")
    return {"id": g["id"], "name": g["name"], "year": datetime.fromtimestamp(ts, timezone.utc).year if ts else None,
            "cover_id": (g.get("cover") or {}).get("image_id")}


def match_new_game(user_id: int, gid: int, title: str, platform: str):
    try:
        m, sim = find_match(title, platform)
        if m:
            apply_match(gid, m, score=sim)
            connectors.link_existing(user_id)   # the IGDB name may link more candidates
    except Exception:
        pass  # the cover can be matched later from the game card


@app.post("/api/games", status_code=201)
def add_game(g: GameIn, request: Request):
    return get_game(create_game(uid(request), g), request)


@app.get("/api/games/{gid}")
def get_game(gid: int, request: Request):
    with db() as con:
        r = con.execute("SELECT * FROM games WHERE id=? AND user_id=?", (gid, uid(request))).fetchone()
        stats = platform_stats(con, uid(request))
        meta = meta_for(con, [r["igdb_id"]] if r else [])
    if not r:
        raise HTTPException(404, "not_found")
    return with_meta(with_stats(r, stats), meta.get(r["igdb_id"]))


@app.put("/api/games/{gid}")
def update_game(gid: int, g: GameIn, request: Request):
    get_game(gid, request)
    with db() as con:
        con.execute("UPDATE games SET title=?, platform=?, completed_on=?, rating=?, notes=?, hours=?, updated_at=?"
                    " WHERE id=?",
                    (g.title.strip(), g.platform.strip(),
                     g.completed_on and g.completed_on.isoformat(), g.rating, g.notes, g.hours, now(), gid))
    return get_game(gid, request)


@app.delete("/api/games/{gid}", status_code=204)
def delete_game(gid: int, request: Request):
    get_game(gid, request)
    with db() as con:
        con.execute("DELETE FROM games WHERE id=?", (gid,))


@app.get("/api/igdb/search")
def search(q: str, platform: str = ""):
    """Results ranked like the automatic match (title, platform, popularity), top 24."""
    return sorted(igdb_search(q, 50, contains=True), key=lambda r: score(q, platform, r), reverse=True)[:24]


@app.post("/api/games/{gid}/match")
def match(gid: int, m: MatchIn, request: Request):
    get_game(gid, request)
    apply_match(gid, igdb_by_id(m.igdb_id), manual=True)
    return get_game(gid, request)


@app.post("/api/covers/auto")
def auto_covers(request: Request, redo: bool = False):
    """Match unmatched games on IGDB (redo=true: redo the automatic ones too, never those picked by hand).
    Uncertain matches (similarity < 0.85) are flagged for checking in the game card."""
    where = "match_manual = 0" if redo else "igdb_id IS NULL"
    with db() as con:
        todo = con.execute(f"SELECT id, title, platform FROM games WHERE user_id=? AND {where}", (uid(request),)).fetchall()
    done, missing = 0, []
    for r in todo:
        m, sim = find_match(r["title"], r["platform"])
        if m:
            apply_match(r["id"], m, score=round(sim, 3))
            done += 1
        else:
            missing.append(r["title"])
        time.sleep(0.25)
    with db() as con:
        doubtful = con.execute("SELECT COUNT(*) FROM games WHERE user_id=? AND match_manual = 0 AND match_score < 0.85",
                               (uid(request),)).fetchone()[0]
    return {"matched": done, "not_found": missing, "doubtful": doubtful}


# --- platforms (Steam, Xbox, PSN) ---------------------------------------------------

@app.get("/api/sync")
def sync_status(request: Request):
    u = uid(request)
    with db() as con:
        state = {r["source"]: dict(r) for r in con.execute("SELECT * FROM sync_state WHERE user_id=?", (u,))}
        counts = {r["source"]: dict(r) for r in con.execute(
            "SELECT source, COUNT(*) total, SUM(status='new') new, SUM(status='new' AND signal IS NOT NULL) signals,"
            " SUM(status='new' AND signal IN ('story', 'platinum', '100')) strong"
            " FROM candidates WHERE user_id=? GROUP BY source", (u,))}
    return {src: {"configured": ok, **(state.get(src) or {}), **(counts.get(src) or {})}
            for src, ok in connectors.configured(u).items()}


@app.post("/api/sync/{source}", status_code=202)
def sync_now(source: str, request: Request):
    if source not in connectors.SYNC:
        raise HTTPException(404, "not_found")
    if not connectors.configured(uid(request))[source]:
        raise HTTPException(400, "not_configured")
    connectors.run_async(uid(request), source)
    return {"started": True}


@app.get("/api/candidates")
def list_candidates(request: Request, status: str = "new"):
    with db() as con:
        rows = con.execute("SELECT * FROM candidates WHERE user_id=? AND status=? "
                           "ORDER BY COALESCE(signal_date, last_played) DESC", (uid(request), status)).fetchall()
    return [row(r) for r in rows]


# --- platform of a new game: where you have it, where it came out ------------------------------------------------

@app.get("/api/platform-hint")
def platform_hint(request: Request, title: str = "", name: str = "", igdb_id: int | None = None):
    """owned: your copies with the same title (typed, or IGDB's name), from the libraries and the games played;
    released: where IGDB says the game came out; suggest: the copy with the most hours and achievements, only when
    that choice is clear (one copy, or one ahead of the others)."""
    u = uid(request)
    titles = {norm(t) for t in (title, name) if t and t.strip()} - {""}
    conf = connectors.configured(u)
    owned = {}
    with db() as con:
        rows = [dict(r) for r in con.execute(
            "SELECT source, title, platform, hours, NULL ach_done FROM library WHERE user_id=? AND access != 'dlc'", (u,))]
        rows += [dict(r) for r in con.execute(
            "SELECT source, title, platform, hours, ach_done FROM candidates WHERE user_id=?", (u,))]
    for r in rows:
        if conf.get(r["source"]) and norm(r["title"]) in titles:
            o = owned.setdefault(r["platform"], {"platform": r["platform"], "hours": None, "ach_done": None})
            o["hours"] = max(filter(None, (o["hours"], r["hours"])), default=None)
            o["ach_done"] = max(filter(None, (o["ach_done"], r["ach_done"])), default=None)
    owned = sorted(owned.values(), key=lambda o: (o["hours"] or 0, o["ach_done"] or 0), reverse=True)
    key = lambda o: (o["hours"] or 0, o["ach_done"] or 0)
    suggest = owned[0]["platform"] if owned and (len(owned) == 1 or key(owned[0]) > key(owned[1])) else None
    released = []
    if igdb_id and igdb_enabled():
        with db() as con:
            m = con.execute("SELECT platforms FROM igdb_meta WHERE igdb_id=?", (igdb_id,)).fetchone()
        if not m:
            try:
                fetch_meta([igdb_id])
                with db() as con:
                    m = con.execute("SELECT platforms FROM igdb_meta WHERE igdb_id=?", (igdb_id,)).fetchone()
            except Exception:   # noqa: BLE001 - no release platforms then
                m = None
        if m and m["platforms"]:
            released = list(dict.fromkeys(n for n in (platform_name(p) for p, _ in json.loads(m["platforms"])) if n))
    return {"owned": owned, "released": released, "suggest": suggest}


# --- library search: "do I already have this game, and where?" ----------------------------------------------------

LIBRARY_SOURCES = ("steam", "epic", "gog", "ubisoft", "psn")   # the others (Xbox, Nintendo, RetroAchievements) only know played games


@app.get("/api/library")
def library_search(request: Request, q: str = "", platform: str = "", state: str = "", sort: str = "activity",
                   offset: int = 0, limit: int = 60, year: str = ""):
    """The whole library, one result per copy: platform, how it was obtained, and whether it was started or
    completed. Without q it lists everything. Played games from platforms without a library list and games only
    in the log are included too. sort: activity (last played / last achievement) | title | hours.
    years counts the results by year of that activity (before the year filter), no_date those without one."""
    u = uid(request)
    words = norm(q).split()
    offset, limit = max(0, offset), min(max(1, limit), 200)
    hit = lambda title: not words or (bool(title) and all(w in norm(title) for w in words))
    conf = connectors.configured(u)
    with db() as con:
        lib = [dict(r) for r in con.execute("SELECT * FROM library WHERE user_id=? AND access != 'dlc'", (u,))
               if conf.get(r["source"])]
        cands = [dict(r) for r in con.execute("SELECT * FROM candidates WHERE user_id=?", (u,))]
        games = {r["id"]: dict(r) for r in con.execute(
            "SELECT id, title, platform, completed_on, rating, cover, igdb_name FROM games WHERE user_id=?", (u,))}
        have_lib = {r["source"] for r in con.execute("SELECT DISTINCT source FROM library WHERE user_id=?", (u,))}
    by_id = {(c["source"], c["ext_id"]): c for c in cands}
    by_title = {}
    for c in cands:
        by_title.setdefault((c["source"], norm(c["title"])), []).append(c)
    game_by_title = {}
    for g in games.values():
        for t in (g["title"], g["igdb_name"]):
            if t:
                game_by_title.setdefault(norm(t), g)
    shown_games, used, results = set(), set(), []

    def result(**r):
        g = r.pop("game", None)
        c = r.pop("cand", None)
        started = bool(c) or bool(r.get("hours")) or bool(r.get("last_played"))
        r.update({"state": "completed" if g else "started" if started else "not_started",
                  "game_id": g["id"] if g else None, "completed_on": g["completed_on"] if g else None,
                  "rating": g["rating"] if g else None, "cover": g["cover"] if g else None,
                  "game_platform": g["platform"] if g else None,
                  "elsewhere": bool(g) and r.get("elsewhere", False),
                  # what the "mark as completed" dialog proposes (the candidate of that copy, if there is one)
                  "cand_id": c["id"] if c else None, "signal_date": c["signal_date"] if c else None,
                  "ach_done": c["ach_done"] if c else None, "ach_total": c["ach_total"] if c else None})
        r["activity"] = r.get("last_played") or r["completed_on"]
        if g:
            shown_games.add(g["id"])
        results.append(r)

    for l in lib:
        if not hit(l["title"]):
            continue
        c = by_id.get((l["source"], l["ext_id"]))
        if not c:
            same = by_title.get((l["source"], norm(l["title"]))) or []
            if l["source"] == "psn":   # PS4 and PS5 copies are different games for trophies and play time
                same = [x for x in same if x["platform"].lower() == l["platform"].lower()]
            c = same[0] if same else None
        g, elsewhere = (games.get(c["game_id"]) if c and c["game_id"] else None), False
        if not g and (g := game_by_title.get(norm(l["title"]))):
            elsewhere = True   # the same title is in the log, maybe finished on another platform
        if c:
            used.add(c["id"])
        result(title=l["title"], platform=l["platform"], source=l["source"], access=l["access"],
               image_url=l["image_url"] or (c or {}).get("image_url"), hours=(c or {}).get("hours") or l["hours"],
               last_played=(c or {}).get("last_played") or l["last_played"], game=g, cand=c, elsewhere=elsewhere)
    for c in cands:   # played, but with no copy in a library list (Xbox, Nintendo, RetroAchievements, removed games)
        if c["id"] in used or not hit(c["title"]) or not conf.get(c["source"]):
            continue
        result(title=c["title"], platform=c["platform"], source=c["source"], access=None, image_url=c["image_url"],
               hours=c["hours"], last_played=c["last_played"], game=games.get(c["game_id"]) if c["game_id"] else None, cand=c)
    for g in games.values():   # in the log but on no platform we know (a cartridge, an old PC, the Excel import)
        if g["id"] not in shown_games and (hit(g["title"]) or hit(g["igdb_name"])):
            result(title=g["title"], platform=g["platform"], source=None, access=None, image_url=None, hours=None,
                   last_played=None, game=g)
    platforms = sorted({x["platform"] for x in lib} | {c["platform"] for c in cands if conf.get(c["source"])}
                       | {g["platform"] for g in games.values()}, key=str.lower)
    if platform:
        results = [r for r in results if r["platform"] == platform]
    if state in ("completed", "started", "not_started"):
        results = [r for r in results if r["state"] == state]
    years, no_date = {}, 0
    for r in results:
        if y := str(r["activity"] or "")[:4]:
            years[y] = years.get(y, 0) + 1
        else:
            no_date += 1
    if year:
        results = [r for r in results if str(r["activity"] or "").startswith(year)]
    # each pass keeps the order of the previous one for equal keys: title, then the chosen order, then relevance
    results.sort(key=lambda r: (norm(r["title"]), r["platform"]))
    if sort == "hours":
        results.sort(key=lambda r: -(r["hours"] or 0))
    elif sort != "title":
        results.sort(key=lambda r: r["activity"] or "", reverse=True)   # no date at all: last
    if words:
        q_norm = " ".join(words)
        results.sort(key=lambda r: 0 if norm(r["title"]) == q_norm else 1 if norm(r["title"]).startswith(q_norm) else 2)
    return {"results": results[offset:offset + limit], "total": len(results), "has_more": offset + limit < len(results),
            "years": years, "no_date": no_date,
            "platforms": platforms,
            # played games only: the platform has no library list
            "partial": [s for s, ok in conf.items() if ok and s not in LIBRARY_SOURCES],
            # linked, but the library has not been downloaded yet (first sync still to come)
            "pending": [s for s in LIBRARY_SOURCES if conf.get(s) and s not in have_lib]}


@app.post("/api/candidates/{cid}/confirm")
def confirm_candidate(cid: int, g: GameIn, request: Request):
    u = uid(request)
    with db() as con:
        c = con.execute("SELECT * FROM candidates WHERE id=? AND user_id=?", (cid, u)).fetchone()
    if not c:
        raise HTTPException(404, "not_found")
    gid = create_game(u, g, source=c["source"])
    with db() as con:
        con.execute("UPDATE candidates SET status='confirmed', game_id=?, updated_at=? WHERE id=?", (gid, now(), cid))
    connectors.link_existing(u)   # the same game on another platform now shows as already logged
    return get_game(gid, request)


@app.post("/api/candidates/{cid}/{action}")
def candidate_status(cid: int, action: str, request: Request):
    status = {"dismiss": "dismissed", "restore": "new"}.get(action)
    if not status:
        raise HTTPException(404, "not_found")
    with db() as con:
        con.execute("UPDATE candidates SET status=?, updated_at=? WHERE id=? AND user_id=?",
                    (status, now(), cid, uid(request)))
    return {"ok": True}


EXPORT_COLS = ["completed_on", "title", "platform", "rating", "hours", "notes", "igdb_id",
               # read-only on import: they come from IGDB and the platforms
               "igdb_name", "release_year", "platform_hours", "ach_done", "ach_total"]


@app.get("/api/export.csv")
def export_csv(request: Request):
    """The whole log as CSV. "hours" are the ones entered by hand, "platform_hours" those from the platforms."""
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(EXPORT_COLS)
    for g in games_of(uid(request)):
        g = g | {"hours": g["manual_hours"], "platform_hours": g["plat_hours"]}
        w.writerow([g[c] for c in EXPORT_COLS])
    return StreamingResponse(iter(["\ufeff" + buf.getvalue()]), media_type="text/csv; charset=utf-8",   # BOM: Excel
                             headers={"Content-Disposition": f"attachment; filename=epilogg-{date.today()}.csv"})


# header name (lowercase) -> field; accepts our export and the usual names of a hand-made sheet
CSV_ALIASES = {
    "title": "title", "name": "title", "game": "title", "titolo": "title", "gioco": "title",
    "platform": "platform", "piattaforma": "platform", "console": "platform",
    "completed_on": "completed_on", "completed": "completed_on", "date": "completed_on", "finished": "completed_on",
    "data": "completed_on", "completato": "completed_on",
    "rating": "rating", "score": "rating", "voto": "rating",
    "hours": "hours", "ore": "hours",
    "notes": "notes", "note": "notes",
    "igdb_id": "igdb_id",
}
DATE_FORMATS = ("%Y-%m-%d", "%d/%m/%Y", "%d.%m.%Y", "%Y/%m/%d", "%d-%m-%Y", "%m/%d/%Y")


def parse_date(v: str):
    v = v.strip()[:10]
    for f in DATE_FORMATS:
        try:
            return datetime.strptime(v, f).date()
        except ValueError:
            pass
    return None


def parse_num(v: str):
    try:
        return float(v.strip().replace(",", "."))
    except ValueError:
        return None


class ImportIn(BaseModel):
    csv: str = Field(min_length=1, max_length=4_000_000)


@app.post("/api/import")
def import_csv(body: ImportIn, request: Request):
    """Add the games of a CSV (our export or a sheet with at least title and platform columns).
    Rows already in the log (same title and date) are skipped; covers are matched in the background."""
    u = uid(request)
    text = body.csv.lstrip("\ufeff")
    try:
        dialect = csv.Sniffer().sniff(text[:4096], delimiters=",;\t")
    except csv.Error:
        dialect = csv.excel
    rows = list(csv.reader(io.StringIO(text), dialect))
    if len(rows) < 2:
        raise HTTPException(400, "csv_empty")
    cols = {i: CSV_ALIASES[h.strip().lower()] for i, h in enumerate(rows[0]) if h.strip().lower() in CSV_ALIASES}
    if not {"title", "platform"} <= set(cols.values()):
        raise HTTPException(400, "csv_columns")
    if len(rows) > 5001:
        raise HTTPException(400, "csv_too_big")
    with db() as con:
        have = {(norm(r["title"]), r["completed_on"]) for r in
                con.execute("SELECT title, completed_on FROM games WHERE user_id=?", (u,))}
    added, skipped, errors, new = 0, 0, [], []
    for n, r in enumerate(rows[1:], start=2):
        f = {field: (r[i] if i < len(r) else "").strip() for i, field in cols.items()}
        if not any(f.values()):
            continue
        if not f.get("title") or not f.get("platform"):
            errors.append({"row": n, "error": "missing_title_platform"})
            continue
        when = parse_date(f["completed_on"]) if f.get("completed_on") else None
        if f.get("completed_on") and not when:
            errors.append({"row": n, "error": "bad_date"})
            continue
        rating = parse_num(f.get("rating") or "")
        rating = None if rating is None or not 0 <= rating <= 10 else round(rating * 2) / 2
        hours = parse_num(f.get("hours") or "")
        key = (norm(f["title"]), when and when.isoformat())
        if key in have:
            skipped += 1
            continue
        have.add(key)
        igdb = f.get("igdb_id", "")
        new.append(((u, f["title"][:300], f["platform"][:50], when and when.isoformat(), rating,
                     (f.get("notes") or None) and f["notes"][:5000], hours if hours is not None and hours >= 0 else None,
                     "import", now(), now()), int(igdb) if igdb.isdigit() else None))
    with db() as con:
        ids = []
        for vals, igdb in new:
            cur = con.execute("INSERT INTO games (user_id, title, platform, completed_on, rating, notes, hours, source,"
                              " created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)", vals)
            ids.append((cur.lastrowid, vals[1], vals[2], igdb))
        added = len(ids)
    if ids:
        if igdb_enabled():
            threading.Thread(target=match_imported, args=(u, ids), daemon=True).start()
        else:
            connectors.link_existing(u)
    return {"added": added, "skipped": skipped, "errors": errors[:50], "error_count": len(errors)}


def match_imported(user_id: int, ids: list):
    """Covers for imported games: the IGDB id from the CSV when there is one (kept as a manual pick), otherwise
    the automatic match, one game at a time (IGDB allows 4 requests/s)."""
    known = [x for x in ids if x[3]]
    for i in range(0, len(known), 200):
        chunk = known[i:i + 200]
        try:
            rows = igdb_query("games", f"fields name,first_release_date,cover.image_id; "
                                       f"where id = ({','.join(str(x[3]) for x in chunk)}); limit 200;")
        except Exception:   # noqa: BLE001 - fall back to the automatic match below
            rows = []
        by_id = {g["id"]: g for g in rows}
        for gid, _, _, igdb in chunk:
            g = by_id.get(igdb)
            if g:
                ts = g.get("first_release_date")
                apply_match(gid, {"id": g["id"], "name": g["name"],
                                  "year": datetime.fromtimestamp(ts, timezone.utc).year if ts else None,
                                  "cover_id": (g.get("cover") or {}).get("image_id")}, manual=True)
                ids = [x for x in ids if x[0] != gid]
        time.sleep(0.25)
    for gid, title, platform, _ in ids:
        try:
            m, sim = find_match(title, platform)
            if m:
                apply_match(gid, m, score=round(sim, 3))
        except Exception:   # noqa: BLE001 - the cover can be matched later from the game card
            pass
        time.sleep(0.25)
    connectors.link_existing(user_id)


app.mount("/covers", StaticFiles(directory=COVERS), name="covers")
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC, "index.html"))
