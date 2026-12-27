#!/usr/bin/env python3
import argparse, os, sys, csv, io, functools, json, glob, time, re

APP_DIR = os.path.dirname(os.path.abspath(__file__))
VENV_DIR = os.path.join(APP_DIR, ".venv")
VENV_PYTHON = os.path.join(VENV_DIR, "bin", "python")

# Ensure the app always runs from its own directory
os.chdir(APP_DIR)

# If list-admin/.venv exists but the app was started with another interpreter (for example a process manager defaulting to the system python), re-launch with the venv
if os.path.isfile(VENV_PYTHON):
    if os.path.abspath(sys.prefix) != os.path.abspath(VENV_DIR):
        os.execv(
            VENV_PYTHON,
            [VENV_PYTHON, os.path.abspath(__file__)] + sys.argv[1:],
        )

import hashlib, hmac, logging, secrets, threading
from collections import deque
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from urllib.parse import urlsplit
from markupsafe import Markup
from flask import (
    Flask,
    render_template,
    request,
    redirect,
    url_for,
    flash,
    Response,
    g,
    session,
    make_response,
    has_request_context,
)
import psycopg2, psycopg2.extras
from psycopg2 import errors
from email_validator import validate_email, EmailNotValidError
from dotenv import load_dotenv
from werkzeug.security import generate_password_hash, check_password_hash
from werkzeug.middleware.proxy_fix import ProxyFix
from datetime import timedelta

# override=True: .env wins over inherited environment variables, so stale values saved by a process manager (e.g. PM2 keeps the env from when the app was first started) can't silently shadow later .env changes such as APP_VERSION
load_dotenv(os.path.join(os.path.dirname(__file__), ".env"), override=True)

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

from shared.mail_credential_crypto import decrypt_mail_secret, encrypt_mail_secret

# ==== App meta ====
APP_VERSION = os.getenv("APP_VERSION")
APP_AUTHOR = os.getenv("APP_AUTHOR")


def _repo_url_setting(value):
    """When APP_REPO_URL is configured, the version displayed in the footer becomes a link to the repo."""
    value = (value or "").strip()
    parts = urlsplit(value)
    if parts.scheme in ("http", "https") and parts.netloc:
        return value
    return None


APP_REPO_URL = _repo_url_setting(os.getenv("APP_REPO_URL"))

_WEAK_FLASK_SECRETS = {
    "",
    "dev",
    "development",
    "secret",
    "changeme",
    "change-me",
    "default",
    "password",
    "test",
}


def _load_flask_secret():
    secret = (os.getenv("FLASK_SECRET") or "").strip()
    if len(secret) < 32 or secret.lower() in _WEAK_FLASK_SECRETS:
        raise RuntimeError(
            "FLASK_SECRET must be set to a strong random value of at least 32 characters"
        )
    return secret

# ==== Flask app ====
app = Flask(__name__, static_folder="static", template_folder="templates")
app.wsgi_app = ProxyFix(
    app.wsgi_app,
    x_for=1,
    x_proto=1,
    x_host=1,
)
app.secret_key = _load_flask_secret()
app.config.update(
    SESSION_COOKIE_SECURE=True,      # only over HTTPS
    SESSION_COOKIE_HTTPONLY=True,    # not accessible to JS
    SESSION_COOKIE_SAMESITE="Lax",   # CSRF mitigation
)

# Absolute max lifetime of a login (cookie expiry)
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(days=1)
# Optional: don’t refresh expiry on every request (keeps it absolute)
# app.config['SESSION_REFRESH_EACH_REQUEST'] = False

DEFAULT_IDLE_TIMEOUT_SECONDS = int(os.getenv("IDLE_TIMEOUT_SECONDS", "1800"))  # 30 min
DEFAULT_ABSOLUTE_TIMEOUT_SECONDS = int(
    os.getenv("ABSOLUTE_TIMEOUT_SECONDS", str(12 * 3600))
)  # 12h

MB_FACTOR = Decimal(1024 * 1024)
DEFAULT_IMAP_FOLDER = os.getenv(
    "DEFAULT_IMAP_FOLDER", os.getenv("IMAP_FOLDER", "INBOX")
)
# Log paths may be given relative to the list-admin folder; always resolve them so the logs page shows full paths
LOG_FILE_PATH = os.path.abspath(
    os.path.join(APP_DIR, os.getenv("MLIST_LOG_PATH", os.path.join("..", "list", "logs", "mlist.log")))
)
# Only shown on the logs page when the file exists, i.e. when the optional ensure-list-admin.sh watchdog is used (hosts without a PM2 management panel)
ENSURE_LOG_FILE_PATH = os.path.abspath(
    os.path.join(APP_DIR, os.getenv("ENSURE_LOG_PATH", os.path.join("logs", "ensure-list-admin.log")))
)
PM2_LOG_DIR = os.path.abspath(
    os.path.join(os.getenv("PM2_HOME", os.path.join(os.path.expanduser("~"), ".pm2")), "logs")
)
PM2_OUT_LOG_FILE_PATH = os.path.abspath(
    os.path.join(APP_DIR, os.getenv("PM2_OUT_LOG_PATH", os.path.join(PM2_LOG_DIR, "list-admin-out.log")))
)
PM2_ERROR_LOG_FILE_PATH = os.path.abspath(
    os.path.join(APP_DIR, os.getenv("PM2_ERROR_LOG_PATH", os.path.join(PM2_LOG_DIR, "list-admin-error.log")))
)
LOG_TAIL_LINES = int(os.getenv("MLIST_LOG_TAIL", "400"))
_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")

_SCHEMA_FLAGS = {
    "imap_folder_checked": False,
    "users_password_reset_checked": False,
    "users_password_reset_available": None,
}


def _bytes_to_mb_display(raw_value):
    try:
        dec_value = Decimal(str(raw_value))
    except (InvalidOperation, TypeError, ValueError):
        return ""
    mb_value = dec_value / MB_FACTOR
    quantized = mb_value.quantize(Decimal("0.01"))
    text = format(quantized.normalize(), "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text


def _mb_to_bytes(value):
    dec = Decimal(value)
    bytes_value = (dec * MB_FACTOR).to_integral_value(rounding=ROUND_HALF_UP)
    return int(bytes_value)


def _safe_positive_int(value, default):
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return parsed if parsed > 0 else default


def _parse_tcp_port(value, source):
    try:
        port = int(str(value).strip())
    except (TypeError, ValueError):
        raise RuntimeError(f"{source} must be an integer TCP port, got {value!r}")
    if not 1 <= port <= 65535:
        raise RuntimeError(f"{source} must be between 1 and 65535, got {port}")
    return port


def _env_flag(name, default=False):
    value = os.getenv(name)
    if value is None:
        return default
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


# ==== Security: password rules, login throttling, CSRF and response headers ====
# Security events (failed/blocked logins or CSRF failures) are logged to stderr, i.e. the pm2 error log with the client IP.
# ProxyFix above makes request.remote_addr the real client address behind the host's reverse proxy.
app.logger.setLevel(logging.INFO)

MIN_PASSWORD_LENGTH = _safe_positive_int(os.getenv("MIN_PASSWORD_LENGTH"), 12)
MAX_PASSWORD_LENGTH = 1024
# Failed logins per client IP within the window before that IP is blocked
LOGIN_MAX_FAILURES_PER_IP = _safe_positive_int(os.getenv("LOGIN_MAX_FAILURES_PER_IP"), 5)
# Failed logins for one username (from any IP) before that username is blocked. Currently higher so a single attacker can't easily lock a real user out, but distributed guessing is still slowed.
LOGIN_MAX_FAILURES_PER_USER = _safe_positive_int(os.getenv("LOGIN_MAX_FAILURES_PER_USER"), 20)
LOGIN_LOCKOUT_SECONDS = _safe_positive_int(os.getenv("LOGIN_LOCKOUT_SECONDS"), 900)
CSRF_FIELD = "csrf_token"
VALID_ROLES = {"admin", "user"}

# In-memory, so it resets when the app restarts - fine for now for a single PM2 process
_login_failures = {}
_login_failures_lock = threading.Lock()
# Compared against when the username doesn't exist, so a wrong username takes as long as a wrong password and response times don't reveal which usernames exist
_DUMMY_PASSWORD_HASH = generate_password_hash(secrets.token_hex(16))


def _client_ip():
    return request.remote_addr or "unknown"


def _throttle_limits(username):
    return (
        (f"ip:{_client_ip()}", LOGIN_MAX_FAILURES_PER_IP),
        (f"user:{(username or '').strip().lower()}", LOGIN_MAX_FAILURES_PER_USER),
    )


def _recent_failures(key, now):
    stamps = [ts for ts in _login_failures.get(key, ()) if now - ts < LOGIN_LOCKOUT_SECONDS]
    if stamps:
        _login_failures[key] = stamps
    else:
        _login_failures.pop(key, None)
    return stamps


def login_block_seconds(username):
    """Seconds until this IP/username may try again, or 0 if not blocked."""
    now = time.time()
    wait = 0
    with _login_failures_lock:
        for key, limit in _throttle_limits(username):
            stamps = _recent_failures(key, now)
            if len(stamps) >= limit:
                wait = max(wait, int(stamps[-limit] + LOGIN_LOCKOUT_SECONDS - now) + 1)
    return wait


def record_login_failure(username):
    now = time.time()
    with _login_failures_lock:
        if len(_login_failures) > 10000:  # bound memory: drop expired entries
            for key in list(_login_failures):
                _recent_failures(key, now)
        for key, _limit in _throttle_limits(username):
            _login_failures.setdefault(key, []).append(now)


def clear_login_failures(username):
    with _login_failures_lock:
        for key, _limit in _throttle_limits(username):
            _login_failures.pop(key, None)


def password_problem(password):
    """Return an error message if the new password doesn't meet the rules, else None."""
    if len(password or "") < MIN_PASSWORD_LENGTH:
        return t("password_too_short", min=MIN_PASSWORD_LENGTH)
    if len(password) > MAX_PASSWORD_LENGTH:
        return t("password_too_long", max=MAX_PASSWORD_LENGTH)
    return None


def password_version(password_hash):
    """Short keyed fingerprint of the stored hash, kept in the session cookie. When the
    password changes the fingerprint no longer matches, so other sessions are logged out.
    It's an HMAC with the app secret, so the cookie reveals nothing about the hash."""
    return hmac.new(
        app.secret_key.encode("utf-8"), (password_hash or "").encode("utf-8"), hashlib.sha256
    ).hexdigest()[:24]


def csrf_token():
    token = session.get("_csrf")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf"] = token
    return token


def csrf_field():
    return Markup('<input type="hidden" name="%s" value="%s">') % (CSRF_FIELD, csrf_token())


def csp_nonce():
    if not hasattr(g, "csp_nonce"):
        g.csp_nonce = secrets.token_urlsafe(16)
    return g.csp_nonce


def safe_redirect_target(target, fallback):
    """Only follow same-site paths (e.g. from the Referer header). Anything pointing at
    another host or scheme falls back, so the app can't be used as an open redirect."""
    if not target:
        return fallback
    parts = urlsplit(target)
    if parts.scheme and parts.scheme not in ("http", "https"):
        return fallback
    if parts.netloc and parts.netloc != request.host:
        return fallback
    path = parts.path or "/"
    if not path.startswith("/") or path.startswith(("//", "/\\")):
        return fallback
    return path + (f"?{parts.query}" if parts.query else "")


@app.before_request
def csrf_protect():
    """Every state-changing request must carry the session's CSRF token. Registered before
    load_user_prefs so a forged request is rejected before anything else runs."""
    if request.method in ("GET", "HEAD", "OPTIONS"):
        return None
    sent = request.form.get(CSRF_FIELD) or request.headers.get("X-CSRF-Token") or ""
    expected = session.get("_csrf") or ""
    if expected and sent and hmac.compare_digest(sent, expected):
        return None
    app.logger.warning(
        "CSRF check failed: %s %s ip=%s user=%r",
        request.method, request.path, _client_ip(), session.get("user"),
    )
    g.language = session.get("language") or request.cookies.get("lang", "en")
    flash(t("csrf_failed"), "error")
    return redirect(url_for("dashboard") if session.get("user") else url_for("login"))


@app.after_request
def set_security_headers(response):
    nonce = csp_nonce()
    response.headers.setdefault(
        "Content-Security-Policy",
        "default-src 'self'; "
        f"script-src 'self' 'nonce-{nonce}' https://cdn.jsdelivr.net; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; "
        "font-src 'self' data:; "
        "connect-src 'self'; "
        "object-src 'none'; "
        "base-uri 'self'; "
        "form-action 'self'; "
        "frame-ancestors 'none'",
    )
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("Referrer-Policy", "same-origin")
    response.headers.setdefault(
        "Permissions-Policy", "camera=(), microphone=(), geolocation=(), payment=()"
    )
    # Sent unconditionally: behind a reverse proxy the app may not see that the client used HTTPS and browsers ignore this header on plain-HTTP responses anyway.
    # No includeSubDomains: other sites on the same parent domain are not affected.
    response.headers.setdefault("Strict-Transport-Security", "max-age=31536000")
    if session.get("user") and request.endpoint != "static":
        # Pages with member lists/messages shouldn't be kept in shared or browser caches
        response.headers.setdefault("Cache-Control", "no-store")
    return response


def error_text(exc):
    """User-facing text for an exception caught in a view. Validation errors raised by this
    app (ValueError/RuntimeError) are shown as-is. Anything else is logged with its traceback
    and replaced by a generic message, so internal details don't end up in the browser.
    Call it from inside the except block."""
    if isinstance(exc, errors.UniqueViolation):
        return t("error_already_exists")
    if isinstance(exc, (ValueError, RuntimeError)) and not isinstance(exc, psycopg2.Error):
        return str(exc)
    app.logger.exception("Unexpected error in %s %s", request.method, request.path)
    return t("error_unexpected")


def _read_log_tail(path=LOG_FILE_PATH, limit=LOG_TAIL_LINES):
    # Read backwards from the end so large logs (pm2 logs can be tens of MB) are not scanned in full on every page load
    limit = max(1, limit)
    with open(path, "rb") as fh:
        fh.seek(0, os.SEEK_END)
        pos = fh.tell()
        data = b""
        while pos > 0 and data.count(b"\n") <= limit:
            step = min(64 * 1024, pos)
            pos -= step
            fh.seek(pos)
            data = fh.read(step) + data
    # Normalize line endings the same way text-mode reading does
    text = data.decode("utf-8", errors="replace")
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    lines = text.split("\n")
    lines = [line + "\n" for line in lines[:-1]] + ([lines[-1]] if lines[-1] else [])
    if pos > 0:
        lines = lines[1:]  # first line may be cut off mid-way
    shown = []
    for line in lines[-limit:]:
        formatted = _format_pm2_json_line(line)
        if formatted is None:
            # Strip terminal colour codes (for example from Flask/Werkzeug request logs)
            shown.append(_ANSI_ESCAPE_RE.sub("", line))
        else:
            shown.extend(formatted)
    return shown


# The time Werkzeug puts in its request lines ("1.2.3.4 - - [27/Dec/2026 15:42:20] ...") and Flask in its log lines ("[2026-12-27 15:42:20,603] INFO in app: ...").
# Dropped from PM2 JSON lines, which already carry their own timestamp.
_WERKZEUG_REQUEST_TIME_RE = re.compile(r"^(\S+ \S+ \S+) \[\d{2}/[A-Za-z]{3}/\d{4} \d{2}:\d{2}:\d{2}\] ")
_FLASK_LOG_TIME_RE = re.compile(r"^\[\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}\] ")


def _pm2_time_in_server_zone(timestamp):
    """PM2 writes UTC ("2026-12-26T18:56:22.116Z"). Instead, show it in the server local time.
    Example: "2026-12-26T20:56:22.116+01:00". If server time is not available, show timestamp as is."""
    try:
        moment = datetime.fromisoformat(timestamp)
    except ValueError:
        return timestamp
    if moment.tzinfo is None:
        return timestamp
    return moment.astimezone().isoformat(timespec="milliseconds")


def _format_pm2_json_line(line):
    """Format a PM2 JSON log line into linux log style ('timestamp [app] (out): message')."""
    if not line.startswith("{"):
        return None
    try:
        entry = json.loads(line)
    except ValueError:
        return None
    if not isinstance(entry, dict) or not isinstance(entry.get("message"), str):
        return None

    prefix_parts = []
    timestamp = entry.get("timestamp")
    if isinstance(timestamp, str) and timestamp:
        prefix_parts.append(_pm2_time_in_server_zone(timestamp))
    app_name = entry.get("app_name")
    if isinstance(app_name, str) and app_name:
        prefix_parts.append(f"[{app_name}]")
    stream = entry.get("type")
    # No "(err)": Flask writes every request line and log message to stderr, so it says nothing about severity
    if isinstance(stream, str) and stream and stream != "err":
        prefix_parts.append(f"({stream}):")
    prefix = " ".join(prefix_parts)

    shown = []
    # One message can hold several lines (for example Werkzeug's startup warning)
    for text in _ANSI_ESCAPE_RE.sub("", entry["message"]).splitlines():
        if not text.strip():
            continue
        text = _WERKZEUG_REQUEST_TIME_RE.sub(r"\1 ", text, count=1)
        text = _FLASK_LOG_TIME_RE.sub("", text, count=1)
        shown.append(f"{prefix} {text}\n" if prefix else f"{text}\n")
    return shown


def _db_error_message(exc):
    diag = getattr(exc, "diag", None)
    return getattr(diag, "message_primary", None) or str(exc)


def _decrypt_list_mail_credentials(row):
    if not row:
        return row

    data = dict(row)
    list_label = data.get("address") or data.get("name") or data.get("id") or "list"
    data["imap_pass"] = decrypt_mail_secret(
        data.get("imap_pass"), field_name=f"IMAP password for {list_label}"
    )
    data["smtp_pass"] = decrypt_mail_secret(
        data.get("smtp_pass"), field_name=f"SMTP password for {list_label}"
    )
    return data


def _encrypt_list_mail_credentials(payload):
    data = dict(payload)
    data["imap_pass"] = encrypt_mail_secret(
        data.get("imap_pass"), field_name="IMAP password"
    )
    data["smtp_pass"] = encrypt_mail_secret(
        data.get("smtp_pass"), field_name="SMTP password"
    )
    return data


@app.context_processor
def inject_globals():
    # Fetch once per request
    global_settings = {}
    try:
        global_settings = load_globals()
    except Exception:
        pass  # don’t block rendering if DB fails

    return dict(
        app_version=APP_VERSION,
        app_author=APP_AUTHOR,
        app_repo_url=APP_REPO_URL,
        list_name=getattr(g, "list_name", None),
        list_address=getattr(g, "list_address", None),
        first_name=getattr(g, "first_name", None),
        globals=global_settings,
        current_year=datetime.now().year,
        min_password_length=MIN_PASSWORD_LENGTH,
    )


# ==== i18n loader ====
I18N_DIR = os.getenv("I18N_DIR", os.path.join(os.path.dirname(__file__), "i18n"))
TRANSLATIONS, _TRANSLATION_MTIMES = {}, {}


def load_translations():
    """Load all *.json in I18N_DIR into TRANSLATIONS."""
    global TRANSLATIONS, _TRANSLATION_MTIMES
    merged, mtimes = {}, {}
    if not os.path.isdir(I18N_DIR):
        return
    for path in glob.glob(os.path.join(I18N_DIR, "*.json")):
        lang = os.path.splitext(os.path.basename(path))[0]
        try:
            with open(path, "r", encoding="utf-8") as f:
                merged[lang] = json.load(f)
            mtimes[lang] = os.path.getmtime(path)
        except Exception:
            # ignore broken files to avoid taking down the app
            continue
    if merged:
        TRANSLATIONS, _TRANSLATION_MTIMES = merged, mtimes


def _maybe_reload_translations():
    """Auto-reload on change when app.debug is True."""
    if not app.debug:
        return
    for lang, old_m in list(_TRANSLATION_MTIMES.items()):
        path = os.path.join(I18N_DIR, f"{lang}.json")
        try:
            new_m = os.path.getmtime(path)
        except FileNotFoundError:
            new_m = -1
        if new_m != old_m:
            load_translations()
            break


load_translations()


def t(key, **kwargs):
    """Translate key using current g.language, fallback to English, else key."""
    _maybe_reload_translations()
    lang = getattr(g, "language", "en")
    text = (TRANSLATIONS.get(lang) or {}).get(key)
    if text is None:
        text = (TRANSLATIONS.get("en") or {}).get(key, key)
    if kwargs:
        try:
            text = text.format(**kwargs)
        except Exception:
            pass
    return text


# expose in Jinja
app.jinja_env.globals.update(t=t, csrf_field=csrf_field, csp_nonce=csp_nonce)

# ==== DB config ====
DB = dict(
    host=os.getenv("DB_HOST", "localhost"),
    port=int(os.getenv("DB_PORT", "5432")),
    dbname=os.getenv("DB_NAME"),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASS"),
)

def get_conn():
    return psycopg2.connect(**DB)


def _column_exists(cur, table_name, column_name, schema="public"):
    cur.execute(
        """
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema=%s AND table_name=%s AND column_name=%s
        """,
        (schema, table_name, column_name),
    )
    return cur.fetchone() is not None


def load_globals():
    """Fetch global settings from app_config table as a dict."""
    if has_request_context() and hasattr(g, "_global_settings"):
        return g._global_settings

    with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT key, value FROM app_config")
        settings = {row["key"]: row["value"] for row in cur.fetchall()}

    if has_request_context():
        g._global_settings = settings
    return settings


def load_auth_timeouts():
    settings = {}
    try:
        settings = load_globals()
    except Exception:
        pass

    idle_timeout = _safe_positive_int(
        settings.get("IDLE_TIMEOUT_SECONDS"), DEFAULT_IDLE_TIMEOUT_SECONDS
    )
    absolute_timeout = _safe_positive_int(
        settings.get("ABSOLUTE_TIMEOUT_SECONDS"),
        DEFAULT_ABSOLUTE_TIMEOUT_SECONDS,
    )
    return idle_timeout, absolute_timeout


def ensure_imap_folder_column():
    if _SCHEMA_FLAGS["imap_folder_checked"]:
        return

    with get_conn() as c:
        try:
            with c.cursor() as cur:
                cur.execute("ALTER TABLE mailing_lists ADD COLUMN imap_folder TEXT")
        except errors.DuplicateColumn:
            c.rollback()
        except errors.InsufficientPrivilege:
            c.rollback()
        else:
            pass
        finally:
            if not c.closed:
                try:
                    with c.cursor() as cur:
                        cur.execute(
                            "ALTER TABLE mailing_lists ALTER COLUMN imap_folder SET DEFAULT %s",
                            (DEFAULT_IMAP_FOLDER,),
                        )
                except errors.UndefinedColumn:
                    c.rollback()
                try:
                    with c.cursor() as cur:
                        cur.execute(
                            "UPDATE mailing_lists SET imap_folder = %s WHERE imap_folder IS NULL",
                            (DEFAULT_IMAP_FOLDER,),
                        )
                except errors.UndefinedColumn:
                    c.rollback()
            _SCHEMA_FLAGS["imap_folder_checked"] = True


def ensure_user_password_reset_column():
    if _SCHEMA_FLAGS["users_password_reset_checked"]:
        return bool(_SCHEMA_FLAGS["users_password_reset_available"])

    available = False
    with get_conn() as c:
        with c.cursor() as cur:
            available = _column_exists(cur, "users", "password_needs_reset")

        if not available:
            try:
                with c.cursor() as cur:
                    cur.execute(
                        "ALTER TABLE users ADD COLUMN password_needs_reset BOOLEAN NOT NULL DEFAULT FALSE"
                    )
            except errors.DuplicateColumn:
                c.rollback()
                available = True
            except errors.InsufficientPrivilege:
                c.rollback()
                app.logger.warning(
                    "users.password_needs_reset column is unavailable; "
                    "password reset enforcement is disabled until the schema is migrated"
                )
            else:
                available = True

        if not available:
            with c.cursor() as cur:
                available = _column_exists(cur, "users", "password_needs_reset")

    _SCHEMA_FLAGS["users_password_reset_checked"] = True
    _SCHEMA_FLAGS["users_password_reset_available"] = available
    return available


def _password_reset_select_sql():
    if ensure_user_password_reset_column():
        return "password_needs_reset AS password_needs_reset"
    return "FALSE AS password_needs_reset"


def _load_server_options(argv=None):
    env_host = (
        os.getenv("LIST_ADMIN_HOST")
        or os.getenv("HOST")
        or "127.0.0.1"
    ).strip() or "127.0.0.1"
    env_port = _parse_tcp_port(
        os.getenv("LIST_ADMIN_PORT") or os.getenv("PORT") or "9010",
        "LIST_ADMIN_PORT/PORT",
    )
    env_debug = _env_flag("FLASK_DEBUG", False)
    env_reload = _env_flag("FLASK_RELOAD", env_debug)
    env_debugger = _env_flag("FLASK_DEBUGGER", env_debug)

    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--host", default=env_host)
    parser.add_argument("--port", type=int, default=env_port)
    parser.add_argument("--debug", dest="debug", action="store_true")
    parser.add_argument("--no-debug", dest="debug", action="store_false")
    parser.add_argument("--reload", dest="reload", action="store_true")
    parser.add_argument("--no-reload", dest="reload", action="store_false")
    parser.add_argument("--debugger", dest="debugger", action="store_true")
    parser.add_argument("--no-debugger", dest="debugger", action="store_false")
    parser.set_defaults(
        debug=env_debug,
        reload=env_reload,
        debugger=env_debugger,
    )
    options, _ = parser.parse_known_args(argv)
    options.host = (options.host or env_host).strip() or env_host
    options.port = _parse_tcp_port(options.port, "--port")
    return options


def fetch_list_settings(list_id):
    """Fetch list configuration, falling back if optional columns are missing."""
    ensure_imap_folder_column()
    query_with_folder = """
        SELECT id, name, address, is_active, subject_tag,
               open_posting, imap_host, imap_port, imap_user, imap_pass,
               imap_folder,
               smtp_host, smtp_port, smtp_user, smtp_pass
        FROM mailing_lists
        WHERE id=%s
    """

    query_without_folder = """
        SELECT id, name, address, is_active, subject_tag,
               open_posting, imap_host, imap_port, imap_user, imap_pass,
               smtp_host, smtp_port, smtp_user, smtp_pass
        FROM mailing_lists
        WHERE id=%s
    """

    with get_conn() as c:
        try:
            with c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                cur.execute(query_with_folder, (list_id,))
                row = cur.fetchone()
                return _decrypt_list_mail_credentials(row) if row else None
        except errors.UndefinedColumn:
            c.rollback()
            with c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
                cur.execute(query_without_folder, (list_id,))
                row = cur.fetchone()
                if not row:
                    return None
                data = _decrypt_list_mail_credentials(row)
                data.setdefault("imap_folder", DEFAULT_IMAP_FOLDER)
                return data


def fetch_admin_mailing_lists(sort="id", direction="asc"):
    """Fetch mailing lists for the admin table."""
    sort_map = {
        "id": "id",
        "name": "LOWER(name)",
        "address": "LOWER(address)",
        "is_active": "is_active",
        "subject_tag": "LOWER(COALESCE(subject_tag, ''))",
        "open_posting": "open_posting",
    }
    order_by = sort_map.get(sort, "id")
    order_dir = "DESC" if str(direction).lower() == "desc" else "ASC"

    query = f"""
        SELECT id,
               name,
               address,
               is_active,
               subject_tag,
               open_posting
        FROM mailing_lists
        ORDER BY {order_by} {order_dir}, id ASC
    """

    with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(query)
        return cur.fetchall()


def _normalize_new_list_form(form):
    name = (form.get("name") or "").strip()
    address_raw = (form.get("address") or "").strip()
    subject_tag = (form.get("subject_tag") or "").strip() or None
    open_posting = form.get("open_posting") == "1"

    imap_host = (form.get("imap_host") or "").strip()
    imap_port = _parse_tcp_port(form.get("imap_port") or 993, "IMAP port")
    imap_user = (form.get("imap_user") or "").strip()
    imap_pass = (form.get("imap_pass") or "").strip()
    imap_folder = (form.get("imap_folder") or "").strip() or DEFAULT_IMAP_FOLDER

    smtp_host = (form.get("smtp_host") or "").strip()
    smtp_port = _parse_tcp_port(form.get("smtp_port") or 465, "SMTP port")
    smtp_user = (form.get("smtp_user") or "").strip()
    smtp_pass = (form.get("smtp_pass") or "").strip()

    required_fields = []
    for label, value in (
        (t("name"), name),
        (t("address"), address_raw),
        (t("imap_host"), imap_host),
        (t("imap_port"), imap_port),
        (t("imap_user"), imap_user),
        (t("imap_pass"), imap_pass),
        (t("imap_folder"), imap_folder),
        (t("smtp_host"), smtp_host),
        (t("smtp_port"), smtp_port),
        (t("smtp_user"), smtp_user),
        (t("smtp_pass"), smtp_pass),
    ):
        if not value:
            required_fields.append(label)

    if required_fields:
        raise RuntimeError(
            t("required_fields_missing", fields=", ".join(required_fields))
        )

    return {
        "name": name,
        "address": valid_email(address_raw),
        "is_active": True,
        "subject_tag": subject_tag,
        "open_posting": open_posting,
        "imap_host": imap_host,
        "imap_port": imap_port,
        "imap_user": imap_user,
        "imap_pass": imap_pass,
        "imap_folder": imap_folder,
        "smtp_host": smtp_host,
        "smtp_port": smtp_port,
        "smtp_user": smtp_user,
        "smtp_pass": smtp_pass,
    }


# ==== Auth ====
def invalidate_session(message_key=None, category="error"):
    session.clear()
    if message_key:
        flash(t(message_key), category)

    endpoint = request.endpoint or ""
    if endpoint in {"login", "static"}:
        return None

    return redirect(url_for("login"))


def requires_login(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        if "user" not in session:
            return redirect(url_for("login"))
        if getattr(g, "user_exists", None) is False:
            response = invalidate_session("session_expired_absolute")
            return response or redirect(url_for("login"))
        return fn(*args, **kwargs)

    return wrapper


# ==== Administrator ====
def requires_admin(fn):
    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        if "user" not in session:
            return redirect(url_for("login"))
        if getattr(g, "role", "user") != "admin":
            flash(t("not_authorized"), "error")
            return redirect(url_for("dashboard"))
        return fn(*args, **kwargs)

    return wrapper


# ---- Login / Logout ----
@app.get("/login")
def login():
    return render_template("login.html")


@app.post("/login")
def login_post():
    username = (request.form.get("username") or "").strip()
    password = request.form.get("password") or ""
    ip = _client_ip()

    wait = login_block_seconds(username)
    if wait:
        app.logger.warning("Login blocked (too many failed attempts): user=%r ip=%s", username[:64], ip)
        flash(t("login_too_many_attempts", minutes=max(1, (wait + 59) // 60)), "error")
        return redirect(url_for("login"))

    user = get_user(username) if username else None
    if user:
        password_ok = check_password_hash(user["password_hash"], password)
    else:
        check_password_hash(_DUMMY_PASSWORD_HASH, password)  # same work as a real check
        password_ok = False

    if not password_ok:
        record_login_failure(username)
        app.logger.warning("Failed login: user=%r ip=%s", username[:64], ip)
        flash(t("login_invalid"), "error")
        return redirect(url_for("login"))

    clear_login_failures(username)
    password_hash = user["password_hash"]

    # Hashes made by older Werkzeug versions (e.g. pbkdf2) are upgraded to scrypt now while the plain password is known
    if not password_hash.startswith("scrypt:"):
        try:
            password_hash = generate_password_hash(password)
            with get_conn() as c, c.cursor() as cur:
                cur.execute(
                    "UPDATE users SET password_hash=%s WHERE username=%s",
                    (password_hash, username),
                )
            app.logger.info("Upgraded password hash to scrypt for user=%r", username)
        except Exception:
            app.logger.exception("Could not upgrade password hash for user=%r", username)
            password_hash = user["password_hash"]

    # reset session (also issues a fresh CSRF token on the next page)
    session.clear()
    session["user"] = username
    session["pwv"] = password_version(password_hash)
    session.permanent = True  # cookie gets an expiry
    now = int(time.time())
    session["login_time"] = now
    session["last_active"] = now
    app.logger.info("Successful login: user=%r ip=%s", username, ip)

    g.language = user["language"] or "en"
    first = user.get("first_name") if user else None

    # update last login time in DB
    try:
        with get_conn() as c, c.cursor() as cur:
            cur.execute(
                "UPDATE users SET last_login = NOW() WHERE username=%s",
                (username,),
            )
    except Exception:
        pass

    if user["password_needs_reset"]:
        flash(t("password_reset_required"), "warning")
        return redirect(url_for("password_reset"))

    flash(t("login_success", name=(first or username)), "success")
    return redirect(url_for("dashboard"))


@app.get("/logout")
def logout():
    session.clear()
    flash(t("logout_success"), "success")
    return redirect(url_for("login"))


# ==== Helpers ====
def valid_email(addr: str) -> str:
    try:
        return validate_email(addr, check_deliverability=False).normalized
    except EmailNotValidError as e:
        raise ValueError(str(e))


def get_user(username):
    password_reset_sql = _password_reset_select_sql()
    with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(
            f"""
            SELECT id, username, password_hash, theme, language,
                   first_name, last_name, role, {password_reset_sql}
            FROM users WHERE username=%s
        """,
            (username,),
        )
        return cur.fetchone()


def update_user(
    username,
    password=None,
    theme=None,
    language=None,
    first_name=None,
    last_name=None,
    password_needs_reset=None,
):
    """Update the given fields. Returns the new password hash when the password changed,
    else None (callers use it to keep their own session valid, see password_version)."""
    supports_password_reset = ensure_user_password_reset_column()
    new_hash = generate_password_hash(password) if password else None
    with get_conn() as c, c.cursor() as cur:
        fields, params = [], []
        if new_hash:
            fields.append("password_hash=%s")
            params.append(new_hash)
        if password_needs_reset is not None and supports_password_reset:
            fields.append("password_needs_reset=%s")
            params.append(bool(password_needs_reset))
        if theme is not None:
            fields.append("theme=%s")
            params.append(theme)
        if language is not None:
            fields.append("language=%s")
            params.append(language)
        if first_name is not None:
            fields.append("first_name=%s")
            params.append(first_name)
        if last_name is not None:
            fields.append("last_name=%s")
            params.append(last_name)
        if fields:
            params.append(username)
            cur.execute(
                f"UPDATE users SET {', '.join(fields)} WHERE username=%s",
                tuple(params),
            )
    return new_hash


# ==== Loader (per-request globals) ====
@app.before_request
def load_user_prefs():
    # --- session timeout checks ---
    if session.get("user"):
        idle_timeout, absolute_timeout = load_auth_timeouts()
        now = int(time.time())
        last = session.get("last_active", now)
        login_time = session.get("login_time", now)

        # idle timeout
        if now - last > idle_timeout:
            session.clear()
            flash(t("session_expired_idle"), "error")
            return redirect(url_for("login"))

        # absolute timeout
        if now - login_time > absolute_timeout:
            session.clear()
            flash(t("session_expired_absolute"), "error")
            return redirect(url_for("login"))

        # update last activity timestamp
        session["last_active"] = now

    # --- defaults ---
    g.theme = "auto"
    g.language = session.get("language") or request.cookies.get("lang", "en")
    g.first_name = g.last_name = None
    g.role = "user"
    g.lists = []
    g.list_id = None
    g.list_name = None
    g.list_address = None
    g.password_needs_reset = False
    g.user_exists = None

    username = session.get("user")
    try:
        password_reset_sql = _password_reset_select_sql()
        with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            if username:
                cur.execute(
                    f"""
                    SELECT theme, language, first_name, last_name, role, password_hash,
                           {password_reset_sql}
                    FROM users WHERE username=%s
                """,
                    (username,),
                )
                row = cur.fetchone()
                if row and not hmac.compare_digest(
                    session.get("pwv") or "", password_version(row["password_hash"])
                ):
                    # The password changed since this session logged in (or the session predates this check): end it, like other sessions after a change
                    app.logger.info(
                        "Session ended after password change: user=%r ip=%s", username, _client_ip()
                    )
                    response = invalidate_session("session_expired_password_changed")
                    if response is not None:
                        return response
                    # on the login page itself: just continue as logged out
                    username = None
                    g.password_needs_reset = False
                elif row:
                    g.user_exists = True
                    g.theme = row["theme"] or "auto"
                    g.language = row["language"] or "en"
                    g.first_name = row["first_name"] or None
                    g.last_name = row["last_name"] or None
                    g.role = row["role"] or "user"
                    g.password_needs_reset = bool(row["password_needs_reset"])
                else:
                    g.user_exists = False
                    response = invalidate_session("session_expired_absolute")
                    if response is not None:
                        return response
                    username = None
                    g.password_needs_reset = False
            else:
                g.password_needs_reset = False

            needs_reset = getattr(g, "password_needs_reset", False)
            if needs_reset:
                allowed_endpoints = {
                    "password_reset",
                    "logout",
                    "static",
                    "set_language",
                }
                endpoint = request.endpoint or ""
                if endpoint not in allowed_endpoints:
                    flash(t("password_reset_required"), "warning")
                    return redirect(url_for("password_reset"))

            # available lists
            cur.execute(
                """
                SELECT id, name, address, is_active
                FROM mailing_lists
                ORDER BY is_active DESC, id
            """
            )
            g.lists = cur.fetchall()

            # choose current list (session or first)
            sid = session.get("list_id")
            current = None
            if sid:
                current = next((L for L in g.lists if int(L["id"]) == int(sid)), None)
            if not current:
                current = next((L for L in g.lists if L["is_active"]), None)
            if not current and g.lists:
                current = g.lists[0]
            if current:
                g.list_id = int(current["id"])
                g.list_name = current["name"]
                g.list_address = current["address"]
                session["list_id"] = int(current["id"])
    except Exception:
        # Avoid blocking requests if a preference query fails
        pass


# ==== Root redirects ====
@app.get("/")
def root_redirect():
    return redirect(url_for("dashboard"))


@app.get("/index.html")
def index_html_redirect():
    return redirect(url_for("dashboard"))


# ==== Members ====
@app.get("/members")
@requires_login
def members():
    q = (request.args.get("q") or "").strip()
    only_active = request.args.get("active", "1") == "1"
    sort = request.args.get("sort", "email")
    direction = request.args.get("dir", "asc").lower()

    allowed_sorts = {"email", "display_name", "is_active", "created_at"}
    if sort not in allowed_sorts:
        sort = "email"
    if direction not in {"asc", "desc"}:
        direction = "asc"

    sql = """
        SELECT id, email, COALESCE(display_name,'') AS display_name,
               is_active, created_at
        FROM list_members
        WHERE list_id = %s
    """
    params = [g.list_id]

    if q:
        sql += (
            " AND (LOWER(email) LIKE LOWER(%s) OR LOWER(display_name) LIKE LOWER(%s))"
        )
        params += [f"%{q}%", f"%{q}%"]
    if only_active:
        sql += " AND is_active = TRUE"

    sql += f" ORDER BY {sort} {direction} LIMIT 1000"

    with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(sql, params)
        rows = cur.fetchall()

    return render_template(
        "members.html",
        rows=rows,
        q=q,
        only_active=only_active,
        sort=sort,
        dir=direction,
        list_name=g.list_name,
        list_address=g.list_address,
    )


# ==== Messages ====
@app.get("/messages")
@requires_login
def messages():
    sort = request.args.get("sort", "sent_at")
    direction = request.args.get("dir", "desc").lower()
    page = _safe_positive_int(request.args.get("page"), 1)
    per_page_options = (10, 25, 50, 100)
    per_page = _safe_positive_int(request.args.get("per_page"), 10)
    if per_page not in per_page_options:
        per_page = 10

    sort_map = {
        "sent_at": "sent_at",
        "from_address": "LOWER(from_address)",
        "recipient_addresses": "LOWER(array_to_string(recipient_addresses, ', '))",
        "subject": "LOWER(subject)",
        "body": "LOWER(body)",
    }
    if sort not in sort_map:
        sort = "sent_at"
    if direction not in {"asc", "desc"}:
        direction = "desc"

    rows = []
    total_messages = 0
    total_pages = 1
    try:
        with get_conn() as c, c.cursor(
            cursor_factory=psycopg2.extras.DictCursor
        ) as cur:
            cur.execute(
                "SELECT COUNT(*) FROM message_deliveries WHERE list_id = %s",
                (g.list_id,),
            )
            total_messages = cur.fetchone()[0]
            total_pages = max(1, (total_messages + per_page - 1) // per_page)
            page = min(page, total_pages)
            offset = (page - 1) * per_page

            cur.execute(
                f"""
                SELECT id, sent_at, from_address, recipient_addresses, subject, body
                FROM message_deliveries
                WHERE list_id = %s
                ORDER BY {sort_map[sort]} {direction}, id DESC
                LIMIT %s OFFSET %s
                """,
                (g.list_id, per_page, offset),
            )
            rows = cur.fetchall()
    except (errors.UndefinedTable, errors.UndefinedColumn) as e:
        flash(t("messages_table_missing", error=_db_error_message(e)), "error")
    except Exception as e:
        flash(t("messages_load_error", error=error_text(e)), "error")

    return render_template(
        "messages.html",
        rows=rows,
        sort=sort,
        dir=direction,
        page=page,
        per_page=per_page,
        per_page_options=per_page_options,
        total_messages=total_messages,
        total_pages=total_pages,
    )


@app.post("/add")
@requires_login
def add():
    email = (request.form.get("email") or "").strip()
    display_name = (request.form.get("display_name") or "").strip() or None
    try:
        email = valid_email(email)
        with get_conn() as c, c.cursor() as cur:
            cur.execute(
                """
                INSERT INTO list_members(list_id, email, display_name, is_active)
                VALUES (%s, %s, %s, TRUE)
                ON CONFLICT (list_id, LOWER(email)) DO UPDATE
                  SET display_name = EXCLUDED.display_name,
                      is_active    = TRUE
            """,
                (g.list_id, email, display_name),
            )
        flash(t("member_added", email=email), "success")
    except Exception as e:
        flash(t("member_add_error", email=email, error=error_text(e)), "error")
    return redirect(url_for("members"))


@app.post("/edit/<int:member_id>")
@requires_login
def edit_member(member_id):
    email = (request.form.get("email") or "").strip()
    display_name = (request.form.get("display_name") or "").strip() or None
    try:
        email = valid_email(email)
        with get_conn() as c, c.cursor() as cur:
            cur.execute(
                """
                UPDATE list_members
                   SET email = %s,
                       display_name = %s
                 WHERE id = %s AND list_id = %s
            """,
                (email, display_name, member_id, g.list_id),
            )
        flash(t("member_updated", email=email), "success")
    except Exception as e:
        flash(t("member_update_error", error=error_text(e)), "error")
    return redirect(url_for("members"))


@app.post("/toggle/<int:member_id>")
@requires_login
def toggle(member_id):
    try:
        with get_conn() as c, c.cursor() as cur:
            cur.execute(
                """
                UPDATE list_members
                   SET is_active = NOT is_active
                 WHERE id=%s AND list_id=%s
             RETURNING is_active
            """,
                (member_id, g.list_id),
            )
            row = cur.fetchone()
            new_active = bool(row[0]) if row else True
        flash(t("member_toggled"), "success")
    except Exception as e:
        flash(t("member_toggle_error", error=error_text(e)), "error")
        new_active = True
    q = request.form.get("q", "")
    active_filter = "1" if new_active else "0"
    return redirect(url_for("members", q=q, active=active_filter))


@app.post("/delete/<int:member_id>")
@requires_login
def delete(member_id):
    try:
        with get_conn() as c, c.cursor() as cur:
            cur.execute(
                "DELETE FROM list_members WHERE id=%s AND list_id=%s",
                (member_id, g.list_id),
            )
        flash(t("member_deleted"), "success")
    except Exception as e:
        flash(t("member_delete_error", error=error_text(e)), "error")
    return redirect(url_for("members"))


@app.post("/bulk")
@requires_login
def bulk():
    mode = request.form.get("mode", "add")
    text = (request.form.get("bulk_text") or "").strip()
    file = request.files.get("bulk_file")

    entries = []
    if text:
        for line in text.splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = [p.strip() for p in line.split(",")]
            entries.append((parts[0], parts[1] if len(parts) > 1 else None))
    elif file and file.filename:
        data = file.read().decode("utf-8", "ignore")
        for row in csv.reader(io.StringIO(data)):
            if not row:
                continue
            entries.append((row[0].strip(), row[1].strip() if len(row) > 1 else None))
    else:
        flash(t("provide_bulk"), "error")
        return redirect(url_for("members"))

    added = deactivated = deleted = 0
    with get_conn() as c, c.cursor() as cur:
        for raw_email, name in entries:
            try:
                email = valid_email(raw_email)
            except Exception:
                continue
            if mode == "add":
                cur.execute(
                    """
                    INSERT INTO list_members(list_id, email, display_name, is_active)
                    VALUES (%s, %s, %s, TRUE)
                    ON CONFLICT (list_id, LOWER(email)) DO UPDATE
                    SET display_name = EXCLUDED.display_name,
                        is_active    = TRUE
                """,
                    (g.list_id, email, name),
                )
                added += 1
            elif mode == "deactivate":
                cur.execute(
                    """
                    UPDATE list_members SET is_active=FALSE
                     WHERE list_id=%s AND LOWER(email)=LOWER(%s)
                """,
                    (g.list_id, email),
                )
                deactivated += cur.rowcount
            elif mode == "delete":
                cur.execute(
                    """
                    DELETE FROM list_members
                     WHERE list_id=%s AND LOWER(email)=LOWER(%s)
                """,
                    (g.list_id, email),
                )
                deleted += cur.rowcount

    flash(
        t("bulk_done", added=added, deactivated=deactivated, deleted=deleted), "success"
    )
    return redirect(url_for("members"))


# ==== Exports ====
@app.get("/export.csv")
@requires_login
def export_csv():
    with get_conn() as c, c.cursor() as cur:
        cur.execute(
            """
            SELECT email, COALESCE(display_name,'')
              FROM list_members
             WHERE list_id=%s AND is_active=TRUE
          ORDER BY email
        """,
            (g.list_id,),
        )
        rows = cur.fetchall()
    sio = io.StringIO()
    w = csv.writer(sio)
    w.writerow(["email", "display_name"])
    for r in rows:
        w.writerow(r)
    return Response(
        sio.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=members.csv"},
    )


@app.get("/export.txt")
@requires_login
def export_txt():
    with get_conn() as c, c.cursor() as cur:
        cur.execute(
            """
            SELECT email, COALESCE(display_name,'')
              FROM list_members
             WHERE list_id=%s AND is_active=TRUE
          ORDER BY email
        """,
            (g.list_id,),
        )
        rows = cur.fetchall()
    sio = io.StringIO()
    for email, name in rows:
        sio.write(f"{email}, {name}\n" if name else f"{email}\n")
    return Response(
        sio.getvalue(),
        mimetype="text/plain",
        headers={"Content-Disposition": "attachment; filename=members.txt"},
    )


# ==== Dashboard ====
@app.get("/dashboard")
@requires_login
def dashboard():
    with get_conn() as c, c.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM list_members WHERE list_id=%s", (g.list_id,))
        total = cur.fetchone()[0]

        cur.execute(
            """
            SELECT COUNT(*) FROM list_members
             WHERE list_id=%s AND is_active=TRUE
        """,
            (g.list_id,),
        )
        active = cur.fetchone()[0]

        cur.execute(
            """
            SELECT COUNT(*) FROM list_members
             WHERE list_id=%s AND is_active=FALSE
        """,
            (g.list_id,),
        )
        inactive = cur.fetchone()[0]

        cur.execute(
            """
            SELECT date_trunc('month', created_at) AS month, COUNT(*)
              FROM list_members
             WHERE list_id=%s
          GROUP BY month
          ORDER BY month DESC
             LIMIT 6
        """,
            (g.list_id,),
        )
        stats = cur.fetchall()

    return render_template(
        "dashboard.html",
        total=total,
        active=active,
        inactive=inactive,
        stats=stats,
        list_name=g.list_name,
        list_address=g.list_address,
    )


# ==== Account Settings ====
@app.get("/account")
@requires_login
def account():
    username = session.get("user")
    user = get_user(username)
    return render_template(
        "account.html",
        username=username,
        first_name=(user["first_name"] if user else ""),
        last_name=(user["last_name"] if user else ""),
        theme=(user["theme"] if user else "auto"),
    )


@app.post("/account")
@requires_login
def account_post():
    username = session.get("user")
    new_pass = (request.form.get("password") or "").strip() or None
    current_pass = request.form.get("current_password") or ""
    theme = (request.form.get("theme") or "").strip() or None
    first_name = (request.form.get("first_name") or "").strip() or None
    last_name = (request.form.get("last_name") or "").strip() or None
    needs_reset = getattr(g, "password_needs_reset", False)
    current_user = get_user(username) if username else None

    if needs_reset and not new_pass:
        flash(t("password_reset_required"), "error")
        return redirect(url_for("password_reset"))

    if new_pass and current_user:
        # Changing the password needs the current one, so a stolen session cookie alone can't be used to take over the account. Wrong guesses count towards the same throttle as the login form.
        wait = login_block_seconds(username)
        if wait:
            flash(t("login_too_many_attempts", minutes=max(1, (wait + 59) // 60)), "error")
            return redirect(url_for("account"))
        if not check_password_hash(current_user["password_hash"], current_pass):
            record_login_failure(username)
            app.logger.warning(
                "Password change with wrong current password: user=%r ip=%s", username, _client_ip()
            )
            flash(t("current_password_invalid"), "error")
            return redirect(url_for("account"))
        problem = password_problem(new_pass)
        if problem:
            flash(problem, "error")
            return redirect(url_for("account"))
        if check_password_hash(current_user["password_hash"], new_pass):
            flash(t("password_must_change"), "error")
            return redirect(url_for("account"))

    try:
        new_hash = update_user(
            username,
            password=new_pass,
            theme=theme,
            first_name=first_name,
            last_name=last_name,
            password_needs_reset=False if new_pass else None,
        )
        if new_hash:
            # this session stays logged in, all other sessions of this user end
            session["pwv"] = password_version(new_hash)
            app.logger.info("Password changed: user=%r ip=%s", username, _client_ip())
        flash(t("account_settings_updated"), "success")
    except Exception as e:
        flash(t("account_settings_error", error=error_text(e)), "error")
    return redirect(url_for("account"))


@app.route("/password-reset", methods=["GET", "POST"])
@requires_login
def password_reset():
    ensure_user_password_reset_column()
    username = session.get("user")
    if not username:
        return redirect(url_for("login"))

    user = get_user(username)
    if not user or not user["password_needs_reset"]:
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        new_pass = (request.form.get("password") or "").strip()
        confirm = (request.form.get("confirm_password") or "").strip()

        problem = password_problem(new_pass) if new_pass else None
        if not new_pass:
            flash(t("password_required"), "error")
        elif new_pass != confirm:
            flash(t("passwords_mismatch"), "error")
        elif problem:
            flash(problem, "error")
        elif check_password_hash(user["password_hash"], new_pass):
            flash(t("password_must_change"), "error")
        else:
            try:
                new_hash = update_user(
                    username,
                    password=new_pass,
                    password_needs_reset=False,
                )
                session["pwv"] = password_version(new_hash)
                app.logger.info("Password reset completed: user=%r ip=%s", username, _client_ip())
                flash(t("password_reset_success"), "success")
                return redirect(url_for("dashboard"))
            except Exception as e:
                flash(t("password_reset_error", error=error_text(e)), "error")

    return render_template("password_reset.html")


@app.post("/set-language")
def set_language():
    # POST only (state change, protected by the CSRF check), unknown codes fall back to "en"
    lang = (request.form.get("language") or request.form.get("lang") or "en").strip()
    if lang not in (TRANSLATIONS or {"en": {}}):
        lang = "en"
    session["language"] = lang
    g.language = lang

    username = session.get("user")
    if username:
        try:
            update_user(username, language=lang)
            flash(t("language_updated"), "success")
        except Exception as e:
            flash(t("language_error", error=error_text(e)), "error")

    fallback = url_for("dashboard") if username else url_for("login")
    resp = make_response(redirect(safe_redirect_target(request.referrer, fallback)))
    resp.set_cookie("lang", lang, max_age=60 * 60 * 24 * 365)  # 1 year
    return resp


# ==== Users (admin-only management) ====
@app.get("/users", endpoint="users")
@requires_login
@requires_admin
def users_page():
    sort = request.args.get("sort", "username")
    direction = request.args.get("dir", "asc").lower()

    allowed_sorts = {
        "username",
        "first_name",
        "last_name",
        "role",
        "language",
        "last_login",
        "password_needs_reset",
    }
    if sort not in allowed_sorts:
        sort = "username"
    if direction not in {"asc", "desc"}:
        direction = "asc"

    password_reset_sql = _password_reset_select_sql()
    with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute(
            f"""
            SELECT username, first_name, last_name, role, language, last_login,
                   {password_reset_sql}
            FROM users
            ORDER BY {sort} {direction}
        """
        )
        rows = cur.fetchall()

    return render_template(
        "users.html",
        users=rows,
        sort=sort,
        dir=direction,
    )


@app.template_filter("datetimeformat")
def datetimeformat(value, format="%Y-%m-%d %H:%M:%S"):
    return value.strftime(format) if value else ""


@app.post("/users/add")
@requires_login
@requires_admin
def users_add():
    username = (request.form.get("username") or "").strip()
    first_name = (request.form.get("first_name") or "").strip()
    last_name = (request.form.get("last_name") or "").strip()
    password = (request.form.get("password") or "").strip()
    role = (request.form.get("role") or "user").strip()
    language = (request.form.get("language") or "en").strip()
    needs_reset = (request.form.get("password_needs_reset") or "") in {"1", "on", "true", "True"}

    if not username or not password:
        flash(t("username_password_required"), "error")
        return redirect(url_for("users"))
    problem = password_problem(password)
    if problem:
        flash(problem, "error")
        return redirect(url_for("users"))
    if role not in VALID_ROLES:
        role = "user"
    if language not in (TRANSLATIONS or {"en": {}}):
        language = "en"

    try:
        supports_password_reset = ensure_user_password_reset_column()
        if needs_reset and not supports_password_reset:
            raise RuntimeError(
                "password reset enforcement is unavailable until the users schema migration is applied"
            )
        with get_conn() as c, c.cursor() as cur:
            if supports_password_reset:
                cur.execute(
                    """
                    INSERT INTO users (username, password_hash, first_name, last_name, role, theme, language, password_needs_reset)
                    VALUES (%s, %s, %s, %s, %s, 'auto', %s, %s)
                """,
                    (
                        username,
                        generate_password_hash(password),
                        first_name,
                        last_name,
                        role,
                        language,
                        needs_reset,
                    ),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO users (username, password_hash, first_name, last_name, role, theme, language)
                    VALUES (%s, %s, %s, %s, %s, 'auto', %s)
                """,
                    (
                        username,
                        generate_password_hash(password),
                        first_name,
                        last_name,
                        role,
                        language,
                    ),
                )
        app.logger.info("User added: %r (role=%s) by %r", username, role, session.get("user"))
        flash(t("user_added", username=username), "success")
    except Exception as e:
        flash(t("user_add_error", error=error_text(e)), "error")
    return redirect(url_for("users"))


@app.post("/users/edit/<username>")
@requires_login
@requires_admin
def users_edit(username):
    with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT 1 FROM users WHERE username=%s", (username,))
        target = cur.fetchone()

    if not target:
        flash(t("user_not_found", username=username), "error")
        return redirect(url_for("users"))

    new_username = (request.form.get("username") or "").strip()
    first_name = (request.form.get("first_name") or "").strip() or None
    last_name = (request.form.get("last_name") or "").strip() or None
    password = (request.form.get("password") or "").strip() or None
    role = (request.form.get("role") or "user").strip()
    language = (request.form.get("language") or "").strip()
    needs_reset = (request.form.get("password_needs_reset") or "") in {"1", "on", "true", "True"}

    if password:
        problem = password_problem(password)
        if problem:
            flash(problem, "error")
            return redirect(url_for("users"))
    if role not in VALID_ROLES:
        role = "user"
    if language and language not in (TRANSLATIONS or {"en": {}}):
        language = ""
    is_self = username == session.get("user")
    new_hash = generate_password_hash(password) if password else None

    try:
        supports_password_reset = ensure_user_password_reset_column()
        if needs_reset and not supports_password_reset:
            raise RuntimeError(
                "password reset enforcement is unavailable until the users schema migration is applied"
            )
        with get_conn() as c, c.cursor() as cur:
            fields, params = [], []
            if new_username and new_username != username:
                fields.append("username=%s")
                params.append(new_username)
            if first_name is not None:
                fields.append("first_name=%s")
                params.append(first_name)
            if last_name is not None:
                fields.append("last_name=%s")
                params.append(last_name)
            if new_hash:
                # the user's other sessions end (see password_version)
                fields.append("password_hash=%s")
                params.append(new_hash)
            if role:
                fields.append("role=%s")
                params.append(role)
            if language:
                fields.append("language=%s")
                params.append(language)
            if supports_password_reset:
                fields.append("password_needs_reset=%s")
                params.append(needs_reset)

            if fields:
                params.append(username)
                cur.execute(
                    f"UPDATE users SET {', '.join(fields)} WHERE username=%s",
                    tuple(params),
                )
        if is_self:
            # keep the admin's own session valid after renaming/changing their own password
            if new_username and new_username != username:
                session["user"] = new_username
            if new_hash:
                session["pwv"] = password_version(new_hash)
        app.logger.info(
            "User edited: %r%s by %r", username, " (password changed)" if new_hash else "", session.get("user")
        )
        flash(t("user_updated", username=new_username or username), "success")
    except Exception as e:
        flash(t("user_update_error", error=error_text(e)), "error")

    return redirect(url_for("users"))


@app.post("/users/delete/<username>")
@requires_login
@requires_admin
def users_delete(username):
    # Check if user exists
    with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
        cur.execute("SELECT 1 FROM users WHERE username=%s", (username,))
        target = cur.fetchone()

    if not target:
        flash(t("user_not_found", username=username), "error")
        return redirect(url_for("users"))

    # prevent self-delete
    if username == session.get("user"):
        flash(t("cannot_delete_self"), "error")
        return redirect(url_for("users"))

    try:
        with get_conn() as c, c.cursor() as cur:
            cur.execute("DELETE FROM users WHERE username=%s", (username,))
        flash(t("user_deleted", username=username), "success")
    except Exception as e:
        flash(t("user_delete_error", error=error_text(e)), "error")

    return redirect(url_for("users"))


# ==== Lists (admin-only management) ====
@app.get("/lists", endpoint="lists")
@requires_login
@requires_admin
def lists_page():
    sort = request.args.get("sort", "id")
    direction = request.args.get("dir", "asc").lower()
    allowed_sorts = {
        "id",
        "name",
        "address",
        "is_active",
        "subject_tag",
        "open_posting",
    }
    if sort not in allowed_sorts:
        sort = "id"
    if direction not in {"asc", "desc"}:
        direction = "asc"

    rows = []
    try:
        rows = fetch_admin_mailing_lists(sort=sort, direction=direction)
    except Exception as e:
        flash(t("list_load_error", error=error_text(e)), "error")

    return render_template(
        "lists.html",
        rows=rows,
        sort=sort,
        dir=direction,
        default_imap_folder=DEFAULT_IMAP_FOLDER,
    )


@app.post("/lists/add")
@requires_login
@requires_admin
def lists_add():
    try:
        payload = _encrypt_list_mail_credentials(_normalize_new_list_form(request.form))
        with get_conn() as c, c.cursor() as cur:
            cur.execute(
                """
                INSERT INTO mailing_lists (
                    name,
                    address,
                    is_active,
                    subject_tag,
                    imap_user,
                    imap_pass,
                    smtp_user,
                    smtp_pass,
                    open_posting,
                    imap_host,
                    imap_port,
                    smtp_host,
                    smtp_port,
                    imap_folder
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    payload["name"],
                    payload["address"],
                    payload["is_active"],
                    payload["subject_tag"],
                    payload["imap_user"],
                    payload["imap_pass"],
                    payload["smtp_user"],
                    payload["smtp_pass"],
                    payload["open_posting"],
                    payload["imap_host"],
                    payload["imap_port"],
                    payload["smtp_host"],
                    payload["smtp_port"],
                    payload["imap_folder"],
                ),
            )
            row = cur.fetchone()
            if row and not session.get("list_id"):
                session["list_id"] = int(row[0])
        flash(t("list_added", address=payload["address"]), "success")
    except Exception as e:
        flash(t("list_add_error", error=error_text(e)), "error")

    return redirect(url_for("lists"))


@app.post("/lists/delete/<int:list_id>")
@requires_login
@requires_admin
def lists_delete(list_id):
    try:
        with get_conn() as c, c.cursor(cursor_factory=psycopg2.extras.DictCursor) as cur:
            cur.execute(
                "SELECT id, address FROM mailing_lists WHERE id=%s",
                (list_id,),
            )
            target = cur.fetchone()
            if not target:
                flash(t("list_not_found"), "error")
                return redirect(url_for("lists"))

            cur.execute("DELETE FROM list_members WHERE list_id=%s", (list_id,))
            cur.execute("DELETE FROM mailing_lists WHERE id=%s", (list_id,))

        if str(session.get("list_id")) == str(list_id):
            session.pop("list_id", None)

        flash(t("list_deleted", address=target["address"]), "success")
    except Exception as e:
        flash(t("list_delete_error", error=error_text(e)), "error")

    return redirect(url_for("lists"))


# ==== Config page ====
@app.get("/config")
@requires_login
@requires_admin
def config_page():
    # Load global settings
    global_settings = {}
    try:
        global_settings = load_globals()
    except Exception:
        pass

    global_settings = dict(global_settings or {})
    default_max_bytes_display = _bytes_to_mb_display(10485760)
    max_bytes_display = _bytes_to_mb_display(global_settings.get("MAX_BYTES"))
    global_settings["MAX_BYTES_MB"] = max_bytes_display or default_max_bytes_display
    global_settings["MAX_BYTES_CHOICES"] = ["0", "5", "10", "15", "20", "25"]

    # Load list-specific settings
    list_settings = None
    if g.list_id:
        try:
            list_settings = fetch_list_settings(g.list_id)
            if list_settings:
                # Never send stored mail credentials back to the browser.
                list_settings["imap_pass"] = ""
                list_settings["smtp_pass"] = ""
        except Exception as e:
            flash(t("config_error", error=error_text(e)), "error")

    return render_template(
        "config.html",
        globals=global_settings,
        list=list_settings,
        default_imap_folder=DEFAULT_IMAP_FOLDER,
        sender_auth_modes=SENDER_AUTH_MODES,
    )


SENDER_AUTH_MODES = ("off", "log", "enforce")
_AUTHSERV_ID_RE = re.compile(r"^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$")


@app.post("/config/globals")
@requires_login
@requires_admin
def config_globals_update():
    # Mail-processor settings that may also come from list/.env: an empty value removes the
    # row, so the mailer falls back to list/.env and then its default
    removals = []
    sender_auth_mode = (request.form.get("SENDER_AUTH_MODE") or "").strip().lower()
    if sender_auth_mode and sender_auth_mode not in SENDER_AUTH_MODES:
        flash(t("config_error", error=t("invalid_sender_auth_mode")), "error")
        return redirect(url_for("config_page"))
    authserv_ids = [
        part.strip().lower()
        for part in (request.form.get("TRUSTED_AUTHSERV_IDS") or "").split(",")
        if part.strip()
    ]
    if any(not _AUTHSERV_ID_RE.match(part) for part in authserv_ids):
        flash(t("config_error", error=t("invalid_authserv_ids")), "error")
        return redirect(url_for("config_page"))

    updates = {
        k: request.form.get(k)
        for k in [
            "IDLE_TIMEOUT_SECONDS",
            "ABSOLUTE_TIMEOUT_SECONDS",
            "MAX_SEEN_IDS",
            "MAX_BYTES",
            "DANGEROUS_EXT",
        ]
    }

    max_bytes_mb = updates.get("MAX_BYTES")
    if max_bytes_mb not in (None, ""):
        try:
            max_bytes_value = _mb_to_bytes(max_bytes_mb)
        except (InvalidOperation, ValueError):
            flash(t("config_error", error=t("invalid_max_bytes")), "error")
            return redirect(url_for("config_page"))
        if max_bytes_value < 0:
            flash(t("config_error", error=t("invalid_max_bytes")), "error")
            return redirect(url_for("config_page"))
        updates["MAX_BYTES"] = str(max_bytes_value)

    for key, value in (
        ("SENDER_AUTH_MODE", sender_auth_mode),
        ("TRUSTED_AUTHSERV_IDS", ",".join(authserv_ids)),
    ):
        if value:
            updates[key] = value
        else:
            removals.append(key)

    try:
        with get_conn() as c, c.cursor() as cur:
            for k, v in updates.items():
                # Insert-or-update: on a fresh install the rows don't exist yet and a plain
                # UPDATE would silently save nothing
                cur.execute(
                    """
                    INSERT INTO app_config (key, value) VALUES (%s, %s)
                    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
                    """,
                    (k, v if v is not None else ""),
                )
            for k in removals:
                cur.execute("DELETE FROM app_config WHERE key=%s", (k,))
        app.logger.info(
            "Configuration saved by %r: sender auth mode=%s, trusted authserv-ids=%s",
            session.get("user"), sender_auth_mode or "(not set)", ",".join(authserv_ids) or "(not set)",
        )
        flash(t("config_updated"), "success")
    except Exception as e:
        flash(t("config_error", error=error_text(e)), "error")
    return redirect(url_for("config_page"))


@app.post("/config/list")
@requires_login
@requires_admin
def config_list_update():
    if not g.list_id:
        flash(t("no_list_selected"), "error")
        return redirect(url_for("config_page"))

    name = (request.form.get("name") or "").strip()
    address = (request.form.get("address") or "").strip()
    is_active = request.form.get("is_active") == "1"
    subject_tag = (request.form.get("subject_tag") or "").strip() or None
    open_posting = request.form.get("open_posting") == "1"

    try:
        ensure_imap_folder_column()
        current_settings = fetch_list_settings(g.list_id)
        if not current_settings:
            flash(t("no_list_selected"), "error")
            return redirect(url_for("config_page"))

        imap_host = (request.form.get("imap_host") or "").strip()
        imap_port = int(request.form.get("imap_port") or 993)
        imap_user = (request.form.get("imap_user") or "").strip()
        imap_pass_raw = (request.form.get("imap_pass") or "").strip()
        imap_pass = (
            imap_pass_raw if imap_pass_raw else current_settings.get("imap_pass")
        )
        imap_folder_raw = (request.form.get("imap_folder") or "").strip()
        imap_folder = imap_folder_raw or DEFAULT_IMAP_FOLDER

        smtp_host = (request.form.get("smtp_host") or "").strip()
        smtp_port = int(request.form.get("smtp_port") or 465)
        smtp_user = (request.form.get("smtp_user") or "").strip()
        smtp_pass_raw = (request.form.get("smtp_pass") or "").strip()
        smtp_pass = (
            smtp_pass_raw if smtp_pass_raw else current_settings.get("smtp_pass")
        )
        encrypted_credentials = _encrypt_list_mail_credentials(
            {"imap_pass": imap_pass, "smtp_pass": smtp_pass}
        )
        imap_pass = encrypted_credentials["imap_pass"]
        smtp_pass = encrypted_credentials["smtp_pass"]

        with get_conn() as c:
            update_with_folder = """
                UPDATE mailing_lists
                   SET name=%s,
                       address=%s,
                       is_active=%s,
                       subject_tag=%s,
                       open_posting=%s,
                       imap_host=%s,
                       imap_port=%s,
                       imap_user=%s,
                       imap_pass=%s,
                       imap_folder=%s,
                       smtp_host=%s,
                       smtp_port=%s,
                       smtp_user=%s,
                       smtp_pass=%s
                 WHERE id=%s
            """

            params_with_folder = (
                name,
                address,
                is_active,
                subject_tag,
                open_posting,
                imap_host,
                imap_port,
                imap_user,
                imap_pass,
                imap_folder,
                smtp_host,
                smtp_port,
                smtp_user,
                smtp_pass,
                g.list_id,
            )

            try:
                with c.cursor() as cur:
                    cur.execute(update_with_folder, params_with_folder)
            except errors.UndefinedColumn:
                c.rollback()
                update_without_folder = """
                    UPDATE mailing_lists
                       SET name=%s,
                           address=%s,
                           is_active=%s,
                           subject_tag=%s,
                           open_posting=%s,
                           imap_host=%s,
                           imap_port=%s,
                           imap_user=%s,
                           imap_pass=%s,
                           smtp_host=%s,
                           smtp_port=%s,
                           smtp_user=%s,
                           smtp_pass=%s
                     WHERE id=%s
                """
                params_without_folder = (
                    name,
                    address,
                    is_active,
                    subject_tag,
                    open_posting,
                    imap_host,
                    imap_port,
                    imap_user,
                    imap_pass,
                    smtp_host,
                    smtp_port,
                    smtp_user,
                    smtp_pass,
                    g.list_id,
                )
                with c.cursor() as cur:
                    cur.execute(update_without_folder, params_without_folder)
        flash(t("list_settings_updated"), "success")
    except Exception as e:
        flash(t("list_settings_error", error=error_text(e)), "error")

    return redirect(url_for("config_page"))


@app.get("/logs")
@requires_login
@requires_admin
def logs_page():
    sources = [
        ("mlist.log (mail processor)", LOG_FILE_PATH),
        ("list-admin-out.log (pm2)", PM2_OUT_LOG_FILE_PATH),
        ("list-admin-error.log (pm2)", PM2_ERROR_LOG_FILE_PATH),
    ]
    if os.path.isfile(ENSURE_LOG_FILE_PATH):
        sources.append(("ensure-list-admin.log (watchdog)", ENSURE_LOG_FILE_PATH))

    sections = []
    for label, path in sources:
        try:
            lines = _read_log_tail(path=path)
            sections.append(dict(label=label, lines=lines, path=path, error=None))
        except FileNotFoundError:
            sections.append(dict(label=label, lines=[], path=path, error=t("log_missing")))
        except Exception as e:
            sections.append(dict(label=label, lines=[], path=path, error=t("log_read_error", error=e)))

    return render_template("logs.html", log_sections=sections)


# ==== List switcher ====
@app.post("/set-list")
@requires_login
def set_list():
    list_id = request.form.get("list_id")
    try:
        if list_id:
            list_id = int(list_id)
            if not any(int(L["id"]) == list_id for L in (g.lists or [])):
                raise ValueError(t("list_not_found"))
            session["list_id"] = list_id
            flash(t("list_switched"), "success")
    except Exception as e:
        flash(t("list_switch_error", error=error_text(e)), "error")
    return redirect(safe_redirect_target(request.referrer, url_for("dashboard")))


# ==== Run ====
if __name__ == "__main__":
    server_options = _load_server_options()
    # One line per start in the pm2 out log, to confirm which interpreter/venv and address the app actually started with.
    print(
        "STARTUP_PROOF "
        f"pid={os.getpid()} "
        f"python={sys.executable} "
        f"prefix={sys.prefix} "
        f"cwd={os.getcwd()} "
        f"host={server_options.host} "
        f"port={server_options.port}",
        flush=True,
    )
    app.run(
        host=server_options.host,
        port=server_options.port,
        debug=server_options.debug,
        use_reloader=server_options.reload,
        use_debugger=server_options.debug and server_options.debugger,
    )
