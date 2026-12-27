"""The Telegram link. The bot key and your user number live in %LOCALAPPDATA%/polymarket-tracker/telegram, never in this folder.
   python telegram_link.py connect     one-time set-up
   python telegram_link.py test        send yourself a test message
Other scripts call send(text). It never raises and never shows the key."""
import getpass, json, os, pathlib, re, secrets, subprocess, sys, time
import requests

STATE = pathlib.Path(os.environ["LOCALAPPDATA"]) / "polymarket-tracker" / "telegram"


def call(token, method, **data):
    """Errors are turned into plain words because the web address contains the key."""
    try:
        r = requests.post(f"https://api.telegram.org/bot{token}/{method}", json=data, timeout=40)
        j = r.json()
    except (requests.RequestException, ValueError) as e:
        return None, f"could not reach Telegram ({type(e).__name__})"
    return (j["result"], "") if j.get("ok") else (None, j.get("description", "refused"))


def saved():
    try:
        token = re.search(r"^TELEGRAM_BOT_TOKEN=(\S+)$", (STATE / ".env").read_text(encoding="utf-8"), re.M).group(1)
        return token, json.loads((STATE / "access.json").read_text(encoding="utf-8"))["allowFrom"]
    except (OSError, AttributeError, ValueError, KeyError):
        return None, []


def send(text):
    token, people = saved()
    if not token or not people:
        return False
    return all(call(token, "sendMessage", chat_id=p, text=text[:4000])[0] is not None for p in people)


def match(updates, code):
    """The sender who typed the one-time code in a private chat with the bot."""
    for u in updates:
        m = u.get("message") or {}
        if (m.get("chat") or {}).get("type") == "private" and (m.get("text") or "").strip() == code:
            return m["from"]
    return None


def connect():
    print("\nPaste the bot key from BotFather (right-click pastes; nothing will show), then press Enter.")
    token = getpass.getpass("Bot key: ").strip()
    if not re.fullmatch(r"\d+:[\w-]{30,}", token):
        return "That does not look like a bot key. It should look like 123456789:AAH... Please run this again."
    me, why = call(token, "getMe")
    if not me:
        return f"Telegram did not accept the key: {why}. Please run this again."
    code = f"{secrets.randbelow(10**6):06d}"
    print(f"\nFound your bot: @{me['username']}\n\nIn Telegram, open https://t.me/{me['username']} , press Start, and send this code:\n\n    {code}\n\nWaiting up to 5 minutes...")
    end, nxt, who = time.time() + 300, 0, None
    while time.time() < end and not who:
        got, why = call(token, "getUpdates", timeout=20, offset=nxt)
        if got is None:
            print("  " + why)
            time.sleep(3)
            continue
        who = match(got, code)
        nxt = max([u["update_id"] + 1 for u in got], default=nxt)
    if not who:
        return "The code did not arrive. Please run this again."
    call(token, "getUpdates", offset=nxt, timeout=0)                # so the code is not read again as a chat message
    STATE.mkdir(parents=True, exist_ok=True)
    subprocess.run(["icacls", str(STATE), "/inheritance:r", "/grant:r", f"{os.environ['USERNAME']}:(OI)(CI)F"], capture_output=True)
    (STATE / ".env").write_text(f"TELEGRAM_BOT_TOKEN={token}\n", encoding="utf-8")
    (STATE / "access.json").write_text(json.dumps(dict(dmPolicy="allowlist", allowFrom=[str(who["id"])], groups={}, pending={}), indent=2), encoding="utf-8")
    ok = send("Connected. Only you can use this bot. Dummy bet results will come here.")
    return "\nDone. Only your Telegram account can use the bot." + ("" if ok else " The test message failed, though.") + "\nNext: double-click \"2 - Start Telegram chat\"."


if __name__ == "__main__":
    what = sys.argv[1] if len(sys.argv) > 1 else ""
    print(connect() if what == "connect" else ("Sent." if send("Test message.") else "Not connected yet.") if what == "test" else __doc__)
