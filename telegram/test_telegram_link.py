import json, telegram_link as t


def msg(text, kind="private", who=7):
    return dict(update_id=1, message=dict(text=text, chat=dict(type=kind), **{"from": dict(id=who)}))


def test_only_the_code_in_a_private_chat_connects():
    assert t.match([msg("hello"), msg("123456", "group", 8), msg(" 123456 ")], "123456")["id"] == 7
    assert t.match([msg("654321")], "123456") is None


def test_send_is_quiet_when_not_connected_and_goes_only_to_the_owner(monkeypatch, tmp_path):
    monkeypatch.setattr(t, "STATE", tmp_path)
    assert t.send("x") is False
    (tmp_path / ".env").write_text("TELEGRAM_BOT_TOKEN=1:abc\n")
    (tmp_path / "access.json").write_text(json.dumps(dict(allowFrom=["7"])))
    sent = []
    monkeypatch.setattr(t, "call", lambda token, method, **d: (sent.append((method, d["chat_id"])) or {}, ""))
    assert t.send("x") and sent == [("sendMessage", "7")]


def test_errors_never_show_the_key(monkeypatch):
    def boom(url, **k):
        raise t.requests.ConnectionError(url)
    monkeypatch.setattr(t.requests, "post", boom)
    assert "SECRET" not in t.call("SECRET", "getMe")[1]
